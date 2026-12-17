from fastapi import APIRouter, UploadFile, File, HTTPException
import codecs
import json
import logging
import os
import shutil
import time
import uuid

import pyarrow.parquet as pq
from pydantic import BaseModel

from services import storage
from services.spark_manager import SparkManager

router = APIRouter(prefix="/files", tags=["Files"])
logger = logging.getLogger("files")

MISSING_STRATEGIES = ("drop", "fill_mean", "fill_zero", "none")
JOB_TIMEOUT = 300  # seconds


class InspectRequest(BaseModel):
    filename: str


class CleanRequest(BaseModel):
    filename: str
    drop_duplicates: bool = True
    missing_strategy: str = "drop"


def job_error(job_id: str) -> str:
    """The first line of the error the job wrote, if it wrote one."""
    path = SparkManager.JOBS[job_id].get("output_path", "")
    try:
        with open(path, encoding="utf-8") as f:
            error = str(json.load(f).get("error", ""))
    except (OSError, ValueError, AttributeError):
        return ""
    return error.strip().split("\n")[0][:200]


def wait_for_job(job_id: str):
    """Waits for the status, not the process: the monitor saves it a bit later."""
    deadline = time.monotonic() + JOB_TIMEOUT
    while SparkManager.get_job_status(job_id) in ("SUBMITTED", "RUNNING"):
        if time.monotonic() > deadline:
            SparkManager.JOBS[job_id]["process"].kill()
            raise HTTPException(status_code=500, detail="The job took too long")
        time.sleep(0.5)


def run_job(job_type: str, filename: str, params: dict = None) -> dict:
    """Runs a spark job and waits for its result."""
    if not storage.file_exists(filename):
        raise HTTPException(status_code=404, detail="File not found")

    try:
        job_id = SparkManager.submit_job(job_type, filename, params)
    except Exception:
        logger.exception("could not start the %s job", job_type)
        raise HTTPException(status_code=500, detail="Could not start the job")

    wait_for_job(job_id)
    result = SparkManager.get_job_result(job_id)
    if result is None or "error" in result:
        reason = job_error(job_id)
        logger.error("%s job %s failed: %s", job_type, job_id, reason)
        detail = f"The job failed: {reason}" if reason else "The job failed"
        raise HTTPException(status_code=500, detail=detail)
    return result


def is_valid_json(path: str) -> bool:
    # JSON Lines (one object per line) is what spark reads by default,
    # check it first so we don't load a big file at once
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            lines = (line for line in f if line.strip())
            if all(isinstance(json.loads(line), dict) for line in lines):
                return True
    except (ValueError, RecursionError):
        pass

    # otherwise the whole file has to be one object or a list of objects
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            data = json.load(f)
    except (ValueError, RecursionError):
        return False
    if isinstance(data, dict):
        return True
    return isinstance(data, list) and len(data) > 0 and all(isinstance(x, dict) for x in data)


def is_valid_parquet(path: str) -> bool:
    """Reads the schema and all the rows, the PAR1 marks alone prove nothing."""
    try:
        with pq.ParquetFile(path) as parquet:
            for _ in parquet.iter_batches():
                pass
            return len(parquet.schema_arrow.names) > 0
    except Exception:
        # pyarrow raises different errors for different kinds of damage
        return False


def check_content(path: str, ext: str):
    """Returns an error message, or None if the file looks fine."""
    size = os.path.getsize(path)
    if size == 0:
        return "The file is empty"

    with open(path, "rb") as f:
        start = f.read(64 * 1024)
        if ext == ".parquet":
            # parquet files begin and end with PAR1
            if not is_valid_parquet(path):
                return "This is not a valid Parquet file"
            return None

    if b"\x00" in start:
        return "This is not a text file"
    try:
        # incremental decoder: the chunk may end in the middle of a character
        text = codecs.getincrementaldecoder("utf-8-sig")().decode(start)
    except UnicodeDecodeError:
        return "The file must be UTF-8 encoded"

    if ext == ".json":
        # a file of blank lines has no records
        if not text.strip() or not is_valid_json(path):
            return "This is not a valid JSON file"
    return None


@router.post("/upload")
def upload_file(file: UploadFile = File(...)):
    original_name = os.path.basename((file.filename or "").replace("\\", "/"))
    ext = os.path.splitext(original_name)[1].lower()
    if ext not in storage.DATA_TYPES:
        raise HTTPException(status_code=400, detail="Only CSV, JSON and Parquet files are allowed")

    os.makedirs(storage.STORAGE_PATH, exist_ok=True)
    stored_name = f"{uuid.uuid4()}{ext}"
    path = storage.get_file_path(stored_name)

    with open(path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)

    error = check_content(path, ext)
    if error:
        os.remove(path)
        raise HTTPException(status_code=400, detail=error)

    storage.save_original_name(stored_name, original_name)
    return {
        "filename": original_name,
        "stored_filename": stored_name,
        "size": os.path.getsize(path),
        "message": "File uploaded successfully",
    }


@router.get("/")
def list_files():
    return [
        {
            "filename": name,
            "original_name": storage.get_original_name(name),
            "size": os.path.getsize(storage.get_file_path(name)),
        }
        for name in storage.list_files()
    ]


@router.post("/inspect")
def inspect_file(request: InspectRequest):
    return run_job("stats", request.filename)


@router.post("/clean")
def clean_file(request: CleanRequest):
    if request.missing_strategy not in MISSING_STRATEGIES:
        raise HTTPException(status_code=400, detail="Unknown missing_strategy")

    # a new name every time, the job refuses to overwrite an existing file
    extension = os.path.splitext(request.filename)[1]
    result = run_job("clean", request.filename, {
        "output_filename": f"cleaned_{uuid.uuid4().hex}{extension}",
        "drop_duplicates": request.drop_duplicates,
        "missing_strategy": request.missing_strategy,
    })

    # show the cleaned file in the list with a readable name
    output = result.get("output_file", "")
    if storage.file_exists(output):
        storage.save_original_name(output, "cleaned_" + storage.get_original_name(request.filename))
    return result
