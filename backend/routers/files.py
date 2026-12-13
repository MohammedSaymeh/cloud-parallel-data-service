from fastapi import APIRouter, UploadFile, File, HTTPException
import codecs
import json
import os
import shutil
import uuid

import pyarrow.parquet as pq

from services import storage

router = APIRouter(prefix="/files", tags=["Files"])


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
