
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, root_validator
from typing import Any, Dict, Literal, Optional
import json
import logging

from services.job_params import check_params
from services.spark_manager import SparkManager
from services.storage import file_exists
from services import job_store


router = APIRouter(prefix="/jobs", tags=["Jobs"])
logger = logging.getLogger("jobs")


def normalize_algorithm(value: Optional[str]) -> str:
    if not value:
        return "linear_regression"

    v = str(value).strip().lower()

    mapping = {
        "linear regression": "linear_regression",
        "linear_regression": "linear_regression",
        "linearregression": "linear_regression",

        "logistic regression": "logistic_regression",
        "logistic_regression": "logistic_regression",
        "logisticregression": "logistic_regression",

        "kmeans": "kmeans",
        "k-means": "kmeans",

        "fpgrowth": "fpgrowth",
        "fp-growth": "fpgrowth",
    }

    return mapping.get(v, v.replace(" ", "_"))


class JobRequest(BaseModel):
    filename: str
    job_type: Literal["stats", "ml"]
    params: Dict[str, Any] = Field(default_factory=dict)

    @root_validator(pre=True)
    def parse_and_normalize_params(cls, values):
        params = values.get("params")

        if params is None:
            params = {}

        if isinstance(params, str):
            try:
                params = json.loads(params)
            except Exception:
                params = {"_raw_params": params}

        if not isinstance(params, dict):
            params = {"_raw_params": params}

        algo = params.get("algorithm") or params.get("algo")
        params["algorithm"] = normalize_algorithm(algo)

        if not params.get("target_col"):
            for key in ["targetColumn", "target", "label", "y"]:
                if params.get(key):
                    params["target_col"] = params[key]
                    break

        values["params"] = params

        return values


def public_job(job):
    """Return job metadata without internal filesystem paths."""

    params = json.loads(job["params"] or "{}")

    return {
        "job_id": job["job_id"],
        "job_type": job["job_type"],
        "filename": job["filename"],
        "status": job["status"],
        "params": params,
        "created_at": job["created_at"],
        "started_at": job["started_at"],
        "finished_at": job["finished_at"],
        "duration_seconds": job["duration_seconds"],
        "exit_code": job["exit_code"],
        "error": (
            "Job execution failed. Check server logs."
            if job["status"] == "FAILED"
            else "Job interrupted because the server restarted."
            if job["status"] == "INTERRUPTED"
            else "Job cancelled."
            if job["status"] == "CANCELLED"
            else None
        ),
    }


@router.post("/submit")
def submit_job(request: JobRequest):

    if not file_exists(request.filename):
        raise HTTPException(
            status_code=404,
            detail="File not found"
        )

    logger.info(
        "submit_job filename=%s job_type=%s",
        request.filename,
        request.job_type
    )

    if request.job_type == "ml":
        algo = request.params.get(
            "algorithm",
            "linear_regression"
        )

        needs_target = algo in {
            "linear_regression",
            "logistic_regression"
        }

        if needs_target and not request.params.get("target_col"):
            raise HTTPException(
                status_code=422,
                detail={
                    "error": "target_col is required for this algorithm",
                    "algorithm": algo,
                    "received_params": request.params
                }
            )

        fc = request.params.get("feature_cols")

        if isinstance(fc, str):
            request.params["feature_cols"] = [
                x.strip()
                for x in fc.split(",")
                if x.strip()
            ]

    error = check_params(request.job_type, request.params)
    if error:
        raise HTTPException(status_code=422, detail=error)

    try:
        job_id = SparkManager.submit_job(
            request.job_type,
            request.filename,
            request.params
        )

        return {
            "job_id": job_id,
            "status": "SUBMITTED",
            "received_params": request.params
        }

    except ValueError as e:
        raise HTTPException(
            status_code=422,
            detail=str(e)
        ) from e

    except Exception:
        logger.exception("submit_job failed")

        raise HTTPException(
            status_code=500,
            detail="Unable to submit job. Check server logs."
        )


# Static history route must appear before /{job_id}.
@router.get("/history")
def get_history(
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0)
):
    jobs = job_store.list_jobs(
        limit=limit,
        offset=offset
    )

    return {
        "jobs": [public_job(job) for job in jobs],
        "count": len(jobs),
        "limit": limit,
        "offset": offset
    }


@router.get("/{job_id}")
def get_status(job_id: str):

    job = job_store.get_job(job_id)

    if job is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    return public_job(job)


@router.get("/{job_id}/test")
def test_job_endpoint(job_id: str):
    return {
        "message": "Routing works!",
        "job_id": job_id,
        "note": "This is a test endpoint"
    }


@router.get("/{job_id}/results")
def get_results(job_id: str):

    job = job_store.get_job(job_id)

    if job is None:
        raise HTTPException(
            status_code=404,
            detail="Job not found"
        )

    status = job["status"]

    if status in {"SUBMITTED", "RUNNING"}:
        raise HTTPException(
            status_code=202,
            detail="Job is not finished yet"
        )

    if status == "FAILED":
        raise HTTPException(
            status_code=500,
            detail="Job execution failed. Check server logs."
        )

    if status == "INTERRUPTED":
        raise HTTPException(
            status_code=409,
            detail="Job interrupted because the server restarted."
        )

    if status == "CANCELLED":
        raise HTTPException(
            status_code=409,
            detail="Job was cancelled"
        )

    if status != "COMPLETED":
        raise HTTPException(
            status_code=409,
            detail="Job results are not available"
        )

    result = SparkManager.get_job_result(job_id)

    if result is None:
        raise HTTPException(
            status_code=500,
            detail="Completed job results are missing or invalid"
        )

    return result
