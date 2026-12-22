"""Runs the whole path against a running server: upload, inspect, clean, jobs, history.

Start the backend first, then:  python tests/e2e_check.py
Needs httpx (backend/requirements-dev.txt).
"""
import sys
import time

import httpx

API = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"

DATA = """x,y,label,invoice,item
1,2.1,0,A,milk
2,3.9,0,A,bread
3,6.2,0,B,milk
4,7.8,0,B,bread
5,10.1,1,C,milk
6,12.2,1,C,eggs
7,13.8,1,D,milk
8,16.1,1,D,bread
9,18.0,1,E,eggs
10,19.9,1,E,milk
10,19.9,1,E,milk
11,,1,F,bread
"""

JOBS = {
    "linear_regression": {"target_col": "y", "feature_cols": ["x"]},
    "logistic_regression": {"target_col": "label", "feature_cols": ["x"]},
    "kmeans": {"feature_cols": ["x", "y"], "k": 2},
    "fpgrowth": {"transaction_col": "invoice", "item_col": "item", "min_support": 0.2},
}

failures = []


def check(name, ok, extra=""):
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {extra}")
    if not ok:
        failures.append(name)


def wait_for(client, job_id):
    while True:
        job = client.get(f"/jobs/{job_id}").json()
        if job["status"] not in ("SUBMITTED", "RUNNING"):
            return job
        time.sleep(3)


def submit(client, filename, algorithm, settings):
    params = {"algorithm": algorithm, "num_workers": 2, **settings}
    response = client.post("/jobs/submit", json={"filename": filename, "job_type": "ml", "params": params})
    response.raise_for_status()
    return response.json()["job_id"]


def main():
    with httpx.Client(base_url=API, timeout=600) as client:
        bad = client.post("/files/upload", files={"file": ("notes.txt", b"hello")})
        check("reject a text file", bad.status_code == 400)

        upload = client.post("/files/upload", files={"file": ("shop.csv", DATA.encode())})
        check("upload csv", upload.status_code == 200)
        name = upload.json()["stored_filename"]

        stats = client.post("/files/inspect", json={"filename": name})
        check("inspect", stats.status_code == 200 and stats.json()["rows"] == 12)

        clean = client.post("/files/clean", json={"filename": name, "missing_strategy": "drop"})
        result = clean.json()
        check("clean", clean.status_code == 200 and result.get("rows_after") == 10,
              f"{result.get('rows_before')} -> {result.get('rows_after')} rows")
        cleaned = result.get("output_file", name)
        check("cleaned file is listed", cleaned in [f["filename"] for f in client.get("/files/").json()])

        for algorithm, settings in JOBS.items():
            job = wait_for(client, submit(client, cleaned, algorithm, settings))
            check(algorithm, job["status"] == "COMPLETED", f"{job['status']} {job['duration_seconds']}s")

        # a column that is not in the file, the job must fail and not look like a success
        job_id = submit(client, cleaned, "logistic_regression", {"target_col": "missing", "feature_cols": ["x"]})
        job = wait_for(client, job_id)
        check("bad job is FAILED", job["status"] == "FAILED" and job["error"])
        check("failed job has no results", client.get(f"/jobs/{job_id}/results").status_code == 500)

        history = client.get("/jobs/history").json()["jobs"]
        check("history lists the jobs", job_id in [j["job_id"] for j in history], f"{len(history)} jobs")

    print(f"\n{len(failures)} failed" if failures else "\nall checks passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
