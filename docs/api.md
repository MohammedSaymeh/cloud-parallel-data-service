# API

Base URL: `http://localhost:8000`. Errors come back as `{"detail": ...}`.

## Files

### POST /files/upload
Form field `file` (`.csv`, `.json`, `.parquet`).

```json
{"filename": "shop.csv", "stored_filename": "<id>.csv", "size": 214, "message": "File uploaded successfully"}
```
`400` wrong type or broken content.

### GET /files/
```json
[{"filename": "<id>.csv", "original_name": "shop.csv", "size": 214}]
```
The other calls use `filename` (the stored name).

### POST /files/inspect
```json
{"filename": "<id>.csv"}
```
Returns `rows`, `columns` (a number), `num_columns`, `column_details`
(`name`, `type`, `missing`, `distinct`, and `min`, `max`, `mean`, `stddev` for numbers),
`sample`, `column_types`, `null_counts`, `distinct_counts`, `statistics`.

### POST /files/clean
```json
{"filename": "<id>.csv", "drop_duplicates": true, "missing_strategy": "drop"}
```
`missing_strategy`: `drop`, `fill_mean`, `fill_zero`, `none`.

Returns `rows_before`, `rows_after`, `duplicates_removed`, `missing_handled`,
`stats_before`, `stats_after`, `output_file`.

Inspect and clean wait for the job to finish. `400` unknown strategy, `404` file not found,
`500` the job failed or took more than 5 minutes.

## Jobs

### POST /jobs/submit
```json
{"filename": "<id>.csv", "job_type": "ml",
 "params": {"algorithm": "kmeans", "feature_cols": ["x", "y"], "k": 2, "num_workers": 2}}
```
`job_type`: `stats` or `ml`. `num_workers`: 1, 2, 4 or 8.
Booleans, `NaN` and `Infinity` are refused with `422`.

| algorithm | params |
|---|---|
| `linear_regression`, `logistic_regression` | `target_col`, `feature_cols`, `test_size` (0 to 1) |
| `kmeans` | `feature_cols`, `k` (2 or more) |
| `fpgrowth` | `transaction_col` and `item_col`, or `items_col`; `min_support`, `min_confidence` |

Returns `job_id`, `status` (`SUBMITTED`), `received_params`.
`404` file not found, `422` wrong settings or more workers than are available.

### GET /jobs/{job_id}
`job_id`, `job_type`, `filename`, `status`, `params`, `created_at`, `started_at`,
`finished_at`, `duration_seconds`, `exit_code`, `error`.

Status: `SUBMITTED`, `RUNNING`, `COMPLETED`, `FAILED`, `INTERRUPTED`, `CANCELLED`.

### GET /jobs/{job_id}/results
The result of a completed job. `202` still running, `404` unknown job,
`409` interrupted or cancelled, `500` failed.

ML results have the form `{"algorithm", "rows_used", "metrics", "details"}`.

### GET /jobs/history?limit=100&offset=0
`{"jobs": [...], "count", "limit", "offset"}`, newest first.

## Testing

```powershell
.\.venv\Scripts\python.exe -m pip install -r backend/requirements-dev.txt
cd backend
..\.venv\Scripts\python.exe -m unittest test_upload test_prepare test_jobs
cd ..
.\.venv\Scripts\python.exe tests/e2e_check.py
```
The last one needs the backend running and takes several minutes.
