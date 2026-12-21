# B-04 Benchmark Plan & Results Template

## 1. Objective

Measure how `backend/jobs/ml_job.py` scales across **1, 2, 4, and 8 workers** for two workloads before the Dec 24, 2026 delivery, keeping **local** and **distributed Azure cluster** runs strictly separate.

## 2. Experiment Matrix & Fairness Conditions

- **Workloads:**
  - `linear_regression` (target: `total_amount`; features: `trip_distance`, `fare_amount`, `passenger_count`, `tip_amount`; `test_size = 0.2`) -- uses NYC Yellow Taxi dataset when `--taxi-input` is passed, otherwise synthetic data.
  - `kmeans` (features: `Quantity`, `UnitPrice`; `k = 3`) -- uses Online Retail dataset when `--retail-input` is passed, otherwise synthetic data.
- **Worker counts:** `1, 2, 4, 8`
- **Repeats per setting:** `3` measured runs + `1` warmup run (run first per setting and excluded from summary statistics)
- **Total per mode:** `2 workloads x 4 worker counts x 3 repeats = 24 measured runs` (+ 8 warmup runs)
- **Uniform conditions across worker counts:**
  - Fixed `--seed 42`
  - Identical dataset input path / row count and identical ML parameters
  - Fresh isolated `SparkSession` subprocess per run (no shared cache across runs)
  - Fixed Azure Spark executor settings across cluster runs (`spark.executor.cores=1`, `spark.executor.memory=768m`, `spark.blockManager.port=7338`, `spark.dynamicAllocation.enabled=false`)
  - Input reading/caching (`load_sec`) separated from ML compute (`job_elapsed_sec`)

## 3. Timing, Warmup, Fault Handling & Persistence

- **Actual execution timing:** `df.cache()` + `df.count()` runs before starting the ML timer. `job_elapsed_sec` measures the full synchronous `run_ml_job(df, params)` execution (Spark `fit`, `transform`, `evaluate`, and `collect`), not job submission alone. `wall_elapsed_sec` records the total subprocess wall time including Spark startup and shutdown.
- **Warmup exclusion:** each `(workload, workers)` setting runs warmup iteration(s) before measured iterations; warmup rows are stored in raw outputs with `is_warmup=True` and excluded from all aggregated metrics.
- **Per-run timeout & failed runs:** each subprocess run enforces `--timeout-sec` (default `300` seconds; `0` disables). On timeout, the process tree is terminated and recorded with `status=timeout`. Exceptions, non-zero exit codes, or executor mismatches under `--strict-workers` are recorded as `status=failed`. Failed and timed-out runs are excluded from summary statistics and listed separately in the Markdown report.
- **Incremental raw saving:** after every single run (warmup or measured, ok/failed/timeout), `b04_<mode>_raw.csv`, `b04_<mode>_summary.csv`, `b04_<mode>_results.json`, and `b04_<mode>_report.md` are rewritten atomically so partial progress is preserved for re-analysis even if a later run fails.

## 4. Metrics & Formulas

- **Execution Time (`mean_sec`, `median_sec`, `std_sec`, `min_sec`, `max_sec`):** aggregated over successful measured runs (`is_warmup=False` and `status=ok`) using `job_elapsed_sec`.
- **Speedup:** `S(n) = T1 / Tn`, where `T1` is the mean `job_elapsed_sec` at 1 worker for the same workload and mode, and `Tn` is the mean `job_elapsed_sec` at `n` workers.
- **Efficiency (%):** `E(n) = (S(n) / n) * 100`.
- **Throughput (rows/s):** `rows_used / Tn`.

## 5. Azure Cluster Configuration & Active Worker Verification

In `--mode cluster`, `scripts/benchmark_b04.py` applies these defaults (all recorded back from `spark.conf` in raw outputs):

- `spark.executor.cores = 1`
- `spark.executor.memory = 768m`
- `spark.blockManager.port = 7338`
- `spark.dynamicAllocation.enabled = false`

To avoid relying solely on `spark.cores.max`, each run records:

- `actual_executors`, `actual_executor_cores`, `actual_executor_hosts`, and `actual_executor_hosts_count` from Spark UI REST API (`/api/v1/applications/<appId>/executors`), with a safe `statusTracker().getExecutorInfos()` fallback (filtering the driver using `blockManagerId`).
- `master_alive_workers` and `master_alive_cores` from the Spark Standalone Master JSON endpoint (`http://<master_host>:8080/json/` or `--master-ui-url`) when reachable.
- `workers_matched` flag comparing observed active executors/cores against the requested worker count (add `--strict-workers` to mark mismatches as `failed` instead of warning only).

## 6. How to Run

### Dry Run (Verify Plan Without Starting Spark)

```bash
python scripts/benchmark_b04.py --mode local --dry-run
python scripts/benchmark_b04.py --mode cluster --master spark://<MASTER_HOST>:7077 --dry-run
```

### Local Mode (Baseline Reference Only)

```bash
python scripts/benchmark_b04.py --mode local --workers 1,2,4,8 --repeats 3 --warmup 1 --seed 42 --timeout-sec 300
python scripts/plot_b04.py --summary-csv benchmarks/b04_local_summary.csv --mode local --output-dir benchmarks
```

### Distributed Cluster Mode (Azure Hybrid Cluster)

Pass real shared-storage dataset paths with `--taxi-input` and `--retail-input`:

```bash
python scripts/benchmark_b04.py --mode cluster --master spark://<MASTER_HOST>:7077 --workers 1,2,4,8 --repeats 3 --warmup 1 --seed 42 --executor-cores 1 --executor-memory 768m --block-manager-port 7338 --timeout-sec 300 --taxi-input <TAXI_PATH> --retail-input <RETAIL_PATH>
python scripts/plot_b04.py --summary-csv benchmarks/b04_cluster_summary.csv --mode cluster --output-dir benchmarks
```

Add `--strict-workers` if you want runs where observed active executors/cores do not match the requested count to fail immediately instead of continuing with a warning.

## 7. Generated Artifacts & Chart Integrity

Each run mode writes separate files under `benchmarks/`:

- `b04_<mode>_raw.csv` (all warmup, measured, failed, and timed-out runs, effective Spark config, actual worker/executor counts, Spark/Python versions, load vs. job vs. wall times, ML metrics JSON)
- `b04_<mode>_summary.csv` (aggregated stats from valid measured runs only, including `runs_ok`, `runs_failed`, `runs_timeout`, and observed executor counts)
- `b04_<mode>_results.json` (metadata + summary + incomplete settings + raw runs)
- `b04_<mode>_report.md` (auto-filled Markdown summary table, metric definitions, failed/timed-out runs log)
- `b04_<mode>_time.png`, `b04_<mode>_speedup.png`, `b04_<mode>_efficiency.png`

Charts generated by `scripts/plot_b04.py` read strictly from `b04_<mode>_summary.csv`, ignore rows with missing/non-finite values or `runs_ok <= 0`, use exact measured worker ticks on the x-axis, and never interpolate or fabricate unmeasured points (only the dashed theoretical `Ideal Linear (Reference: y=x)` baseline is drawn alongside measured speedup curves).

## 8. Results Summary (Pending Final Cluster Run)

### Local Mode (Do Not Mix With Cluster Results)

| Workload | Dataset | Workers | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| linear_regression | TBD | 1 | - | - | - | 1.00 | 100.0 | - |
| linear_regression | TBD | 2 | - | - | - | - | - | - |
| linear_regression | TBD | 4 | - | - | - | - | - | - |
| linear_regression | TBD | 8 | - | - | - | - | - | - |
| kmeans | TBD | 1 | - | - | - | 1.00 | 100.0 | - |
| kmeans | TBD | 2 | - | - | - | - | - | - |
| kmeans | TBD | 4 | - | - | - | - | - | - |
| kmeans | TBD | 8 | - | - | - | - | - | - |

### Distributed Cluster Mode (Azure Hybrid: 2 VM Workers + 6 ACI Workers)

| Workload | Dataset | Workers | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| linear_regression | TBD | 1 | - | - | - | 1.00 | 100.0 | - |
| linear_regression | TBD | 2 | - | - | - | - | - | - |
| linear_regression | TBD | 4 | - | - | - | - | - | - |
| linear_regression | TBD | 8 | - | - | - | - | - | - |
| kmeans | TBD | 1 | - | - | - | 1.00 | 100.0 | - |
| kmeans | TBD | 2 | - | - | - | - | - | - |
| kmeans | TBD | 4 | - | - | - | - | - | - |
| kmeans | TBD | 8 | - | - | - | - | - | - |

## 9. Limitations & Environment Notes

- **Hybrid Azure Architecture:** the 8-worker cloud cluster is **hybrid**, combining **2 Spark Workers hosted on a single VM** and **6 standalone Azure Container Instances (ACI) Workers**. Because the 2 VM workers share VM CPU/memory/I/O while the 6 ACI workers run as separate containers with distinct network paths to shared storage and the driver, scaling across 1, 2, 4, and 8 workers is expected to show heterogeneous latency and overhead compared to a uniform bare-metal or homogeneous VM cluster.
- **Executor verification:** `spark.cores.max` specifies an upper limit only; actual active worker/executor counts recorded in `b04_cluster_raw.csv` (and the Spark Master UI) must be checked to confirm how many executors truly participated in each run.
- **Local vs. cluster separation:** do not plot `local` timings directly against `cluster` timings on the same chart. On a single Windows host, all `local[n]` threads share one JVM, CPU, and memory (and native OpenBLAS may be unavailable), so higher worker counts can show speedup below 1.0 due to scheduling overhead.
