# B-04 Benchmark Plan & Results Template

## 1. Objective

Measure how `backend/jobs/ml_job.py` scales across **1, 2, 4, and 8 workers** for two workloads before the Dec 24, 2026 delivery, keeping **local** and **distributed cluster** runs strictly separate.

## 2. Experiment Matrix

- **Workloads:**
  - `linear_regression` (target: `total_amount`; features: `trip_distance`, `fare_amount`, `passenger_count`, `tip_amount`; `test_size = 0.2`) — uses NYC Yellow Taxi dataset when `--taxi-input` is passed, otherwise synthetic data.
  - `kmeans` (features: `Quantity`, `UnitPrice`; `k = 3`) — uses Online Retail dataset when `--retail-input` is passed, otherwise synthetic data.
- **Worker counts:** `1, 2, 4, 8`
- **Repeats per setting:** `3` measured runs + `1` warmup run (excluded from stats)
- **Total per mode:** `2 workloads × 4 worker counts × 3 repeats = 24 measured runs` (+ 8 warmup runs)
- **Fixed seed:** `42`

## 3. Metrics Collected

- `mean_sec`, `median_sec`, `std_sec`, `min_sec`, `max_sec` (`job_elapsed_sec` after DataFrame caching so I/O loading is separated from ML compute)
- `speedup`: `T1 / Tn` (baseline `T1` is mean runtime at 1 worker for the same workload and mode)
- `efficiency_pct`: `(speedup / n) × 100`
- `throughput_rows_per_sec`: `rows_used / mean_sec`

## 4. How to Run

### Dry Run (Verify Plan Without Starting Spark)

```bash
python scripts/benchmark_b04.py --mode local --dry-run
```

### Local Mode (Baseline Reference Only)

```bash
python scripts/benchmark_b04.py --mode local --workers 1,2,4,8 --repeats 3 --warmup 1 --seed 42
python scripts/plot_b04.py --summary-csv benchmarks/b04_local_summary.csv --mode local --output-dir benchmarks
```

### Distributed Cluster Mode (Azure / Spark Standalone)

Pass real dataset paths with `--taxi-input` and `--retail-input` when available:

```bash
python scripts/benchmark_b04.py --mode cluster --master spark://<MASTER_HOST>:7077 --workers 1,2,4,8 --repeats 3 --warmup 1 --seed 42 --taxi-input <TAXI_PATH> --retail-input <RETAIL_PATH>
python scripts/plot_b04.py --summary-csv benchmarks/b04_cluster_summary.csv --mode cluster --output-dir benchmarks
```

## 5. Generated Artifacts

Each run mode writes separate files under `benchmarks/`:

- `b04_<mode>_raw.csv` (all warmup and measured runs, status, Spark/Python versions, load vs. job time, ML metrics JSON)
- `b04_<mode>_summary.csv` (aggregated statistics, speedup, efficiency, throughput)
- `b04_<mode>_results.json` (metadata + summary + raw runs)
- `b04_<mode>_report.md` (auto-filled Markdown summary table)
- `b04_<mode>_time.png`, `b04_<mode>_speedup.png`, `b04_<mode>_efficiency.png`

## 6. Results Summary (Pending Execution)

### Local Mode (Do Not Mix With Cluster Results)

| Workload          | Dataset | Workers | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |
| ----------------- | ------- | ------: | -------: | ---------: | ------: | --------------: | -------------: | ------------------: |
| linear_regression | TBD     |       1 |        - |          - |       - |            1.00 |          100.0 |                   - |
| linear_regression | TBD     |       2 |        - |          - |       - |               - |              - |                   - |
| linear_regression | TBD     |       4 |        - |          - |       - |               - |              - |                   - |
| linear_regression | TBD     |       8 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       1 |        - |          - |       - |            1.00 |          100.0 |                   - |
| kmeans            | TBD     |       2 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       4 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       8 |        - |          - |       - |               - |              - |                   - |

### Distributed Cluster Mode (Azure)

| Workload          | Dataset | Workers | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |
| ----------------- | ------- | ------: | -------: | ---------: | ------: | --------------: | -------------: | ------------------: |
| linear_regression | TBD     |       1 |        - |          - |       - |            1.00 |          100.0 |                   - |
| linear_regression | TBD     |       2 |        - |          - |       - |               - |              - |                   - |
| linear_regression | TBD     |       4 |        - |          - |       - |               - |              - |                   - |
| linear_regression | TBD     |       8 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       1 |        - |          - |       - |            1.00 |          100.0 |                   - |
| kmeans            | TBD     |       2 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       4 |        - |          - |       - |               - |              - |                   - |
| kmeans            | TBD     |       8 |        - |          - |       - |               - |              - |                   - |

## 7. Notes

- Do not compare `local` timings directly against `cluster` timings in the same chart; local mode shares CPU cores and memory on one machine and typically shows lower speedup at higher worker counts.
- In cluster mode, `spark.cores.max` controls total cores requested; verify in the Spark Master UI that the workers are actually active and match the planned worker count.
