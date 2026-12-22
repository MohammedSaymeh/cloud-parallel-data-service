# B-05: Extended Performance Analysis & Local Reference Comparison

This report complements `docs/c05-performance-analysis.md` (which provides the primary Azure summary
and reproduction instructions) and references the unmodified official artifacts in `docs/evidence/b04-azure/`.
No raw benchmark evidence is duplicated here. Target delivery deadline: **Dec 23, 2026**.

## 1. Integrity & Reproducibility Summary

- **Source commit verified:** `740a279d51b2508b7bf2210ebbde14651d69eb0f` (`docs/evidence/b04-azure/commit.txt`, merge of PR #26).
- **Runtime versions:** Spark `4.3.0`, Python `3.12.3`.
- **Validation:** `24/24` measured runs `ok`, `0` failed, `0` timeout, `8/8` warmup runs `ok` (excluded from stats).
- **Strict worker verification:** `--strict-workers` enabled; `workers_matched=True` and `executor_probe_source=spark_ui_api` across all 32 runs.
- **Total official suite duration:** `1331.14 s` (~`22.19 min`) across all 32 isolated subprocess runs (`22:07:52` to `22:30:00 UTC`, Dec 21, 2026).
- **Dataset SHA-256 checksums (`docs/evidence/b04-azure/dataset-sha256.txt`):**
  - `c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510  /mnt/cloud-datasets/benchmark/yellow_tripdata_2024-01.parquet`
  - `50e9f56b0ee4bd0662a397c68295f48945972135f57322cd5208f4f809eb67ac  /mnt/cloud-datasets/benchmark/online_retail.csv`
- **Archive check:** SHA-256 checksums in the official `B04-Azure-Results.tar.gz` archive (`SHA256SUMS`) matched all 10 packaged files, and CSV/JSON raw and summary rows match identically. The 5 earlier applications in the Master snapshot (`app-...-0000` to `0004`, including `AllWorkersStorageVerification`) were pre-benchmark pilot checks and are excluded from official statistics.

## 2. End-to-End Time Breakdown (Azure Hybrid Cluster)

Each subprocess run consists of three phases: Spark session init & teardown (`wall_elapsed_sec - load_sec - job_elapsed_sec`),
data load & caching (`load_sec`), and synchronous ML execution (`job_elapsed_sec`).

| Workload | Workers | Mean Job (s) | Min-Max Job (s) | CV (%) | Mean Load (s) | Init+Stop (s) | Mean Wall (s) | Job / Wall | Speedup | Eff. (%) | Throughput (rows/s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| linear_regression | 1 | 23.5983 | 23.06-23.95 | 2.01% | 21.37 | 9.70 | 54.67 | 43.2% | 1.0000x | 100.00% | 119,689.21 |
| linear_regression | 2 | 17.4796 | 17.18-17.91 | 2.20% | 14.61 | 9.64 | 41.73 | 41.9% | 1.3501x | 67.50% | 161,586.50 |
| linear_regression | 4 | 15.2891 | 14.85-15.58 | 2.55% | 14.53 | 9.83 | 39.64 | 38.6% | 1.5435x | 38.59% | 184,736.57 |
| linear_regression | 8 | 14.1090 | 13.33-14.61 | 4.85% | 13.68 | 9.66 | 37.46 | 37.7% | 1.6726x | 20.91% | 200,188.20 |
| kmeans | 1 | 18.7758 | 18.15-19.33 | 3.17% | 14.57 | 9.55 | 42.90 | 43.8% | 1.0000x | 100.00% | 28,862.10 |
| kmeans | 2 | 19.1677 | 18.62-19.93 | 3.56% | 13.97 | 9.59 | 42.73 | 44.9% | 0.9796x | 48.98% | 28,271.99 |
| kmeans | 4 | 15.4974 | 15.31-15.84 | 1.92% | 12.72 | 9.54 | 37.75 | 41.0% | 1.2115x | 30.29% | 34,967.74 |
| kmeans | 8 | 14.6212 | 14.27-14.86 | 2.10% | 12.37 | 9.63 | 36.62 | 39.9% | 1.2842x | 16.05% | 37,063.32 |

Key observations:
- **Fixed session overhead:** Spark init and teardown took `9.36-9.92 s` (mean `9.64 s`) per subprocess run. Consequently, ML compute (`job_elapsed_sec`) accounts for only `37.7%-44.9%` of end-to-end subprocess wall time.
- **Data loading also scaled:** `load_sec` decreased from `21.37 s` to `13.68 s` (`-36.0%`) for `linear_regression` and from `14.57 s` to `12.37 s` (`-15.1%`) for `kmeans`, reducing total `wall_elapsed_sec` by `31.5%` and `14.6%` respectively at 8 workers.

Supplementary chart: `docs/evidence/b05-analysis/b05_azure_time_breakdown.png`

## 3. Hybrid Host Placement Discovery (`actual_executor_hosts`)

The Spark Master cluster has 8 registered 1-core workers (`2048 MB` declared memory each in the official `spark-cluster.json` snapshot, `16,384 MB` total),
split across 6 standalone ACI hosts (`10.42.2.4`-`10.42.2.9`, port `7078`) and 1 VM host (`10.42.1.5`, 2 workers on ports `7078` and `7079`).
Checking `actual_executor_hosts` in `docs/evidence/b04-azure/b04_cluster_raw.csv` reveals the exact placement used in both workloads:

| Workers | Unique Hosts | Observed `actual_executor_hosts` | Placement |
|---:|---:|---|---|
| 1 | 1 | `10.42.2.9` | ACI only |
| 2 | 2 | `10.42.2.8,10.42.2.9` | ACI only |
| 4 | 4 | `10.42.2.4,10.42.2.7,10.42.2.8,10.42.2.9` | ACI only |
| 8 | 7 | `10.42.1.5,10.42.2.4,10.42.2.5,10.42.2.6,10.42.2.7,10.42.2.8,10.42.2.9` | VM (2 workers) + ACI (6 workers) |

Notice that the 1-, 2-, and 4-worker runs executed solely on ACI containers, and the 2 co-located VM workers (`10.42.1.5`) only entered at `workers=8`
(explaining `7` unique host IPs for `8` executors). This likely contributed to the higher variance observed at `workers=8` for `linear_regression`
(`std=0.6838 s`, `CV=4.85%`, compared with `std=0.3891 s`, `CV=2.55%` at 4 workers).

## 4. Incremental Gains & Amdahl's Law Fit (Descriptive Estimate)

Fitting Amdahl's model `S(n) = 1 / (f + (1 - f) / n)` via least squares on `T(n)/T(1)` across `n = 1, 2, 4, 8` summarizes the diminishing returns
(treat `f` as an *effective* non-parallelized fraction combining serial driver work, coordination, and network/storage overhead -- not an isolated profiling measurement):

- **`linear_regression` (2,824,462 rows):** step gains `1->2: 6.12 s (25.9%)`, `2->4: 2.19 s (12.5%)`, `4->8: 1.18 s (7.7%)`. Best-fit `f ~ 52.8%` (parallelizable `~47.2%`, asymptotic ceiling `~1.90x` if load remains fixed, `RMSE = 0.026`).
- **`kmeans` (541,909 rows):** step changes `1->2: -0.39 s (-2.1%)`, `2->4: 3.67 s (19.1%)`, `4->8: 0.88 s (5.7%)`. Best-fit `f ~ 80.1%` (asymptotic ceiling `~1.25x`, `RMSE = 0.077`). At `workers=2`, the measured ranges overlap (`18.15-19.33 s` vs. `18.62-19.93 s`) and medians are nearly identical (`18.85 s` vs. `18.95 s`), consistent with communication/iteration overhead offsetting the gain on a smaller 2-feature dataset.

Supplementary chart (separate scales, never overlaid): `docs/evidence/b05-analysis/b05_speedup_amdahl_vs_local.png`

## 5. ML Output Stability & Data Quality Observations

- **`linear_regression` (`yellow_tripdata_2024-01.parquet`):** metrics were identical across all 3 repeats within each worker count, and shifted slightly across worker counts (`R^2` from `0.986299` to `0.986998`, `RMSE` from `2.684009` to `2.747787`). This is likely caused by `randomSplit` sensitivity to input partitioning because `spark.default.parallelism` and `spark.sql.shuffle.partitions` scaled with worker count (`2, 4, 8, 16`).
- **`kmeans` (`online_retail.csv`, `k=3`):** `silhouette` was `0.999996` across all 16 runs (warmup + measured), while `wssse` varied only in low-order floating-point digits (`6756267117.557432` to `6756267117.561516`). A silhouette score near `1.0` on unscaled retail quantities/prices is probably driven by extreme outliers or negative returns forming isolated clusters rather than well-separated customer segments.

## 6. Local Reference Comparison (Strictly Separate Environment)

A separate local Windows 11 reference run (8 CPUs, `local[n]`, `50,000` synthetic rows, `seed=42`, 3 repeats + 1 warmup, generated Dec 18, 2026 in `benchmarks/b04_local_report.md` prior to commit `53c5cd0` schema additions) is recorded below only to show why local thread scaling cannot stand in for distributed cluster benchmarks:

| Workload | Dataset | Workers | Mean (s) | Median (s) | Std (s) | Speedup | Eff. (%) | Throughput (rows/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| linear_regression | synthetic_taxi_50000 | 1 | 5.4220 | 5.3797 | 0.0893 | 1.0000x | 100.00% | 9,221.69 |
| linear_regression | synthetic_taxi_50000 | 2 | 6.9874 | 7.0607 | 0.1574 | 0.7760x | 38.80% | 7,155.77 |
| linear_regression | synthetic_taxi_50000 | 4 | 7.0694 | 7.0079 | 0.2692 | 0.7670x | 19.17% | 7,072.70 |
| linear_regression | synthetic_taxi_50000 | 8 | 6.5526 | 6.5031 | 0.1223 | 0.8275x | 10.34% | 7,630.52 |
| kmeans | synthetic_retail_50000 | 1 | 8.1299 | 8.2143 | 0.1916 | 1.0000x | 100.00% | 6,150.16 |
| kmeans | synthetic_retail_50000 | 2 | 10.4566 | 9.1619 | 2.3068 | 0.7775x | 38.87% | 4,781.68 |
| kmeans | synthetic_retail_50000 | 4 | 11.0491 | 11.5737 | 1.3861 | 0.7358x | 18.39% | 4,525.26 |
| kmeans | synthetic_retail_50000 | 8 | 10.5921 | 10.2130 | 0.6859 | 0.7675x | 9.59% | 4,720.48 |

- **Why outcomes diverge:** Azure datasets are `56.5x` larger (`linear_regression`) and `10.8x` larger (`kmeans`) than the 50k local synthetic inputs. Local `local[8]` slowed down relative to `local[1]` (`0.8275x` for `linear_regression`, `0.7675x` for `kmeans`) due to single-JVM thread contention and scheduling overhead on small data, whereas Azure delivered positive scaling (`1.6726x` and `1.2842x`) and much higher 8-worker throughput (`26.2x` higher for `linear_regression`: `200,188.20` vs. `7,630.52` rows/s; `7.9x` higher for `kmeans`: `37,063.32` vs. `4,720.48` rows/s).

## 7. Engineering Recommendations (Follow-Up Scope)

1. **Keep long-lived Spark sessions in production** (as in `SparkManager`) to amortize the `~9.6 s` session init/teardown overhead seen in isolated benchmark subprocesses.
2. **Evaluate higher executor memory and tuned partitioning on larger data:** official runs allocated `768m` per executor (`37.5%` of the `2048 MB` declared per worker in `spark-cluster.json`). Testing larger memory and datasets would better stress distributed scaling beyond Spark's fixed overhead.
3. **Harden ML preprocessing & split determinism:** filter extreme outliers/returns and apply feature scaling before `kmeans`, and ensure deterministic train/test splits if identical `R^2`/`RMSE` values are required across differing partition counts.
