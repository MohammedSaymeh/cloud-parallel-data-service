# B-04 Benchmark Results (CLUSTER)

- **Generated:** `2026-12-21T22:30:00.090505+00:00`
- **Mode:** `cluster`
- **Master:** `spark://10.42.1.4:7077`
- **Seed:** `42`
- **Warmup runs per setting (excluded from stats):** `1`
- **Measured repeats per setting:** `3`
- **Per-run timeout (s):** `300`
- **Run totals:** `ok=24 | failed=0 | timeout=0 | warmup=8`
- **Host:** `Linux-7.0.0-1020-azure-x86_64-with-glibc2.39 | CPUs: 2`
- **Cluster Spark Config:** `executor.cores=1, executor.memory=768m, blockManager.port=7338, dynamicAllocation.enabled=false`
- **Cluster Topology:** `Hybrid - 2 Spark Workers on 1 VM + 6 standalone ACI Workers (8 total)`

| Workload | Dataset | Workers | Obs. Exec. | Runs (ok/fail/to) | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| kmeans | online_retail.csv | 1 | 1 | 3/0/0 | 18.7758 | 18.8492 | 0.5945 | 1.0 | 100.0 | 28862.1 |
| kmeans | online_retail.csv | 2 | 2 | 3/0/0 | 19.1677 | 18.9458 | 0.6829 | 0.9796 | 48.98 | 28271.99 |
| kmeans | online_retail.csv | 4 | 4 | 3/0/0 | 15.4974 | 15.3387 | 0.2979 | 1.2115 | 30.29 | 34967.74 |
| kmeans | online_retail.csv | 8 | 8 | 3/0/0 | 14.6212 | 14.7318 | 0.3064 | 1.2842 | 16.05 | 37063.32 |
| linear_regression | yellow_tripdata_2024-01.parquet | 1 | 1 | 3/0/0 | 23.5983 | 23.7873 | 0.4752 | 1.0 | 100.0 | 119689.21 |
| linear_regression | yellow_tripdata_2024-01.parquet | 2 | 2 | 3/0/0 | 17.4796 | 17.3471 | 0.385 | 1.3501 | 67.5 | 161586.5 |
| linear_regression | yellow_tripdata_2024-01.parquet | 4 | 4 | 3/0/0 | 15.2891 | 15.4436 | 0.3891 | 1.5435 | 38.59 | 184736.57 |
| linear_regression | yellow_tripdata_2024-01.parquet | 8 | 8 | 3/0/0 | 14.109 | 14.3868 | 0.6838 | 1.6726 | 20.91 | 200188.2 |

## Metric Definitions & Notes

- **Execution Time (`job_elapsed_sec`):** measured after input caching (`load_sec`), covering synchronous `run_ml_job(df, params)` execution (`fit`, `transform`, `evaluate`, `collect`).
- **Speedup:** `T1 / Tn` using mean `job_elapsed_sec` of successful measured runs at 1 worker (`T1`).
- **Efficiency (%):** `(Speedup / n) * 100`.
- **Throughput (rows/s):** `rows_used / Mean (s)`.
- Warmup, failed, and timed-out runs are saved in raw artifacts (`raw.csv`, `results.json`) and excluded from summary statistics.
- **Hybrid Azure Limitation:** 2 Spark Workers share a single VM while 6 ACI Workers run independently. Resource contention on the VM and network latency differences between VM and ACI containers can affect scaling and variance.
