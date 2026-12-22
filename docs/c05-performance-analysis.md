# C-05: Performance Experiments on the Azure Cluster (Issue #15)

This document analyses the official B-04 benchmark run on the Azure hybrid Spark cluster and explains how to reproduce it. All numbers come from `docs/evidence/b04-azure/` (unmodified outputs of `scripts/benchmark_b04.py`).

## 1. Setup

| Item | Value |
|---|---|
| Code version | `develop` at `740a279` (`docs/evidence/b04-azure/commit.txt`) |
| Cluster | Spark Standalone, Master `spark://10.42.1.4:7077`, 8 workers |
| Topology | Hybrid: 2 workers on 1 VM (`Standard_B4s_v2`) + 6 standalone ACI workers (1 core each) |
| Executor settings | 1 core, 768 MB, `blockManager.port=7338`, dynamic allocation off |
| Master / driver VM | `Standard_B2s_v2` (2 vCPUs) |
| Seed / repeats / warmup | 42 / 3 measured / 1 warmup per setting (warmup excluded) |
| Timeout per run | 300 s |
| Worker verification | `--strict-workers`; observed executors equal the requested count in every measured run |
| Result | 24 measured runs ok, 0 failed, 0 timeout, 8 warmup |

Workloads and data (SHA-256 in `dataset-sha256.txt`):

- `linear_regression` on NYC Yellow Taxi 2024-01 (Parquet), 2,824,462 rows after loading.
- `kmeans` (k = 3, features `Quantity`, `UnitPrice`) on UCI Online Retail (CSV), 541,909 rows.

`job_elapsed_sec` measures only the ML job, after the input is cached and counted. Load time is recorded separately in the raw file.

## 2. Results

Mean of 3 measured runs per setting (time in seconds). Speedup = T1 / Tn. Efficiency = Speedup / n.

| Workload | Workers | Mean (s) | Std (s) | Speedup | Efficiency (%) | Rows/s |
|---|---:|---:|---:|---:|---:|---:|
| linear_regression | 1 | 23.60 | 0.48 | 1.00 | 100.0 | 119,689 |
| linear_regression | 2 | 17.48 | 0.39 | 1.35 | 67.5 | 161,587 |
| linear_regression | 4 | 15.29 | 0.39 | 1.54 | 38.6 | 184,737 |
| linear_regression | 8 | 14.11 | 0.68 | 1.67 | 20.9 | 200,188 |
| kmeans | 1 | 18.78 | 0.59 | 1.00 | 100.0 | 28,862 |
| kmeans | 2 | 19.17 | 0.68 | 0.98 | 49.0 | 28,272 |
| kmeans | 4 | 15.50 | 0.30 | 1.21 | 30.3 | 34,968 |
| kmeans | 8 | 14.62 | 0.31 | 1.28 | 16.1 | 37,063 |

Charts: `b04_cluster_time.png`, `b04_cluster_speedup.png`, `b04_cluster_efficiency.png` in `docs/evidence/b04-azure/`.

## 3. What the data shows

- Adding workers reduced the ML time for both workloads once more than 2 executors were used, so the distributed cluster does help.
- The gain is modest. At 8 workers the speedup is 1.67 (linear regression) and 1.28 (k-means), far from the ideal 8. Efficiency falls steadily as workers are added.
- Linear regression scales better than k-means. It runs on about five times more rows.
- K-means with 2 workers (19.17 s) is not faster than with 1 worker (18.78 s). The difference is within the run-to-run spread (std about 0.6 s), so we do not claim any speedup at 2 workers for this workload.
- The curves flatten between 4 and 8 workers: the extra gain from 4 to 8 is about 1.2 s for linear regression and about 0.9 s for k-means.
- Run-to-run variation is small (std 0.3 to 0.7 s), so the trends above are not noise.

## 4. Likely causes (not measured separately)

These are plausible explanations. This benchmark did not isolate them, so treat them as hypotheses, not findings.

- **Small inputs.** Both datasets are small (about 50 MB). A fixed Spark cost (scheduling, stages, shuffles) is a large part of each ML run, so extra executors cannot cut it.
- **Hybrid topology.** Two workers share one VM, while six run in separate containers with different network paths to the shared Azure Files storage and to the driver. Scaling across 1, 2, 4 and 8 workers therefore mixes different resources.
- **Driver and Master on a 2-vCPU VM.** The driver collects results and coordinates stages on a small machine.
- **Shared storage reads.** All executors read from Azure Files, which can limit throughput.

## 5. Limitations

- One cluster session and 3 repeats per setting. Confidence is limited to this environment.
- The cluster is hybrid and not a uniform set of machines, so results do not generalise to other clusters.
- Only two workloads and two datasets were measured.
- Local `local[n]` runs are a different environment and are not compared with these results.
- Speedup is relative to 1 executor on the same cluster, not to a separate single-machine implementation.

## 6. How to reproduce

On the Master VM, with the datasets on the shared storage:

```bash
python scripts/benchmark_b04.py --mode cluster \
  --master spark://<MASTER_HOST>:7077 --master-ui-url http://<MASTER_HOST>:8080 \
  --workers 1,2,4,8 --workloads linear_regression,kmeans \
  --repeats 3 --warmup 1 --seed 42 \
  --executor-cores 1 --executor-memory 768m --block-manager-port 7338 \
  --timeout-sec 300 --strict-workers \
  --taxi-input /mnt/cloud-datasets/benchmark/yellow_tripdata_2024-01.parquet \
  --retail-input /mnt/cloud-datasets/benchmark/online_retail.csv \
  --output-dir benchmarks

python scripts/plot_b04.py --summary-csv benchmarks/b04_cluster_summary.csv \
  --mode cluster --output-dir benchmarks
```

Requirements:

- All 8 workers must be registered (Master UI `/json/` shows `aliveworkers = 8`).
- Datasets must match the SHA-256 values in `docs/evidence/b04-azure/dataset-sha256.txt`.
- Use `--strict-workers` so a run with the wrong number of executors is recorded as failed and not as a measurement.
- Stop the VMs and containers after the run to avoid cost.
