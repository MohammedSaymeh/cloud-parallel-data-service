# C-03 - Distributed Spark Workers

## Environment

- Ubuntu 24.04 under WSL2
- Python 3.12
- Java 21
- Apache Spark 4.3.0
- Spark Standalone Master
- Two independent worker processes on one host
- Two CPU cores and 1024 MiB per worker

## Configuration

| Variable | Test value |
|---|---|
| SPARK_MASTER_URL | spark://127.0.0.1:7077 |
| SPARK_AVAILABLE_WORKERS | 2 |
| SPARK_WORKER_CORES | 2 |
| SPARK_EXECUTOR_MEMORY | 768m |
| SPARK_DRIVER_MEMORY | 1g |
| SPARK_DRIVER_HOST | 127.0.0.1 |

When SPARK_MASTER_URL is unset, local execution remains supported.

Distributed execution uses client deployment mode,
fixed executor cores and spark.cores.max.

## Validation Results

Test date: 2026-12-17

| Test | Duration | Result |
|---|---:|---|
| Distributed smoke test - 1M elements | 2.54s job stage execution | PASS |
| Stats - 1 worker | 33.27s | PASS |
| Stats - 2 workers | 42.19s | PASS |
| Stats through HTTP API | 57.43s | PASS |
| Linear Regression through API | 55.31s | PASS |
| Distributed Data Cleaning | 65.14s | PASS |
| Local mode regression | 37.57s | PASS |
| Worker count validation | 6/6 | PASS |
| API validation | 6/6 | PASS |
| Results API | - | PASS |
| History API | - | PASS |

Executor allocation was verified using Spark logs.

These timings are integration observations,
not formal performance benchmark results.

## Current Limitations

- Only one and two workers have been tested.
- Four and eight workers require additional resources.
- Configured worker capacity is static, not live discovery.
- Worker allocation can depend on available cluster resources.
- Workers currently share one WSL2 host and filesystem.
- Cloud deployment requires shared dataset access and private networking.
- Cleaning was tested through SparkManager, pending A-02 integration.
- ML integration was tested before B-03 was merged.
- Automated regression tests and cloud validation remain pending.
- Spark services must not be exposed publicly without security controls.
