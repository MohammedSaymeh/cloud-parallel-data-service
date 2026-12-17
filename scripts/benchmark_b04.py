import argparse
import csv
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JOBS_DIR = os.path.join(ROOT_DIR, "backend", "jobs")
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)
if JOBS_DIR not in sys.path:
    sys.path.insert(0, JOBS_DIR)


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


def _parse_int_list(raw):
    return [int(x.strip()) for x in raw.split(",") if x.strip()]


def _parse_str_list(raw):
    return [x.strip() for x in raw.split(",") if x.strip()]


def _build_synthetic_taxi_df(spark, rows, seed):
    from pyspark.sql import functions as F
    return (
        spark.range(rows)
        .withColumn("passenger_count", ((F.col("id") % F.lit(4)) + F.lit(1)).cast("double"))
        .withColumn("trip_distance", (F.lit(0.5) + F.rand(seed) * F.lit(15.0)).cast("double"))
        .withColumn("fare_amount", (F.lit(2.5) + F.col("trip_distance") * F.lit(2.8)).cast("double"))
        .withColumn("tip_amount", (F.col("fare_amount") * (F.lit(0.1) + F.rand(seed + 1) * F.lit(0.15))).cast("double"))
        .withColumn("total_amount", (F.col("fare_amount") + F.col("tip_amount") + F.lit(1.5)).cast("double"))
    )


def _build_synthetic_retail_df(spark, rows, seed):
    from pyspark.sql import functions as F
    return (
        spark.range(rows)
        .withColumn("Quantity", ((F.col("id") % F.lit(20)) + F.lit(1)).cast("double"))
        .withColumn("UnitPrice", (F.lit(1.0) + F.rand(seed) * F.lit(50.0)).cast("double"))
    )


def _run_single(args):
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    if args.mode == "local":
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    from pyspark.sql import SparkSession
    from backend.jobs import utils as job_utils
    from backend.jobs.ml_job import run_ml_job

    if hasattr(job_utils, "configure_hadoop_on_windows"):
        job_utils.configure_hadoop_on_windows()

    builder = SparkSession.builder.appName(f"B04_{args.mode}_{args.single_workload}_w{args.single_workers}")
    if args.mode == "local":
        builder = builder.master(f"local[{args.single_workers}]")
        master_used = f"local[{args.single_workers}]"
    else:
        if not args.master:
            raise ValueError("--master is required when --mode cluster is selected.")
        builder = (
            builder.master(args.master)
            .config("spark.cores.max", str(args.single_workers))
            .config("spark.default.parallelism", str(args.single_workers * 2))
        )
        master_used = args.master

    builder = builder.config("spark.sql.shuffle.partitions", str(max(2, args.single_workers * 2)))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    record = {
        "timestamp": _utc_now(),
        "mode": args.mode,
        "master": master_used,
        "workload": args.single_workload,
        "workers": args.single_workers,
        "run_index": args.single_run_index,
        "is_warmup": bool(args.single_warmup),
        "seed": args.seed,
        "spark_version": spark.version,
        "python_version": platform.python_version(),
        "status": "ok",
        "error": "",
        "dataset_source": "synthetic",
        "rows_used": 0,
        "load_sec": 0.0,
        "job_elapsed_sec": 0.0,
        "metrics_json": "{}",
    }

    try:
        t_load = time.perf_counter()
        if args.single_workload == "linear_regression":
            if args.taxi_input:
                df = job_utils.read_data(spark, args.taxi_input)
                record["dataset_source"] = os.path.basename(args.taxi_input)
            else:
                df = _build_synthetic_taxi_df(spark, args.synthetic_rows, args.seed)
                record["dataset_source"] = f"synthetic_taxi_{args.synthetic_rows}"
            params = {
                "algorithm": "linear_regression",
                "target_col": "total_amount",
                "feature_cols": ["trip_distance", "fare_amount", "passenger_count", "tip_amount"],
                "test_size": 0.2,
            }
        elif args.single_workload == "kmeans":
            if args.retail_input:
                df = job_utils.read_data(spark, args.retail_input)
                record["dataset_source"] = os.path.basename(args.retail_input)
            else:
                df = _build_synthetic_retail_df(spark, args.synthetic_rows, args.seed)
                record["dataset_source"] = f"synthetic_retail_{args.synthetic_rows}"
            params = {
                "algorithm": "kmeans",
                "feature_cols": ["Quantity", "UnitPrice"],
                "k": 3,
            }
        else:
            raise ValueError(f"Unsupported workload '{args.single_workload}'.")

        df = df.cache()
        df.count()
        record["load_sec"] = round(time.perf_counter() - t_load, 4)

        t_job = time.perf_counter()
        result = run_ml_job(df, params)
        record["job_elapsed_sec"] = round(time.perf_counter() - t_job, 4)
        record["rows_used"] = int(result.get("rows_used", 0))
        record["metrics_json"] = json.dumps(result.get("metrics", {}), ensure_ascii=False)
        df.unpersist()
    except Exception as exc:
        record["status"] = "failed"
        record["error"] = str(exc)
    finally:
        spark.stop()

    with open(args.single_result_file, "w", encoding="utf-8") as rf:
        json.dump(record, rf, ensure_ascii=False)


def _compute_summary(raw_records, workers_list):
    grouped = {}
    for rec in raw_records:
        if rec["is_warmup"] or rec["status"] != "ok":
            continue
        key = (rec["workload"], rec["workers"])
        grouped.setdefault(key, []).append(rec)

    baseline_map = {}
    for (wl, w), recs in grouped.items():
        if w == 1:
            baseline_map[wl] = statistics.mean([r["job_elapsed_sec"] for r in recs])

    summary_rows = []
    workloads_seen = sorted({wl for wl, _ in grouped.keys()})
    for wl in workloads_seen:
        t1_mean = baseline_map.get(wl)
        for w in workers_list:
            recs = grouped.get((wl, w))
            if not recs:
                continue
            times = [r["job_elapsed_sec"] for r in recs]
            mean_sec = statistics.mean(times)
            median_sec = statistics.median(times)
            std_sec = statistics.stdev(times) if len(times) >= 2 else 0.0
            rows_mean = statistics.mean([r["rows_used"] for r in recs])
            speedup = (t1_mean / mean_sec) if (t1_mean and mean_sec > 0) else None
            efficiency_pct = ((speedup / w) * 100.0) if speedup is not None else None
            throughput = (rows_mean / mean_sec) if mean_sec > 0 else None

            summary_rows.append({
                "mode": recs[0]["mode"],
                "workload": wl,
                "dataset_source": recs[0]["dataset_source"],
                "workers": w,
                "runs_ok": len(recs),
                "rows_used": int(round(rows_mean)),
                "mean_sec": round(mean_sec, 4),
                "median_sec": round(median_sec, 4),
                "std_sec": round(std_sec, 4),
                "min_sec": round(min(times), 4),
                "max_sec": round(max(times), 4),
                "speedup": round(speedup, 4) if speedup is not None else "",
                "efficiency_pct": round(efficiency_pct, 2) if efficiency_pct is not None else "",
                "throughput_rows_per_sec": round(throughput, 2) if throughput is not None else "",
            })
    return summary_rows


def _write_markdown_report(path, mode, meta, summary_rows):
    lines = [
        f"# B-04 Benchmark Results ({mode.upper()})",
        "",
        f"- **Generated:** `{meta['generated_at']}`",
        f"- **Mode:** `{mode}`",
        f"- **Master:** `{meta['master']}`",
        f"- **Seed:** `{meta['seed']}`",
        f"- **Warmup runs per setting:** `{meta['warmup']}`",
        f"- **Measured repeats per setting:** `{meta['repeats']}`",
        f"- **Host:** `{meta['platform']} | CPUs: {meta['cpu_count']}`",
        "",
        "| Workload | Dataset | Workers | Runs | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in summary_rows:
        lines.append(
            f"| {r['workload']} | {r['dataset_source']} | {r['workers']} | {r['runs_ok']} "
            f"| {r['mean_sec']} | {r['median_sec']} | {r['std_sec']} | {r['speedup']} "
            f"| {r['efficiency_pct']} | {r['throughput_rows_per_sec']} |"
        )
    if not summary_rows:
        lines.append("| (pending run) | - | - | - | - | - | - | - | - | - |")

    with open(path, "w", encoding="utf-8") as mf:
        mf.write("\n".join(lines) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["local", "cluster"], default="local")
    parser.add_argument("--master", default="")
    parser.add_argument("--workers", default="1,2,4,8")
    parser.add_argument("--workloads", default="linear_regression,kmeans")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--taxi-input", default="")
    parser.add_argument("--retail-input", default="")
    parser.add_argument("--synthetic-rows", type=int, default=50000)
    parser.add_argument("--output-dir", default="benchmarks")
    parser.add_argument("--dry-run", action="store_true")

    parser.add_argument("--single-run", action="store_true")
    parser.add_argument("--single-workload", default="")
    parser.add_argument("--single-workers", type=int, default=1)
    parser.add_argument("--single-run-index", type=int, default=0)
    parser.add_argument("--single-warmup", type=int, default=0)
    parser.add_argument("--single-result-file", default="")

    args = parser.parse_args()

    if args.single_run:
        _run_single(args)
        return

    workers_list = _parse_int_list(args.workers)
    workloads = _parse_str_list(args.workloads)
    total_measured = len(workloads) * len(workers_list) * args.repeats
    total_warmup = len(workloads) * len(workers_list) * args.warmup

    if args.dry_run:
        print(f"MODE={args.mode} | MASTER={args.master or 'local[n]'} | SEED={args.seed}")
        print(f"WORKLOADS={workloads} | WORKERS={workers_list}")
        print(f"WARMUP_RUNS={total_warmup} | MEASURED_RUNS={total_measured} | TOTAL={total_warmup + total_measured}")
        for wl in workloads:
            for w in workers_list:
                print(f"  - workload={wl} | workers={w} | warmup={args.warmup} | repeats={args.repeats}")
        return

    os.makedirs(args.output_dir, exist_ok=True)
    raw_records = []

    for wl in workloads:
        for w in workers_list:
            schedule = [(True, i) for i in range(1, args.warmup + 1)] + [(False, i) for i in range(1, args.repeats + 1)]
            for is_warmup, run_idx in schedule:
                with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
                    temp_result_path = tf.name
                try:
                    cmd = [
                        sys.executable,
                        os.path.abspath(__file__),
                        "--single-run",
                        "--mode", args.mode,
                        "--master", args.master,
                        "--seed", str(args.seed),
                        "--taxi-input", args.taxi_input,
                        "--retail-input", args.retail_input,
                        "--synthetic-rows", str(args.synthetic_rows),
                        "--single-workload", wl,
                        "--single-workers", str(w),
                        "--single-run-index", str(run_idx),
                        "--single-warmup", "1" if is_warmup else "0",
                        "--single-result-file", temp_result_path,
                    ]
                    label = "warmup" if is_warmup else f"run {run_idx}/{args.repeats}"
                    print(f"[{args.mode}] workload={wl} workers={w} ({label})...")
                    t_wall = time.perf_counter()
                    proc = subprocess.run(cmd, cwd=ROOT_DIR, check=False)
                    wall_sec = round(time.perf_counter() - t_wall, 4)

                    if os.path.exists(temp_result_path) and os.path.getsize(temp_result_path) > 0:
                        with open(temp_result_path, "r", encoding="utf-8") as rf:
                            rec = json.load(rf)
                    else:
                        rec = {
                            "timestamp": _utc_now(),
                            "mode": args.mode,
                            "master": args.master or f"local[{w}]",
                            "workload": wl,
                            "workers": w,
                            "run_index": run_idx,
                            "is_warmup": is_warmup,
                            "seed": args.seed,
                            "spark_version": "",
                            "python_version": platform.python_version(),
                            "status": "failed",
                            "error": f"Subprocess exited with code {proc.returncode}",
                            "dataset_source": "",
                            "rows_used": 0,
                            "load_sec": 0.0,
                            "job_elapsed_sec": 0.0,
                            "metrics_json": "{}",
                        }
                    rec["wall_elapsed_sec"] = wall_sec
                    raw_records.append(rec)
                    print(f"  -> status={rec['status']} job={rec['job_elapsed_sec']}s wall={wall_sec}s")
                finally:
                    if os.path.exists(temp_result_path):
                        os.remove(temp_result_path)

    raw_csv_path = os.path.join(args.output_dir, f"b04_{args.mode}_raw.csv")
    if raw_records:
        raw_fields = list(raw_records[0].keys())
        with open(raw_csv_path, "w", newline="", encoding="utf-8") as cf:
            writer = csv.DictWriter(cf, fieldnames=raw_fields)
            writer.writeheader()
            writer.writerows(raw_records)

    summary_rows = _compute_summary(raw_records, workers_list)
    summary_csv_path = os.path.join(args.output_dir, f"b04_{args.mode}_summary.csv")
    summary_fields = [
        "mode", "workload", "dataset_source", "workers", "runs_ok", "rows_used",
        "mean_sec", "median_sec", "std_sec", "min_sec", "max_sec",
        "speedup", "efficiency_pct", "throughput_rows_per_sec",
    ]
    with open(summary_csv_path, "w", newline="", encoding="utf-8") as sf:
        writer = csv.DictWriter(sf, fieldnames=summary_fields)
        writer.writeheader()
        writer.writerows(summary_rows)

    meta = {
        "generated_at": _utc_now(),
        "mode": args.mode,
        "master": args.master or "local[n]",
        "seed": args.seed,
        "warmup": args.warmup,
        "repeats": args.repeats,
        "workloads": workloads,
        "workers": workers_list,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
    }
    json_path = os.path.join(args.output_dir, f"b04_{args.mode}_results.json")
    with open(json_path, "w", encoding="utf-8") as jf:
        json.dump({"metadata": meta, "summary": summary_rows, "raw_runs": raw_records}, jf, indent=2, ensure_ascii=False)

    md_path = os.path.join(args.output_dir, f"b04_{args.mode}_report.md")
    _write_markdown_report(md_path, args.mode, meta, summary_rows)
    print(f"Saved B-04 artifacts to {args.output_dir}/")


if __name__ == "__main__":
    main()