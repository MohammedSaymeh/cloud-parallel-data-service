import argparse
import csv
import json
import os
import platform
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JOBS_DIR = os.path.join(ROOT_DIR, "backend", "jobs")
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)
if JOBS_DIR not in sys.path:
    sys.path.insert(0, JOBS_DIR)

RAW_FIELDS = [
    "timestamp",
    "mode",
    "master",
    "workload",
    "workers",
    "requested_cores_max",
    "master_alive_workers",
    "master_alive_cores",
    "actual_executors",
    "actual_executor_cores",
    "actual_executor_hosts",
    "actual_executor_hosts_count",
    "executor_probe_source",
    "workers_matched",
    "executor_cores_cfg",
    "executor_memory_cfg",
    "block_manager_port_cfg",
    "dynamic_allocation_cfg",
    "default_parallelism_cfg",
    "shuffle_partitions_cfg",
    "timeout_sec",
    "run_index",
    "is_warmup",
    "seed",
    "spark_version",
    "python_version",
    "status",
    "error",
    "dataset_source",
    "rows_used",
    "load_sec",
    "job_elapsed_sec",
    "wall_elapsed_sec",
    "metrics_json",
]

SUMMARY_FIELDS = [
    "mode",
    "workload",
    "dataset_source",
    "workers",
    "runs_ok",
    "runs_failed",
    "runs_timeout",
    "actual_executors_observed",
    "master_alive_workers_observed",
    "rows_used",
    "mean_sec",
    "median_sec",
    "std_sec",
    "min_sec",
    "max_sec",
    "speedup",
    "efficiency_pct",
    "throughput_rows_per_sec",
]


def _utc_now():
    return datetime.now(timezone.utc).isoformat()


def _parse_int_list(raw):
    vals = [int(x.strip()) for x in raw.split(",") if x.strip()]
    if not vals or any(v < 1 for v in vals):
        raise ValueError("--workers must contain positive integers (e.g., 1,2,4,8).")
    return vals


def _parse_str_list(raw):
    vals = [x.strip() for x in raw.split(",") if x.strip()]
    if not vals:
        raise ValueError("--workloads must contain at least one workload.")
    return vals


def _write_text_atomic(path, content):
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8", newline="") as f:
        f.write(content)
    os.replace(tmp_path, path)


def _write_csv_atomic(path, fieldnames, rows):
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8", newline="") as cf:
        writer = csv.DictWriter(cf, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})
    os.replace(tmp_path, path)


def _extract_host(host_port):
    if not host_port:
        return ""
    s = str(host_port).strip()
    if s.startswith("[") and "]" in s:
        return s.split("]", 1)[0].lstrip("[")
    if ":" in s:
        return s.rsplit(":", 1)[0]
    return s


def _master_ui_json_url(master_url, master_ui_url=""):
    if master_ui_url:
        u = master_ui_url.strip().rstrip("/")
        return u if u.endswith("/json") else f"{u}/json/"
    if master_url and master_url.startswith("spark://"):
        first = master_url[len("spark://"):].split(",", 1)[0].strip()
        host = _extract_host(first)
        if host:
            return f"http://{host}:8080/json/"
    return ""


def _probe_master_workers(master_url, master_ui_url=""):
    url = _master_ui_json_url(master_url, master_ui_url)
    if not url:
        return None, None
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        workers = data.get("workers") or []
        alive = [w for w in workers if str(w.get("state", "")).upper() == "ALIVE"]
        alive_cores = sum(int(w.get("cores", 0) or 0) for w in alive)
        return len(alive), alive_cores
    except Exception:
        return None, None


def _probe_active_executors(spark, mode):
    sc = spark.sparkContext
    ui_url = getattr(sc, "uiWebUrl", None)
    app_id = getattr(sc, "applicationId", None)

    candidates = []
    if ui_url and app_id:
        base = ui_url.rstrip("/")
        candidates.append(f"{base}/api/v1/applications/{app_id}/executors")
        parsed = urllib.parse.urlparse(base)
        if parsed.port:
            local_url = f"http://127.0.0.1:{parsed.port}/api/v1/applications/{app_id}/executors"
            if local_url not in candidates:
                candidates.append(local_url)

    for url in candidates:
        try:
            with urllib.request.urlopen(url, timeout=3) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            if not isinstance(data, list):
                continue
            if mode == "local":
                driver = next((x for x in data if str(x.get("id", "")) == "driver"), None)
                cores = int(driver.get("totalCores", 0) or 0) if driver else int(sc.defaultParallelism)
                return {
                    "actual_executors": 1,
                    "actual_executor_cores": cores,
                    "actual_executor_hosts": "local",
                    "actual_executor_hosts_count": 1,
                    "executor_probe_source": "spark_ui_local",
                }
            execs = [
                x for x in data
                if str(x.get("id", "")) != "driver" and x.get("isActive", True) is not False
            ]
            hosts = sorted({h for h in (_extract_host(x.get("hostPort", "")) for x in execs) if h})
            total_cores = sum(int(x.get("totalCores", 0) or 0) for x in execs)
            return {
                "actual_executors": len(execs),
                "actual_executor_cores": total_cores,
                "actual_executor_hosts": ",".join(hosts),
                "actual_executor_hosts_count": len(hosts),
                "executor_probe_source": "spark_ui_api",
            }
        except Exception:
            continue

    if mode == "local":
        return {
            "actual_executors": 1,
            "actual_executor_cores": int(sc.defaultParallelism),
            "actual_executor_hosts": "local",
            "actual_executor_hosts_count": 1,
            "executor_probe_source": "spark_default_parallelism",
        }

    try:
        infos = sc._jsc.sc().statusTracker().getExecutorInfos()
        driver_bm_host = ""
        driver_bm_port = None
        source = "status_tracker_incl_driver"
        try:
            bm_id = sc._jsc.sc().env().blockManager().blockManagerId()
            driver_bm_host = str(bm_id.host())
            driver_bm_port = int(bm_id.port())
            source = "status_tracker_fallback"
        except Exception:
            pass

        non_driver = []
        for info in infos:
            ihost = str(info.host())
            iport = int(info.port())
            if driver_bm_host and driver_bm_port is not None and ihost == driver_bm_host and iport == driver_bm_port:
                continue
            non_driver.append(ihost)

        hosts = sorted(set(non_driver))
        return {
            "actual_executors": len(non_driver),
            "actual_executor_cores": None,
            "actual_executor_hosts": ",".join(hosts),
            "actual_executor_hosts_count": len(hosts),
            "executor_probe_source": source,
        }
    except Exception:
        return {
            "actual_executors": None,
            "actual_executor_cores": None,
            "actual_executor_hosts": "",
            "actual_executor_hosts_count": None,
            "executor_probe_source": "unavailable",
        }


def _kill_process_tree(proc):
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    else:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except OSError:
                pass


def _make_empty_record(args, wl, w, run_idx, is_warmup, status="failed", error=""):
    master_used = f"local[{w}]" if args.mode == "local" else args.master
    return {
        "timestamp": _utc_now(),
        "mode": args.mode,
        "master": master_used,
        "workload": wl,
        "workers": w,
        "requested_cores_max": "" if args.mode == "local" else w * args.executor_cores,
        "master_alive_workers": "",
        "master_alive_cores": "",
        "actual_executors": "",
        "actual_executor_cores": "",
        "actual_executor_hosts": "",
        "actual_executor_hosts_count": "",
        "executor_probe_source": "",
        "workers_matched": "",
        "executor_cores_cfg": "" if args.mode == "local" else args.executor_cores,
        "executor_memory_cfg": "" if args.mode == "local" else args.executor_memory,
        "block_manager_port_cfg": "" if args.mode == "local" else args.block_manager_port,
        "dynamic_allocation_cfg": "false",
        "default_parallelism_cfg": "",
        "shuffle_partitions_cfg": "",
        "timeout_sec": args.timeout_sec,
        "run_index": run_idx,
        "is_warmup": bool(is_warmup),
        "seed": args.seed,
        "spark_version": "",
        "python_version": platform.python_version(),
        "status": status,
        "error": error,
        "dataset_source": "",
        "rows_used": 0,
        "load_sec": 0.0,
        "job_elapsed_sec": 0.0,
        "wall_elapsed_sec": 0.0,
        "metrics_json": "{}",
    }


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

    requested_cores = args.single_workers * args.executor_cores
    builder = (
        SparkSession.builder
        .appName(f"B04_{args.mode}_{args.single_workload}_w{args.single_workers}")
        .config("spark.dynamicAllocation.enabled", "false")
    )
    if args.mode == "local":
        builder = builder.master(f"local[{args.single_workers}]")
        master_used = f"local[{args.single_workers}]"
    else:
        if not args.master:
            raise ValueError("--master is required when --mode cluster is selected.")
        builder = (
            builder.master(args.master)
            .config("spark.cores.max", str(requested_cores))
            .config("spark.executor.cores", str(args.executor_cores))
            .config("spark.executor.memory", str(args.executor_memory))
            .config("spark.blockManager.port", str(args.block_manager_port))
            .config("spark.default.parallelism", str(requested_cores * 2))
        )
        master_used = args.master

    builder = builder.config("spark.sql.shuffle.partitions", str(max(2, requested_cores * 2)))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    record = _make_empty_record(
        args, args.single_workload, args.single_workers, args.single_run_index, bool(args.single_warmup), status="ok"
    )
    record["master"] = master_used
    record["spark_version"] = spark.version
    record["dynamic_allocation_cfg"] = spark.conf.get("spark.dynamicAllocation.enabled", "")
    record["default_parallelism_cfg"] = spark.conf.get("spark.default.parallelism", "")
    record["shuffle_partitions_cfg"] = spark.conf.get("spark.sql.shuffle.partitions", "")
    if args.mode == "cluster":
        record["requested_cores_max"] = spark.conf.get("spark.cores.max", str(requested_cores))
        record["executor_cores_cfg"] = spark.conf.get("spark.executor.cores", str(args.executor_cores))
        record["executor_memory_cfg"] = spark.conf.get("spark.executor.memory", str(args.executor_memory))
        record["block_manager_port_cfg"] = spark.conf.get("spark.blockManager.port", str(args.block_manager_port))
        alive_workers, alive_cores = _probe_master_workers(args.master, args.master_ui_url)
        record["master_alive_workers"] = "" if alive_workers is None else alive_workers
        record["master_alive_cores"] = "" if alive_cores is None else alive_cores

    def _apply_probe(probe_info):
        record["actual_executors"] = "" if probe_info["actual_executors"] is None else probe_info["actual_executors"]
        record["actual_executor_cores"] = "" if probe_info["actual_executor_cores"] is None else probe_info["actual_executor_cores"]
        record["actual_executor_hosts"] = probe_info["actual_executor_hosts"]
        record["actual_executor_hosts_count"] = "" if probe_info["actual_executor_hosts_count"] is None else probe_info["actual_executor_hosts_count"]
        record["executor_probe_source"] = probe_info["executor_probe_source"]
        if args.mode == "cluster":
            if probe_info["actual_executor_cores"] is not None:
                record["workers_matched"] = bool(probe_info["actual_executor_cores"] == requested_cores)
            elif probe_info["actual_executors"] is not None and probe_info["executor_probe_source"] != "status_tracker_incl_driver":
                record["workers_matched"] = bool(probe_info["actual_executors"] == args.single_workers)
            else:
                record["workers_matched"] = ""
        else:
            record["workers_matched"] = bool(probe_info["actual_executor_cores"] == args.single_workers)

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

        _apply_probe(_probe_active_executors(spark, args.mode))

        t_job = time.perf_counter()
        result = run_ml_job(df, params)
        record["job_elapsed_sec"] = round(time.perf_counter() - t_job, 4)
        record["rows_used"] = int(result.get("rows_used", 0))
        record["metrics_json"] = json.dumps(result.get("metrics", {}), ensure_ascii=False)

        post_probe = _probe_active_executors(spark, args.mode)
        if post_probe["actual_executors"] is not None:
            _apply_probe(post_probe)

        if args.mode == "cluster" and record["workers_matched"] is False:
            mismatch_msg = (
                f"Executor mismatch: requested workers={args.single_workers} "
                f"(cores.max={requested_cores}), observed executors={record['actual_executors']} "
                f"(cores={record['actual_executor_cores']})."
            )
            if args.strict_workers:
                raise RuntimeError(mismatch_msg)
            print(f"  [WARN] {mismatch_msg}", file=sys.stderr)

        df.unpersist()
    except Exception as exc:
        record["status"] = "failed"
        record["error"] = str(exc)
    finally:
        spark.stop()

    with open(args.single_result_file, "w", encoding="utf-8") as rf:
        json.dump(record, rf, ensure_ascii=False)


def _format_observed_range(values):
    nums = [int(v) for v in values if v not in ("", None)]
    if not nums:
        return ""
    lo, hi = min(nums), max(nums)
    return str(lo) if lo == hi else f"{lo}-{hi}"


def _compute_summary(raw_records, workers_list):
    all_measured = {}
    ok_grouped = {}
    for rec in raw_records:
        if rec.get("is_warmup"):
            continue
        key = (rec["workload"], int(rec["workers"]))
        all_measured.setdefault(key, []).append(rec)
        if rec.get("status") == "ok":
            ok_grouped.setdefault(key, []).append(rec)

    baseline_map = {}
    for (wl, w), recs in ok_grouped.items():
        if w == 1:
            baseline_map[wl] = statistics.mean([float(r["job_elapsed_sec"]) for r in recs])

    summary_rows = []
    incomplete_rows = []
    workloads_seen = sorted({wl for wl, _ in all_measured.keys()})
    for wl in workloads_seen:
        t1_mean = baseline_map.get(wl)
        for w in workers_list:
            m_recs = all_measured.get((wl, w))
            if not m_recs:
                continue
            ok_recs = [r for r in m_recs if r.get("status") == "ok"]
            failed_cnt = sum(1 for r in m_recs if r.get("status") == "failed")
            timeout_cnt = sum(1 for r in m_recs if r.get("status") == "timeout")

            if not ok_recs:
                incomplete_rows.append({
                    "workload": wl,
                    "workers": w,
                    "runs_ok": 0,
                    "runs_failed": failed_cnt,
                    "runs_timeout": timeout_cnt,
                })
                continue

            times = [float(r["job_elapsed_sec"]) for r in ok_recs]
            mean_sec = statistics.mean(times)
            median_sec = statistics.median(times)
            std_sec = statistics.stdev(times) if len(times) >= 2 else 0.0
            rows_mean = statistics.mean([int(r["rows_used"]) for r in ok_recs])
            speedup = (t1_mean / mean_sec) if (t1_mean and mean_sec > 0) else None
            efficiency_pct = ((speedup / w) * 100.0) if speedup is not None else None
            throughput = (rows_mean / mean_sec) if mean_sec > 0 else None

            summary_rows.append({
                "mode": ok_recs[0]["mode"],
                "workload": wl,
                "dataset_source": ok_recs[0]["dataset_source"],
                "workers": w,
                "runs_ok": len(ok_recs),
                "runs_failed": failed_cnt,
                "runs_timeout": timeout_cnt,
                "actual_executors_observed": _format_observed_range([r.get("actual_executors") for r in ok_recs]),
                "master_alive_workers_observed": _format_observed_range([r.get("master_alive_workers") for r in ok_recs]),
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
    return summary_rows, incomplete_rows


def _write_markdown_report(path, mode, meta, summary_rows, incomplete_rows, raw_records):
    measured_ok = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "ok")
    measured_fail = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "failed")
    measured_to = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "timeout")
    warmup_cnt = sum(1 for r in raw_records if r["is_warmup"])

    lines = [
        f"# B-04 Benchmark Results ({mode.upper()})",
        "",
        f"- **Generated:** `{meta['generated_at']}`",
        f"- **Mode:** `{mode}`",
        f"- **Master:** `{meta['master']}`",
        f"- **Seed:** `{meta['seed']}`",
        f"- **Warmup runs per setting (excluded from stats):** `{meta['warmup']}`",
        f"- **Measured repeats per setting:** `{meta['repeats']}`",
        f"- **Per-run timeout (s):** `{meta['timeout_sec']}`",
        f"- **Run totals:** `ok={measured_ok} | failed={measured_fail} | timeout={measured_to} | warmup={warmup_cnt}`",
        f"- **Host:** `{meta['platform']} | CPUs: {meta['cpu_count']}`",
    ]
    if mode == "cluster":
        lines.extend([
            f"- **Cluster Spark Config:** `executor.cores={meta['executor_cores']}, "
            f"executor.memory={meta['executor_memory']}, blockManager.port={meta['block_manager_port']}, "
            f"dynamicAllocation.enabled=false`",
            "- **Cluster Topology:** `Hybrid - 2 Spark Workers on 1 VM + 6 standalone ACI Workers (8 total)`",
        ])

    lines.extend([
        "",
        "| Workload | Dataset | Workers | Obs. Exec. | Runs (ok/fail/to) | Mean (s) | Median (s) | Std (s) | Speedup (T1/Tn) | Efficiency (%) | Throughput (rows/s) |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for r in summary_rows:
        obs_exec = r["actual_executors_observed"] or "-"
        runs_str = f"{r['runs_ok']}/{r['runs_failed']}/{r['runs_timeout']}"
        lines.append(
            f"| {r['workload']} | {r['dataset_source']} | {r['workers']} | {obs_exec} | {runs_str} "
            f"| {r['mean_sec']} | {r['median_sec']} | {r['std_sec']} | {r['speedup']} "
            f"| {r['efficiency_pct']} | {r['throughput_rows_per_sec']} |"
        )
    if not summary_rows:
        lines.append("| (no successful measured runs yet) | - | - | - | - | - | - | - | - | - | - |")

    if incomplete_rows:
        lines.extend([
            "",
            "## Settings With No Successful Measured Runs",
            "",
            "| Workload | Workers | Failed | Timeout |",
            "|---|---:|---:|---:|",
        ])
        for inc in incomplete_rows:
            lines.append(f"| {inc['workload']} | {inc['workers']} | {inc['runs_failed']} | {inc['runs_timeout']} |")

    bad_runs = [r for r in raw_records if r.get("status") != "ok"]
    if bad_runs:
        lines.extend([
            "",
            "## Failed / Timed-Out Runs (Excluded From Summary)",
            "",
            "| Workload | Workers | Type | Run | Status | Error |",
            "|---|---:|---|---:|---|---|",
        ])
        for br in bad_runs:
            rtype = "warmup" if br.get("is_warmup") else "measured"
            err = str(br.get("error", "")).replace("\n", " ").replace("|", "/")[:160]
            lines.append(f"| {br['workload']} | {br['workers']} | {rtype} | {br['run_index']} | {br['status']} | {err} |")

    lines.extend([
        "",
        "## Metric Definitions & Notes",
        "",
        "- **Execution Time (`job_elapsed_sec`):** measured after input caching (`load_sec`), covering synchronous `run_ml_job(df, params)` execution (`fit`, `transform`, `evaluate`, `collect`).",
        "- **Speedup:** `T1 / Tn` using mean `job_elapsed_sec` of successful measured runs at 1 worker (`T1`).",
        "- **Efficiency (%):** `(Speedup / n) * 100`.",
        "- **Throughput (rows/s):** `rows_used / Mean (s)`.",
        "- Warmup, failed, and timed-out runs are saved in raw artifacts (`raw.csv`, `results.json`) and excluded from summary statistics.",
    ])
    if mode == "cluster":
        lines.append(
            "- **Hybrid Azure Limitation:** 2 Spark Workers share a single VM while 6 ACI Workers run independently. "
            "Resource contention on the VM and network latency differences between VM and ACI containers can affect scaling and variance."
        )

    _write_text_atomic(path, "\n".join(lines) + "\n")


def _save_artifacts(output_dir, mode, meta, raw_records, workers_list):
    raw_csv_path = os.path.join(output_dir, f"b04_{mode}_raw.csv")
    _write_csv_atomic(raw_csv_path, RAW_FIELDS, raw_records)

    summary_rows, incomplete_rows = _compute_summary(raw_records, workers_list)
    summary_csv_path = os.path.join(output_dir, f"b04_{mode}_summary.csv")
    _write_csv_atomic(summary_csv_path, SUMMARY_FIELDS, summary_rows)

    meta_now = dict(meta)
    meta_now["generated_at"] = _utc_now()

    json_path = os.path.join(output_dir, f"b04_{mode}_results.json")
    json_content = json.dumps(
        {
            "metadata": meta_now,
            "summary": summary_rows,
            "incomplete_settings": incomplete_rows,
            "raw_runs": raw_records,
        },
        indent=2,
        ensure_ascii=False,
    )
    _write_text_atomic(json_path, json_content)

    md_path = os.path.join(output_dir, f"b04_{mode}_report.md")
    _write_markdown_report(md_path, mode, meta_now, summary_rows, incomplete_rows, raw_records)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["local", "cluster"], default="local")
    parser.add_argument("--master", default="")
    parser.add_argument("--master-ui-url", default="")
    parser.add_argument("--workers", default="1,2,4,8")
    parser.add_argument("--workloads", default="linear_regression,kmeans")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--executor-cores", type=int, default=1)
    parser.add_argument("--executor-memory", default="768m")
    parser.add_argument("--block-manager-port", type=int, default=7338)
    parser.add_argument("--timeout-sec", type=int, default=300)
    parser.add_argument("--strict-workers", action="store_true")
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

    if args.executor_cores < 1:
        raise ValueError("--executor-cores must be >= 1.")
    if not (1 <= args.block_manager_port <= 65535):
        raise ValueError("--block-manager-port must be between 1 and 65535.")
    if args.timeout_sec < 0:
        raise ValueError("--timeout-sec must be >= 0 (0 disables timeout).")
    if args.repeats < 1:
        raise ValueError("--repeats must be >= 1.")
    if args.warmup < 0:
        raise ValueError("--warmup must be >= 0.")

    if args.single_run:
        _run_single(args)
        return

    workers_list = _parse_int_list(args.workers)
    workloads = _parse_str_list(args.workloads)
    total_measured = len(workloads) * len(workers_list) * args.repeats
    total_warmup = len(workloads) * len(workers_list) * args.warmup

    if args.dry_run:
        print(f"MODE={args.mode} | MASTER={args.master or 'local[n]'} | SEED={args.seed} | TIMEOUT={args.timeout_sec}s")
        if args.mode == "cluster":
            print(
                f"AZURE_CFG: executor.cores={args.executor_cores} | executor.memory={args.executor_memory} "
                f"| blockManager.port={args.block_manager_port} | dynamicAllocation=false "
                f"| strict_workers={args.strict_workers}"
            )
        print(f"WORKLOADS={workloads} | WORKERS={workers_list}")
        print(f"WARMUP_RUNS={total_warmup} | MEASURED_RUNS={total_measured} | TOTAL={total_warmup + total_measured}")
        for wl in workloads:
            for w in workers_list:
                print(f"  - workload={wl} | workers={w} | warmup={args.warmup} | repeats={args.repeats}")
        return

    os.makedirs(args.output_dir, exist_ok=True)
    meta = {
        "generated_at": _utc_now(),
        "mode": args.mode,
        "master": args.master or "local[n]",
        "master_ui_url": args.master_ui_url,
        "seed": args.seed,
        "warmup": args.warmup,
        "repeats": args.repeats,
        "timeout_sec": args.timeout_sec,
        "executor_cores": args.executor_cores,
        "executor_memory": args.executor_memory,
        "block_manager_port": args.block_manager_port,
        "dynamic_allocation": False,
        "strict_workers": args.strict_workers,
        "workloads": workloads,
        "workers": workers_list,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
    }

    raw_records = []
    timeout_val = args.timeout_sec if args.timeout_sec > 0 else None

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
                        "--master-ui-url", args.master_ui_url,
                        "--seed", str(args.seed),
                        "--executor-cores", str(args.executor_cores),
                        "--executor-memory", str(args.executor_memory),
                        "--block-manager-port", str(args.block_manager_port),
                        "--timeout-sec", str(args.timeout_sec),
                        "--taxi-input", args.taxi_input,
                        "--retail-input", args.retail_input,
                        "--synthetic-rows", str(args.synthetic_rows),
                        "--single-workload", wl,
                        "--single-workers", str(w),
                        "--single-run-index", str(run_idx),
                        "--single-warmup", "1" if is_warmup else "0",
                        "--single-result-file", temp_result_path,
                    ]
                    if args.strict_workers:
                        cmd.append("--strict-workers")

                    label = "warmup" if is_warmup else f"run {run_idx}/{args.repeats}"
                    print(f"[{args.mode}] workload={wl} workers={w} ({label})...")
                    t_wall = time.perf_counter()
                    popen_kwargs = {"cwd": ROOT_DIR}
                    if os.name != "nt":
                        popen_kwargs["start_new_session"] = True
                    proc = subprocess.Popen(cmd, **popen_kwargs)

                    timed_out = False
                    try:
                        returncode = proc.wait(timeout=timeout_val)
                    except subprocess.TimeoutExpired:
                        timed_out = True
                        _kill_process_tree(proc)
                        try:
                            proc.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            pass
                        returncode = -1

                    wall_sec = round(time.perf_counter() - t_wall, 4)

                    if timed_out:
                        rec = _make_empty_record(
                            args, wl, w, run_idx, is_warmup,
                            status="timeout",
                            error=f"Timed out after {args.timeout_sec}s",
                        )
                    elif os.path.exists(temp_result_path) and os.path.getsize(temp_result_path) > 0:
                        with open(temp_result_path, "r", encoding="utf-8") as rf:
                            rec = json.load(rf)
                        if returncode != 0 and rec.get("status") == "ok":
                            rec["status"] = "failed"
                            rec["error"] = f"Subprocess exited with code {returncode}"
                    else:
                        rec = _make_empty_record(
                            args, wl, w, run_idx, is_warmup,
                            status="failed",
                            error=f"Subprocess exited with code {returncode}",
                        )

                    rec["wall_elapsed_sec"] = wall_sec
                    raw_records.append(rec)
                    _save_artifacts(args.output_dir, args.mode, meta, raw_records, workers_list)
                    print(
                        f"  -> status={rec['status']} exec={rec.get('actual_executors', '')} "
                        f"job={rec['job_elapsed_sec']}s wall={wall_sec}s"
                    )
                finally:
                    if os.path.exists(temp_result_path):
                        os.remove(temp_result_path)

    _save_artifacts(args.output_dir, args.mode, meta, raw_records, workers_list)
    ok_cnt = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "ok")
    fail_cnt = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "failed")
    to_cnt = sum(1 for r in raw_records if not r["is_warmup"] and r["status"] == "timeout")
    print(f"Saved B-04 artifacts to {args.output_dir}/ (measured ok={ok_cnt}, failed={fail_cnt}, timeout={to_cnt})")


if __name__ == "__main__":
    main()
