
import subprocess
import os
import json
import uuid
import logging
import sys
import pyspark

from threading import Thread
from services import job_store


JOB_SCRIPTS = {
    "stats": "jobs/stats_job.py",
    "ml": "jobs/ml_job.py",
    "clean": "jobs/clean_job.py",
}

class SparkManager:
    JOBS = {}
    logger = logging.getLogger("spark_manager")

    if not logger.handlers:
        ch = logging.StreamHandler(stream=sys.stderr)
        fmt = logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s"
        )
        ch.setFormatter(fmt)
        logger.addHandler(ch)

    logger.setLevel(logging.DEBUG)

    @staticmethod
    def _build_spark_runtime():
        """
        Resolve Spark and Python from the active virtual environment.
        """

        pyspark_root = os.path.dirname(
            os.path.abspath(pyspark.__file__)
        )

        jars_dir = os.path.join(pyspark_root, "jars")
        bin_dir = os.path.join(pyspark_root, "bin")

        if not os.path.isdir(jars_dir):
            raise RuntimeError(
                f"Spark jars directory not found: {jars_dir}"
            )

        if os.name == "nt":
            spark_submit = os.path.join(
                bin_dir, "spark-submit.cmd"
            )

            if not os.path.isfile(spark_submit):
                raise RuntimeError(
                    f"spark-submit.cmd not found: {spark_submit}"
                )

            command = [
                "cmd", "/d", "/c", spark_submit
            ]

        else:
            spark_submit = os.path.join(
                bin_dir, "spark-submit"
            )

            if not os.path.isfile(spark_submit):
                raise RuntimeError(
                    f"spark-submit not found: {spark_submit}"
                )

            command = [spark_submit]

        env = os.environ.copy()

        env["SPARK_HOME"] = pyspark_root
        env["PYSPARK_PYTHON"] = env.get("PYSPARK_PYTHON") or sys.executable
        env["PYSPARK_DRIVER_PYTHON"] = sys.executable

        java_home = env.get("JAVA_HOME")

        if java_home:
            java_bin = os.path.join(java_home, "bin")
            env["PATH"] = (
                java_bin + os.pathsep + env.get("PATH", "")
            )

        SparkManager.logger.info(
            "Spark home: %s", pyspark_root
        )
        SparkManager.logger.info(
            "Python executable: %s", sys.executable
        )

        return command, env

    @staticmethod
    def submit_job(job_type: str, filename: str, params: dict = None):

        params = dict(params or {})

        job_id = str(uuid.uuid4())

        script_rel = JOB_SCRIPTS.get(job_type)

        if not script_rel:
            raise ValueError(
                f"Unknown job type: {job_type}"
            )

        backend_dir = os.path.dirname(
            os.path.dirname(os.path.abspath(__file__))
        )

        storage_dir = os.path.abspath(
            os.environ.get(
                "CLOUD_STORAGE_PATH",
                os.path.join(backend_dir, "..", "storage")
            )
        )

        os.makedirs(storage_dir, exist_ok=True)

        script_path = os.path.join(
            backend_dir, script_rel
        )

        input_path = os.path.join(
            storage_dir, filename
        )

        output_path = os.path.join(
            storage_dir, f"{job_id}_results.json"
        )

        log_path = os.path.join(
            storage_dir, f"{job_id}.log"
        )

        # Validate worker count.

        workers = params.get("num_workers")

        if workers not in (None, ""):

            if isinstance(workers, bool):
                raise ValueError("Invalid num_workers")

            if str(workers) not in {"1", "2", "4", "8"}:
                raise ValueError(
                    "num_workers must be 1, 2, 4 or 8"
                )

            workers = int(workers)
            params["num_workers"] = workers

        else:
            workers = None

        # Resolve Spark runtime.

        spark_cmd, spark_env = (
            SparkManager._build_spark_runtime()
        )

        args = list(spark_cmd)

        master_url = os.environ.get("SPARK_MASTER_URL", "").strip()

        if master_url:
            requested_workers = workers or 1
            available_workers = int(os.environ.get("SPARK_AVAILABLE_WORKERS", "2"))
            worker_cores = int(os.environ.get("SPARK_WORKER_CORES", "2"))

            if available_workers < 1 or worker_cores < 1:
                raise RuntimeError("Invalid Spark cluster configuration")

            if requested_workers > available_workers:
                raise ValueError(
                    f"Requested {requested_workers} workers, "
                    f"but configured capacity is {available_workers}"
                )

            params["num_workers"] = requested_workers

            args += [
                "--master", master_url,
                "--deploy-mode", "client",
                "--driver-memory",
                os.environ.get("SPARK_DRIVER_MEMORY", "1g"),
                "--executor-memory",
                os.environ.get("SPARK_EXECUTOR_MEMORY", "768m"),
                "--executor-cores", str(worker_cores),
                "--conf",
                f"spark.cores.max={requested_workers * worker_cores}",
                "--conf",
                "spark.dynamicAllocation.enabled=false",
            ]

            driver_host = os.environ.get("SPARK_DRIVER_HOST")

            if driver_host:
                args += [
                    "--conf",
                    f"spark.driver.host={driver_host}",
                    "--conf",
                    f"spark.driver.bindAddress={driver_host}",
                ]

        elif workers is not None:
            args += [
                "--master",
                f"local[{workers}]"
            ]

        args += [
            script_path,
            "--input", input_path,
            "--output", output_path,
        ]

        params_path = None

        if job_type in {"ml", "clean"}:

            params_path = os.path.join(
                storage_dir,
                f"{job_id}_params.json"
            )

            with open(
                params_path, "w", encoding="utf-8"
            ) as pf:
                json.dump(params, pf)

            args += [
                "--params-file",
                params_path
            ]

        # Persist submitted job before starting Spark.

        job_store.init_db()

        job_store.create_job(
            job_id,
            job_type,
            filename,
            params,
            output_path,
            log_path
        )

        process = None

        try:

            with open(
                log_path, "w", encoding="utf-8"
            ) as log_f:

                process = subprocess.Popen(
                    args,
                    stdout=log_f,
                    stderr=log_f,
                    env=spark_env
                )

            if not job_store.update_job(
                job_id, status="RUNNING"
            ):
                raise RuntimeError(
                    "Could not update job status"
                )

            SparkManager.JOBS[job_id] = {
                "status": "RUNNING",
                "process": process,
                "output_path": output_path,
                "log_path": log_path,
                "type": job_type,
            }

            monitor = Thread(
                target=SparkManager._monitor_job,
                args=(
                    job_id,
                    process,
                    output_path
                ),
                daemon=True
            )

            monitor.start()

            SparkManager.logger.info(
                "Started job %s", job_id
            )

            return job_id

        except Exception as e:

            if process is not None:
                try:
                    if process.poll() is None:
                        process.terminate()
                        process.wait(timeout=10)

                except Exception:
                    SparkManager.logger.exception(
                        "Could not stop process"
                    )

            job_store.update_job(
                job_id,
                status="FAILED",
                error=str(e)
            )

            if job_id in SparkManager.JOBS:
                SparkManager.JOBS[job_id]["status"] = "FAILED"

            SparkManager.logger.exception(
                "Failed to submit job %s", job_id
            )

            raise

    @staticmethod
    def _monitor_job(job_id, process, output_path):

        exit_code = None
        status = "FAILED"
        error = None

        try:

            exit_code = process.wait()

            if exit_code != 0:
                raise RuntimeError(
                    f"Spark exited with code {exit_code}"
                )

            if not os.path.isfile(output_path):
                raise RuntimeError(
                    "Spark result file is missing"
                )

            with open(
                output_path, "r", encoding="utf-8"
            ) as f:
                result = json.load(f)

            if not isinstance(result, dict):
                raise ValueError(
                    "Invalid result format"
                )

            if result.get("error"):
                raise RuntimeError(
                    str(result["error"])
                )

            status = "COMPLETED"

        except Exception as e:

            error = str(e)

            SparkManager.logger.error(
                "Job %s failed: %s",
                job_id,
                error
            )

        try:

            job_store.update_job(
                job_id,
                status=status,
                error=error,
                exit_code=exit_code
            )

            saved_job = job_store.get_job(job_id)

            if job_id in SparkManager.JOBS and saved_job:
                SparkManager.JOBS[job_id]["status"] = (
                    saved_job["status"]
                )

            SparkManager.logger.info(
                "Job %s finished with status %s",
                job_id,
                saved_job["status"] if saved_job else status
            )

        except Exception:

            SparkManager.logger.exception(
                "Could not persist job %s",
                job_id
            )

    @staticmethod
    def get_job_status(job_id: str):

        job = job_store.get_job(job_id)

        return job["status"] if job else None

    @staticmethod
    def get_job_result(job_id: str):

        job = job_store.get_job(job_id)

        if not job or job["status"] != "COMPLETED":
            return None

        output_path = job.get("output_path")

        if not output_path or not os.path.isfile(output_path):
            return None

        try:

            with open(
                output_path, "r", encoding="utf-8"
            ) as f:
                result = json.load(f)

            if not isinstance(result, dict):
                return None

            if result.get("error"):
                return None

            return result

        except (OSError, ValueError):

            SparkManager.logger.exception(
                "Could not read results for job %s",
                job_id
            )

            return None
