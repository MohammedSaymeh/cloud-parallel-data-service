import sys
import os
import json
import csv
import shutil
import uuid


def _configure_windows_hadoop():
    if os.name != 'nt':
        return None
    hadoop_home = os.environ.get('HADOOP_HOME', '').strip()
    if not hadoop_home:
        default_dir = os.path.join(os.environ.get('SystemDrive', 'C:') + os.sep, 'hadoop')
        if os.path.exists(os.path.join(default_dir, 'bin', 'winutils.exe')):
            hadoop_home = default_dir
            os.environ['HADOOP_HOME'] = hadoop_home
    if hadoop_home:
        hadoop_bin = os.path.join(hadoop_home, 'bin')
        if os.path.isdir(hadoop_bin) and hadoop_bin not in os.environ.get('PATH', ''):
            os.environ['PATH'] = hadoop_bin + os.pathsep + os.environ.get('PATH', '')
    return hadoop_home or None


_HADOOP_HOME = _configure_windows_hadoop()

if os.name == 'nt':
    import socketserver
    if not hasattr(socketserver, 'UnixStreamServer'):
        class UnixStreamServer:
            pass
        socketserver.UnixStreamServer = UnixStreamServer

from pyspark.sql import SparkSession


def get_spark_session(app_name):
    builder = SparkSession.builder.appName(app_name)
    if os.name == 'nt' and _HADOOP_HOME:
        normalized_home = _HADOOP_HOME.replace('\\', '/')
        normalized_bin = os.path.join(_HADOOP_HOME, 'bin').replace('\\', '/')
        java_opts = f"-Dhadoop.home.dir={normalized_home} -Djava.library.path={normalized_bin}"
        builder = builder.config("spark.driver.extraJavaOptions", java_opts)
        builder = builder.config("spark.executor.extraJavaOptions", java_opts)
    return builder.getOrCreate()


def read_data(spark, file_path):
    lower_path = file_path.lower()

    if lower_path.endswith('.csv'):
        return spark.read.csv(file_path, header=True, inferSchema=True)

    elif lower_path.endswith('.json'):
        df = spark.read.json(file_path)
        if '_corrupt_record' in df.columns:
            df = spark.read.option("multiLine", True).json(file_path)
        return df

    elif lower_path.endswith('.parquet'):
        return spark.read.parquet(file_path)

    else:
        raise ValueError(f"Unsupported file format: {file_path}")


def _write_windows_fallback(df, output_path):
    lower_path = output_path.lower()
    if lower_path.endswith('.csv'):
        rows = df.collect()
        cols = df.columns
        with open(output_path, 'w', newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(cols)
            for row in rows:
                writer.writerow(["" if row[c] is None else row[c] for c in cols])
    elif lower_path.endswith('.json'):
        rows = df.collect()
        with open(output_path, 'w', encoding='utf-8') as f:
            for row in rows:
                record = {}
                for k, v in row.asDict().items():
                    record[k] = v.isoformat() if hasattr(v, 'isoformat') else v
                f.write(json.dumps(record, ensure_ascii=False) + '\n')
    else:
        raise RuntimeError(
            "Writing Parquet on Windows requires HADOOP_HOME with winutils.exe and hadoop.dll in bin/ (see docs/datasets.md)."
        )


def write_data(df, output_path):
    parent_dir = os.path.dirname(os.path.abspath(output_path))
    os.makedirs(parent_dir, exist_ok=True)
    temp_dir = os.path.join(parent_dir, f"_tmp_{uuid.uuid4().hex}")
    lower_path = output_path.lower()

    if lower_path.endswith('.csv'):
        ext = ".csv"
    elif lower_path.endswith('.json'):
        ext = ".json"
    elif lower_path.endswith('.parquet'):
        ext = ".parquet"
    else:
        raise ValueError(f"Unsupported output format: {output_path}")

    try:
        single_df = df.coalesce(1)
        if ext == ".csv":
            single_df.write.mode("overwrite").option("header", True).csv(temp_dir)
        elif ext == ".json":
            single_df.write.mode("overwrite").json(temp_dir)
        elif ext == ".parquet":
            single_df.write.mode("overwrite").parquet(temp_dir)

        part_file = None
        for fname in os.listdir(temp_dir):
            if fname.startswith("part-") and fname.endswith(ext):
                part_file = os.path.join(temp_dir, fname)
                break

        if not part_file:
            raise RuntimeError("Failed to generate output part file")

        if os.path.exists(output_path):
            if os.path.isdir(output_path):
                shutil.rmtree(output_path)
            else:
                os.remove(output_path)

        shutil.move(part_file, output_path)
    except Exception as spark_err:
        err_text = str(spark_err).lower()
        windows_hadoop_markers = ("winutils", "nativeio", "hadoop_home", "hadoop.home.dir", "unsatisfiedlinkerror")
        if os.name == 'nt' and (not _HADOOP_HOME or any(m in err_text for m in windows_hadoop_markers)):
            _write_windows_fallback(df, output_path)
        else:
            raise
    finally:
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir, ignore_errors=True)


def save_results(data, output_path):
    parent_dir = os.path.dirname(output_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)