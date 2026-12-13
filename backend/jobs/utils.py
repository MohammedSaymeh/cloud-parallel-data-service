import sys
import os
import json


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


def save_results(data, output_path):
    parent_dir = os.path.dirname(output_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)