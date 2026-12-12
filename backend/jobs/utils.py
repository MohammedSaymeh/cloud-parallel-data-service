import sys
import os
import json

if os.name == 'nt':
    if not os.environ.get('HADOOP_HOME') and os.path.exists('C:\\hadoop\\bin\\winutils.exe'):
        os.environ['HADOOP_HOME'] = 'C:\\hadoop'
        os.environ['PATH'] = os.environ.get('PATH', '') + ';C:\\hadoop\\bin'
    import socketserver
    if not hasattr(socketserver, 'UnixStreamServer'):
        class UnixStreamServer:
            pass
        socketserver.UnixStreamServer = UnixStreamServer

from pyspark.sql import SparkSession


def get_spark_session(app_name):
    builder = SparkSession.builder.appName(app_name)
    if os.name == 'nt' and os.path.exists('C:\\hadoop\\bin\\winutils.exe'):
        builder = builder.config("spark.driver.extraJavaOptions", "-Dhadoop.home.dir=C:/hadoop")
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