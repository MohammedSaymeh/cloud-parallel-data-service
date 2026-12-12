import sys
import os
import json
import shutil
import uuid

if os.name == 'nt':
    if os.path.exists('C:\\hadoop\\bin\\winutils.exe'):
        os.environ['HADOOP_HOME'] = 'C:\\hadoop'
        if 'C:\\hadoop\\bin' not in os.environ.get('PATH', ''):
            os.environ['PATH'] = 'C:\\hadoop\\bin;' + os.environ.get('PATH', '')
    import socketserver
    if not hasattr(socketserver, 'UnixStreamServer'):
        class UnixStreamServer:
            pass
        socketserver.UnixStreamServer = UnixStreamServer

from pyspark.sql import SparkSession


def get_spark_session(app_name):
    builder = SparkSession.builder.appName(app_name)
    if os.name == 'nt' and os.path.exists('C:\\hadoop\\bin\\winutils.exe'):
        java_opts = "-Dhadoop.home.dir=C:/hadoop -Djava.library.path=C:/hadoop/bin"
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


def write_data(df, output_path):
    parent_dir = os.path.dirname(os.path.abspath(output_path))
    os.makedirs(parent_dir, exist_ok=True)
    temp_dir = os.path.join(parent_dir, f"_tmp_{uuid.uuid4().hex}")
    lower_path = output_path.lower()

    try:
        single_df = df.coalesce(1)
        if lower_path.endswith('.csv'):
            single_df.write.mode("overwrite").option("header", True).csv(temp_dir)
            ext = ".csv"
        elif lower_path.endswith('.json'):
            single_df.write.mode("overwrite").json(temp_dir)
            ext = ".json"
        elif lower_path.endswith('.parquet'):
            single_df.write.mode("overwrite").parquet(temp_dir)
            ext = ".parquet"
        else:
            raise ValueError(f"Unsupported output format: {output_path}")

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
    finally:
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir, ignore_errors=True)


def save_results(data, output_path):
    parent_dir = os.path.dirname(output_path)
    if parent_dir:
        os.makedirs(parent_dir, exist_ok=True)
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=2, ensure_ascii=False)