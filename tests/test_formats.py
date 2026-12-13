import os
import sys

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from backend.jobs.utils import get_spark_session, read_data

spark = get_spark_session("TestFormatsAssertions")

expected_columns = {"id", "name", "age", "salary"}
expected_rows = [
    (1, "Ali", 25, 1500),
    (2, "Sara", 30, 2200),
    (3, "Omar", 28, 1800),
]

csv_df = read_data(spark, "tests/sample.csv")
assert csv_df.count() == 3, f"Expected 3 CSV rows, got {csv_df.count()}"
assert set(csv_df.columns) == expected_columns, f"Unexpected CSV columns: {csv_df.columns}"
csv_dtypes = dict(csv_df.dtypes)
assert csv_dtypes["id"] in ("int", "bigint", "long")
assert csv_dtypes["name"] == "string"
assert csv_dtypes["age"] in ("int", "bigint", "long")
assert csv_dtypes["salary"] in ("int", "bigint", "long")
csv_actual = sorted([(r["id"], r["name"], r["age"], r["salary"]) for r in csv_df.collect()])
assert csv_actual == expected_rows, f"CSV values mismatch: {csv_actual}"

json_df = read_data(spark, "tests/sample.json")
assert "_corrupt_record" not in json_df.columns, "Multi-line JSON produced _corrupt_record"
assert json_df.count() == 3, f"Expected 3 JSON rows, got {json_df.count()}"
assert set(json_df.columns) == expected_columns, f"Unexpected JSON columns: {json_df.columns}"
json_dtypes = dict(json_df.dtypes)
assert json_dtypes["id"] in ("int", "bigint", "long")
assert json_dtypes["name"] == "string"
json_actual = sorted([(r["id"], r["name"], r["age"], r["salary"]) for r in json_df.collect()])
assert json_actual == expected_rows, f"JSON values mismatch: {json_actual}"

parquet_path = "tests/sample.parquet"
csv_df.write.mode("overwrite").parquet(parquet_path)
parquet_df = read_data(spark, parquet_path)
assert parquet_df.count() == 3, f"Expected 3 Parquet rows, got {parquet_df.count()}"
assert parquet_df.schema == csv_df.schema, "Parquet schema does not match source schema"
parquet_actual = sorted([(r["id"], r["name"], r["age"], r["salary"]) for r in parquet_df.collect()])
assert parquet_actual == expected_rows, f"Parquet values mismatch: {parquet_actual}"

print("ALL FORMAT ASSERTIONS PASSED (CSV, JSON, PARQUET)")
spark.stop()