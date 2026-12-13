import os
import sys

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from backend.jobs.utils import get_spark_session, read_data, write_data, save_results, _write_windows_fallback
from backend.jobs.stats_job import compute_dataset_stats
from backend.jobs.clean_job import clean_dataset, validate_output_path

spark = get_spark_session("TestCleaningAssertions")

dirty_csv = "tests/dirty_sample.csv"
with open(dirty_csv, "w", encoding="utf-8") as f:
    f.write("id,name,age,salary\n")
    f.write("1,Ali,25,1500\n")
    f.write("1,Ali,25,1500\n")
    f.write("2,Sara,,2200\n")
    f.write("3,Omar,28,\n")
    f.write("4,Mona,35,3000\n")

df = read_data(spark, dirty_csv)

stats_before = compute_dataset_stats(df)
assert stats_before["rows"] == 5
assert stats_before["columns"] == 4
assert stats_before["num_columns"] == 4
assert isinstance(stats_before["column_details"], list) and len(stats_before["column_details"]) == 4
assert len(stats_before["sample"]) == 5
assert stats_before["null_counts"] == {"id": 0, "name": 0, "age": 1, "salary": 1}
assert stats_before["distinct_counts"] == {"id": 4, "name": 4, "age": 4, "salary": 4}
assert "min" not in stats_before["statistics"]
assert stats_before["statistics"]["age"]["min"] == 25.0
assert stats_before["statistics"]["age"]["max"] == 35.0
assert stats_before["statistics"]["age"]["mean"] == 28.25

cleaned_df, summary = clean_dataset(df, {
    "drop_duplicates": True,
    "missing_strategy": "fill_mean"
})
assert summary["rows_before"] == 5
assert summary["rows_after"] == 4
assert summary["duplicates_removed"] == 1
assert summary["missing_handled"] == 2

rows_by_name = {r["name"]: r for r in cleaned_df.collect()}
assert abs(rows_by_name["Sara"]["age"] - (88.0 / 3.0)) < 1e-4, f"Lost decimal precision on age: {rows_by_name['Sara']['age']}"
assert abs(rows_by_name["Omar"]["salary"] - (6700.0 / 3.0)) < 1e-4, f"Lost decimal precision on salary: {rows_by_name['Omar']['salary']}"
assert rows_by_name["Ali"]["id"] == 1

drop_df, drop_summary = clean_dataset(df, {"drop_duplicates": True, "missing_strategy": "drop"})
assert drop_summary["rows_after"] == 2

zero_df, zero_summary = clean_dataset(df, {"drop_duplicates": True, "missing_strategy": "fill_zero"})
zero_rows = {r["name"]: r for r in zero_df.collect()}
assert zero_rows["Sara"]["age"] == 0
assert zero_rows["Omar"]["salary"] == 0

none_df, none_summary = clean_dataset(df, {"drop_duplicates": True, "missing_strategy": "none"})
assert none_summary["rows_after"] == 4
assert none_summary["missing_handled"] == 0

for bad_strategy in ["median", "invalid", ""]:
    try:
        clean_dataset(df, {"missing_strategy": bad_strategy})
        assert False, f"Expected ValueError for strategy '{bad_strategy}'"
    except ValueError:
        pass

try:
    clean_dataset(df, {"drop_duplicates": "yes"})
    assert False, "Expected ValueError for non-boolean drop_duplicates"
except ValueError:
    pass

try:
    clean_dataset(df, {"columns": ["age", "non_existent_column"]})
    assert False, "Expected ValueError for non-existent column"
except ValueError:
    pass

try:
    clean_dataset(df, {"columns": []})
    assert False, "Expected ValueError for empty columns list"
except ValueError:
    pass

cleaned_output = "tests/cleaned_sample.csv"
if os.path.exists(cleaned_output):
    os.remove(cleaned_output)

for bad_name in ["../escape.csv", "..\\escape.csv", "sub/out.csv", "/abs/out.csv", "C:out.csv", "out.exe"]:
    try:
        validate_output_path(dirty_csv, bad_name, overwrite=False)
        assert False, f"Expected ValueError for unsafe output name '{bad_name}'"
    except ValueError:
        pass

try:
    validate_output_path(dirty_csv, "dirty_sample.csv", overwrite=True)
    assert False, "Expected ValueError when attempting to overwrite input file"
except ValueError:
    pass

validated_path = validate_output_path(dirty_csv, "cleaned_sample.csv", overwrite=False)
write_data(cleaned_df, validated_path)
assert os.path.isfile(cleaned_output)

try:
    validate_output_path(dirty_csv, "cleaned_sample.csv", overwrite=False)
    assert False, "Expected ValueError when output file exists and overwrite=False"
except ValueError:
    pass

validated_overwrite = validate_output_path(dirty_csv, "cleaned_sample.csv", overwrite=True)
assert os.path.realpath(validated_overwrite) == os.path.realpath(cleaned_output)

fallback_csv = "tests/fallback_sample.csv"
if os.path.exists(fallback_csv):
    os.remove(fallback_csv)
_write_windows_fallback(cleaned_df, fallback_csv)
assert os.path.isfile(fallback_csv)
assert read_data(spark, fallback_csv).count() == 4
os.remove(fallback_csv)

fallback_json = "tests/fallback_sample.json"
if os.path.exists(fallback_json):
    os.remove(fallback_json)
_write_windows_fallback(cleaned_df, fallback_json)
assert os.path.isfile(fallback_json)
assert read_data(spark, fallback_json).count() == 4
os.remove(fallback_json)

summary["output_file"] = os.path.basename(cleaned_output)
save_results(summary, "tests/cleaning_summary.json")

print("ALL CLEANING AND STATS ASSERTIONS PASSED")
spark.stop()