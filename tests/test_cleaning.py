import os
import sys
import json

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from backend.jobs.utils import get_spark_session, read_data, write_data, save_results
from backend.jobs.stats_job import compute_dataset_stats
from backend.jobs.clean_job import clean_dataset

spark = get_spark_session("TestCleaning")

dirty_csv = "tests/dirty_sample.csv"
with open(dirty_csv, "w", encoding="utf-8") as f:
    f.write("id,name,age,salary\n")
    f.write("1,Ali,25,1500\n")
    f.write("1,Ali,25,1500\n")
    f.write("2,Sara,,2200\n")
    f.write("3,Omar,28,\n")
    f.write("4,Mona,35,3000\n")

df = read_data(spark, dirty_csv)

print("--- Stats Before Cleaning ---")
stats_before = compute_dataset_stats(df)
print(json.dumps(stats_before, indent=2))

cleaned_df, summary = clean_dataset(df, {
    "drop_duplicates": True,
    "missing_strategy": "fill_mean"
})

cleaned_output = "tests/cleaned_sample.csv"
write_data(cleaned_df, cleaned_output)
summary["output_file"] = os.path.basename(cleaned_output)
save_results(summary, "tests/cleaning_summary.json")

print("--- Cleaning Summary ---")
print(f"Rows Before: {summary['rows_before']}")
print(f"Rows After: {summary['rows_after']}")
print(f"Duplicates Removed: {summary['duplicates_removed']}")
print(f"Missing Handled: {summary['missing_handled']}")
print(f"Output File Exists: {os.path.isfile(cleaned_output)}")
cleaned_df.show()

spark.stop()