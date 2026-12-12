import argparse
import sys
import os
import json

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from utils import get_spark_session, read_data, write_data, save_results
from stats_job import compute_dataset_stats
from pyspark.sql import functions as F


def clean_dataset(df, params):
    stats_before = compute_dataset_stats(df)
    rows_before = stats_before["rows"]

    drop_duplicates = params.get("drop_duplicates", True)
    missing_strategy = str(params.get("missing_strategy", "drop")).strip().lower()
    target_columns = params.get("columns", None)

    if isinstance(target_columns, str):
        target_columns = [c.strip() for c in target_columns.split(",") if c.strip()]

    valid_cols = [c for c in target_columns if c in df.columns] if target_columns else df.columns

    cleaned_df = df
    duplicates_removed = 0

    if drop_duplicates:
        before_dup = cleaned_df.count()
        cleaned_df = cleaned_df.dropDuplicates(subset=valid_cols if target_columns else None)
        after_dup = cleaned_df.count()
        duplicates_removed = before_dup - after_dup

    numeric_prefixes = ("int", "bigint", "double", "float", "decimal", "long", "smallint")
    numeric_cols = [c for c, t in cleaned_df.dtypes if c in valid_cols and t.lower().startswith(numeric_prefixes)]
    string_cols = [c for c, t in cleaned_df.dtypes if c in valid_cols and not t.lower().startswith(numeric_prefixes)]

    missing_before_step = 0
    for c in valid_cols:
        if c in numeric_cols:
            missing_before_step += cleaned_df.filter(F.col(c).isNull() | F.isnan(c)).count()
        else:
            missing_before_step += cleaned_df.filter(F.col(c).isNull()).count()

    if missing_strategy == "drop":
        cleaned_df = cleaned_df.dropna(subset=valid_cols)
    elif missing_strategy == "fill_mean":
        fill_map = {}
        for c in numeric_cols:
            mean_row = cleaned_df.select(F.mean(F.col(c))).collect()[0][0]
            if mean_row is not None:
                fill_map[c] = float(mean_row)
        for c in string_cols:
            fill_map[c] = "unknown"
        if fill_map:
            cleaned_df = cleaned_df.fillna(fill_map)
    elif missing_strategy == "fill_zero":
        fill_map = {c: 0 for c in numeric_cols}
        for c in string_cols:
            fill_map[c] = ""
        if fill_map:
            cleaned_df = cleaned_df.fillna(fill_map)

    stats_after = compute_dataset_stats(cleaned_df)
    rows_after = stats_after["rows"]

    missing_after_step = 0
    for c in valid_cols:
        if c in numeric_cols:
            missing_after_step += cleaned_df.filter(F.col(c).isNull() | F.isnan(c)).count()
        else:
            missing_after_step += cleaned_df.filter(F.col(c).isNull()).count()

    missing_handled = max(0, missing_before_step - missing_after_step)

    summary = {
        "rows_before": rows_before,
        "rows_after": rows_after,
        "duplicates_removed": duplicates_removed,
        "missing_handled": missing_handled,
        "stats_before": stats_before,
        "stats_after": stats_after
    }
    return cleaned_df, summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--params", default="{}")
    parser.add_argument("--params-file", default=None)
    args = parser.parse_args()

    params = {}
    try:
        if args.params_file and os.path.exists(args.params_file):
            with open(args.params_file, "r", encoding="utf-8") as pf:
                params = json.load(pf)
        elif args.params:
            params = json.loads(args.params)
    except Exception:
        params = {}

    spark = get_spark_session("DataCleaning")

    try:
        df = read_data(spark, args.input)
        cleaned_df, summary = clean_dataset(df, params)

        input_dir = os.path.dirname(os.path.abspath(args.input))
        input_basename = os.path.basename(args.input)
        output_filename = params.get("output_filename") or f"cleaned_{input_basename}"
        cleaned_file_path = os.path.join(input_dir, output_filename)

        write_data(cleaned_df, cleaned_file_path)
        summary["output_file"] = output_filename

        save_results(summary, args.output)
    except Exception as e:
        save_results({"error": str(e)}, args.output)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()