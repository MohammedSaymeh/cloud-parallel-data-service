import argparse
import sys
import os
import json

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from utils import get_spark_session, read_data, write_data, save_results
from stats_job import compute_dataset_stats
from pyspark.sql import functions as F

VALID_MISSING_STRATEGIES = {"drop", "fill_mean", "fill_zero", "none"}
ALLOWED_EXTENSIONS = (".csv", ".json", ".parquet")


def validate_output_path(input_path, output_filename, overwrite=False):
    if not isinstance(output_filename, str) or not output_filename.strip():
        raise ValueError("Invalid output_filename: must be a non-empty filename.")

    clean_name = output_filename.strip()
    if (
        "\x00" in clean_name
        or "/" in clean_name
        or "\\" in clean_name
        or ":" in clean_name
        or clean_name in (".", "..")
        or os.path.basename(clean_name) != clean_name
    ):
        raise ValueError(
            f"Invalid output_filename '{output_filename}': path traversal or directory separators are not allowed."
        )

    if not clean_name.lower().endswith(ALLOWED_EXTENSIONS):
        raise ValueError(
            f"Invalid output_filename '{output_filename}': must end with one of {ALLOWED_EXTENSIONS}."
        )

    input_real = os.path.realpath(input_path)
    storage_dir = os.path.dirname(input_real)
    candidate_path = os.path.join(storage_dir, clean_name)
    candidate_real = os.path.realpath(candidate_path)

    if os.path.dirname(candidate_real) != storage_dir:
        raise ValueError(
            f"Invalid output_filename '{output_filename}': output must stay inside the storage directory."
        )

    if candidate_real == input_real:
        raise ValueError(
            f"Invalid output_filename '{output_filename}': cannot overwrite the input dataset file."
        )

    if os.path.exists(candidate_real) and not overwrite:
        raise ValueError(
            f"Output file '{clean_name}' already exists. Pass overwrite=true to replace it."
        )

    return candidate_real


def validate_clean_params(df, params):
    if not isinstance(params, dict):
        raise ValueError("Parameters must be a JSON object.")

    drop_duplicates = params.get("drop_duplicates", True)
    if not isinstance(drop_duplicates, bool):
        raise ValueError("Invalid 'drop_duplicates': must be a boolean (true or false).")

    raw_strategy = params.get("missing_strategy", "drop")
    if not isinstance(raw_strategy, str) or not raw_strategy.strip():
        raise ValueError("Invalid 'missing_strategy': must be a non-empty string.")
    missing_strategy = raw_strategy.strip().lower()
    if missing_strategy not in VALID_MISSING_STRATEGIES:
        raise ValueError(
            f"Invalid 'missing_strategy' '{raw_strategy}'. Allowed values: {sorted(VALID_MISSING_STRATEGIES)}."
        )

    overwrite = params.get("overwrite", False)
    if not isinstance(overwrite, bool):
        raise ValueError("Invalid 'overwrite': must be a boolean (true or false).")

    target_columns = params.get("columns", None)
    valid_cols = list(df.columns)
    if target_columns is not None:
        if isinstance(target_columns, str):
            parsed_cols = [c.strip() for c in target_columns.split(",") if c.strip()]
        elif isinstance(target_columns, list):
            if any(not isinstance(c, str) or not c.strip() for c in target_columns):
                raise ValueError("Invalid 'columns': all column names must be non-empty strings.")
            parsed_cols = [c.strip() for c in target_columns]
        else:
            raise ValueError("Invalid 'columns': must be a list of column names or a comma-separated string.")

        if not parsed_cols:
            raise ValueError("Invalid 'columns': column list cannot be empty.")

        missing_cols = [c for c in parsed_cols if c not in df.columns]
        if missing_cols:
            raise ValueError(
                f"Invalid column(s) not found in dataset: {missing_cols}. Available columns: {df.columns}"
            )
        valid_cols = parsed_cols

    return {
        "drop_duplicates": drop_duplicates,
        "missing_strategy": missing_strategy,
        "overwrite": overwrite,
        "valid_cols": valid_cols,
        "has_subset": target_columns is not None,
    }


def clean_dataset(df, params):
    validated = validate_clean_params(df, params)
    drop_duplicates = validated["drop_duplicates"]
    missing_strategy = validated["missing_strategy"]
    valid_cols = validated["valid_cols"]
    has_subset = validated["has_subset"]

    stats_before = compute_dataset_stats(df)
    rows_before = stats_before["rows"]

    cleaned_df = df
    duplicates_removed = 0

    if drop_duplicates:
        before_dup = cleaned_df.count()
        cleaned_df = cleaned_df.dropDuplicates(subset=valid_cols if has_subset else None)
        after_dup = cleaned_df.count()
        duplicates_removed = before_dup - after_dup

    integer_prefixes = ("int", "bigint", "long", "smallint", "tinyint", "byte")
    numeric_prefixes = ("int", "bigint", "double", "float", "decimal", "long", "smallint", "tinyint", "byte")
    dtype_map = {c: t.lower() for c, t in cleaned_df.dtypes}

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
            col_missing = cleaned_df.filter(F.col(c).isNull() | F.isnan(c)).count()
            if col_missing > 0:
                mean_row = cleaned_df.select(F.mean(F.col(c))).collect()[0][0]
                if mean_row is not None:
                    if dtype_map.get(c, "").startswith(integer_prefixes):
                        cleaned_df = cleaned_df.withColumn(c, F.col(c).cast("double"))
                    fill_map[c] = round(float(mean_row), 6)
        for c in string_cols:
            col_missing = cleaned_df.filter(F.col(c).isNull()).count()
            if col_missing > 0:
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

    spark = get_spark_session("DataCleaning")

    try:
        params = {}
        try:
            if args.params_file and os.path.exists(args.params_file):
                with open(args.params_file, "r", encoding="utf-8") as pf:
                    params = json.load(pf)
            elif args.params:
                params = json.loads(args.params)
        except json.JSONDecodeError as je:
            raise ValueError(f"Invalid JSON parameters: {str(je)}")

        if not isinstance(params, dict):
            raise ValueError("Parameters must be a JSON object.")

        overwrite = params.get("overwrite", False)
        if not isinstance(overwrite, bool):
            raise ValueError("Invalid 'overwrite': must be a boolean (true or false).")

        input_basename = os.path.basename(os.path.abspath(args.input))
        output_filename = params.get("output_filename") or f"cleaned_{input_basename}"
        cleaned_file_path = validate_output_path(args.input, output_filename, overwrite=overwrite)

        df = read_data(spark, args.input)
        cleaned_df, summary = clean_dataset(df, params)

        write_data(cleaned_df, cleaned_file_path)
        summary["output_file"] = os.path.basename(cleaned_file_path)

        save_results(summary, args.output)
    except Exception as e:
        save_results({"error": str(e)}, args.output)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()