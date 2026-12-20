import argparse
import sys
import os
import math

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from utils import get_spark_session, read_data, save_results
from pyspark.sql import functions as F


def _clean_value(val):
    if val is None:
        return None
    if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
        return None
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return val


def _safe_col(col_name):
    escaped = col_name.replace("`", "``")
    return F.col(f"`{escaped}`")


def compute_dataset_stats(df):
    cols = list(df.columns)
    col_count = len(cols)
    col_types = {name: str(dtype) for name, dtype in df.dtypes}
    dtype_map = {name: str(dtype).lower() for name, dtype in df.dtypes}

    numeric_prefixes = ("int", "bigint", "double", "float", "decimal", "long", "smallint", "tinyint", "byte")
    numeric_cols = [c for c, t in df.dtypes if t.lower().startswith(numeric_prefixes)]

    agg_exprs = [F.count(F.lit(1)).alias("__total_rows__")]
    for idx, c in enumerate(cols):
        sc = _safe_col(c)
        t = dtype_map.get(c, "")
        if t.startswith(("double", "float")):
            null_cond = sc.isNull() | F.isnan(sc)
        else:
            null_cond = sc.isNull()
        agg_exprs.append(F.sum(F.when(null_cond, 1).otherwise(0)).alias(f"__null_{idx}__"))
        agg_exprs.append(F.sum(F.when(sc.isNull(), 1).otherwise(0)).alias(f"__raw_null_{idx}__"))
        agg_exprs.append(F.count_distinct(sc).alias(f"__dist_{idx}__"))

    agg_row = df.agg(*agg_exprs).collect()[0]
    row_count = int(agg_row["__total_rows__"] or 0)

    null_counts = {}
    distinct_counts = {}
    for idx, c in enumerate(cols):
        null_counts[c] = int(agg_row[f"__null_{idx}__"] or 0)
        raw_nulls = int(agg_row[f"__raw_null_{idx}__"] or 0)
        non_null_distinct = int(agg_row[f"__dist_{idx}__"] or 0)
        distinct_counts[c] = non_null_distinct + (1 if raw_nulls > 0 else 0)

    stats = {}
    if numeric_cols and row_count > 0:
        desc = df.select([_safe_col(c) for c in numeric_cols]).summary("min", "max", "mean", "stddev")
        rows = desc.collect()
        for row in rows:
            summary_type = row['summary']
            for col in numeric_cols:
                if col not in stats:
                    stats[col] = {}
                raw_val = row[col]
                try:
                    num_val = round(float(raw_val), 4) if raw_val is not None else None
                    stats[col][summary_type] = _clean_value(num_val)
                except (ValueError, TypeError):
                    stats[col][summary_type] = raw_val

    columns_detail = []
    for c in cols:
        col_info = {
            "name": c,
            "type": col_types[c],
            "missing": null_counts[c],
            "distinct": distinct_counts[c]
        }
        if c in stats:
            col_info["min"] = stats[c].get("min")
            col_info["max"] = stats[c].get("max")
            col_info["mean"] = stats[c].get("mean")
            col_info["stddev"] = stats[c].get("stddev")
        columns_detail.append(col_info)

    sample_rows = []
    for row in df.limit(5).collect():
        sample_rows.append({k: _clean_value(v) for k, v in row.asDict().items()})

    return {
        "rows": row_count,
        "columns": col_count,
        "num_columns": col_count,
        "column_details": columns_detail,
        "sample": sample_rows,
        "column_types": col_types,
        "null_counts": null_counts,
        "distinct_counts": distinct_counts,
        "statistics": stats
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--params", default="{}")
    parser.add_argument("--params-file", default=None)
    args = parser.parse_args()

    spark = get_spark_session("DescriptiveStatistics")

    try:
        df = read_data(spark, args.input)
        results = compute_dataset_stats(df)
        save_results(results, args.output)
    except Exception as e:
        save_results({"error": str(e)}, args.output)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()