import os
import sys

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from pyspark.sql import functions as F
from backend.jobs.utils import get_spark_session
from backend.jobs.stats_job import compute_dataset_stats, _clean_value, _safe_col


def reference_multi_action_stats(df):
    cols = list(df.columns)
    col_count = len(cols)
    row_count = df.count()
    col_types = {name: str(dtype) for name, dtype in df.dtypes}
    dtype_map = {name: str(dtype).lower() for name, dtype in df.dtypes}
    numeric_prefixes = ("int", "bigint", "double", "float", "decimal", "long", "smallint", "tinyint", "byte")
    numeric_cols = [c for c, t in df.dtypes if t.lower().startswith(numeric_prefixes)]

    null_counts = {}
    distinct_counts = {}
    for c in cols:
        sc = _safe_col(c)
        if dtype_map.get(c, "").startswith(("double", "float")):
            null_counts[c] = df.filter(sc.isNull() | F.isnan(sc)).count()
        else:
            null_counts[c] = df.filter(sc.isNull()).count()
        distinct_counts[c] = df.select(sc).distinct().count()

    stats = {}
    if numeric_cols and row_count > 0:
        desc = df.select([_safe_col(c) for c in numeric_cols]).summary("min", "max", "mean", "stddev")
        for row in desc.collect():
            summary_type = row["summary"]
            for col in numeric_cols:
                if col not in stats:
                    stats[col] = {}
                raw_val = row[col]
                try:
                    num_val = round(float(raw_val), 4) if raw_val is not None else None
                    stats[col][summary_type] = _clean_value(num_val)
                except (ValueError, TypeError):
                    stats[col][summary_type] = raw_val

    sample_rows = []
    for row in df.limit(5).collect():
        sample_rows.append({k: _clean_value(v) for k, v in row.asDict().items()})

    columns_detail = []
    for c in cols:
        col_info = {
            "name": c,
            "type": col_types[c],
            "missing": null_counts[c],
            "distinct": distinct_counts[c],
        }
        if c in stats:
            col_info["min"] = stats[c].get("min")
            col_info["max"] = stats[c].get("max")
            col_info["mean"] = stats[c].get("mean")
            col_info["stddev"] = stats[c].get("stddev")
        columns_detail.append(col_info)

    return {
        "rows": row_count,
        "columns": col_count,
        "num_columns": col_count,
        "column_details": columns_detail,
        "sample": sample_rows,
        "column_types": col_types,
        "null_counts": null_counts,
        "distinct_counts": distinct_counts,
        "statistics": stats,
    }


spark = get_spark_session("TestStatsEquivalence")

mixed_df = spark.sql("""
    SELECT * FROM VALUES
        (CAST(1 AS INT), CAST(10.5 AS DOUBLE), CAST(12.50 AS DECIMAL(10, 2)), CAST('Ali' AS STRING)),
        (CAST(2 AS INT), CAST('NaN' AS DOUBLE), CAST(20.00 AS DECIMAL(10, 2)), CAST(NULL AS STRING)),
        (CAST(3 AS INT), CAST('NaN' AS DOUBLE), CAST(NULL AS DECIMAL(10, 2)), CAST('Sara' AS STRING)),
        (CAST(NULL AS INT), CAST(NULL AS DOUBLE), CAST(12.50 AS DECIMAL(10, 2)), CAST(NULL AS STRING)),
        (CAST(5 AS INT), CAST(10.5 AS DOUBLE), CAST(30.25 AS DECIMAL(10, 2)), CAST('Omar' AS STRING))
    AS t(id, score, amount, name)
""")

all_null_df = spark.sql("""
    SELECT * FROM VALUES
        (CAST(NULL AS INT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10, 2)), CAST(NULL AS STRING)),
        (CAST(NULL AS INT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10, 2)), CAST(NULL AS STRING)),
        (CAST(NULL AS INT), CAST(NULL AS DOUBLE), CAST(NULL AS DECIMAL(10, 2)), CAST(NULL AS STRING))
    AS t(id, score, amount, name)
""")

only_nan_null_df = spark.sql("""
    SELECT * FROM VALUES
        (CAST(1 AS INT), CAST('NaN' AS DOUBLE), CAST(1.00 AS DECIMAL(10, 2)), CAST('A' AS STRING)),
        (CAST(2 AS INT), CAST(NULL AS DOUBLE), CAST(2.00 AS DECIMAL(10, 2)), CAST('B' AS STRING))
    AS t(id, score, amount, name)
""")

empty_df = mixed_df.limit(0)

cases = {
    "mixed_nulls_and_nans": mixed_df,
    "all_null_columns": all_null_df,
    "only_nan_and_null_double": only_nan_null_df,
    "empty_dataset": empty_df,
}

for case_name, df_case in cases.items():
    ref = reference_multi_action_stats(df_case)
    opt = compute_dataset_stats(df_case)
    assert opt == ref, f"Mismatch on case '{case_name}':\nOPT={opt}\nREF={ref}"

print("ALL STATS EQUIVALENCE ASSERTIONS PASSED (NULL, NaN, DECIMAL, ALL-NULL, EMPTY)")
spark.stop()