import argparse
import json
import math
import os
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from utils import get_spark_session, read_data, save_results
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.regression import LinearRegression
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.evaluation import (
    RegressionEvaluator,
    MulticlassClassificationEvaluator,
    BinaryClassificationEvaluator,
    ClusteringEvaluator,
)

SMALL_DATASET_WINDOW_THRESHOLD = 1000


def _clean_float(val, digits=6):
    if val is None:
        return None
    fval = float(val)
    if math.isnan(fval) or math.isinf(fval):
        return None
    return round(fval, digits)


def _normalize_algo(algo: str) -> str:
    if not algo:
        return "linear_regression"
    a = str(algo).strip().lower().replace(" ", "_").replace("-", "_")
    aliases = {
        "linearregression": "linear_regression",
        "linear_regression": "linear_regression",
        "logisticregression": "logistic_regression",
        "logistic_regression": "logistic_regression",
        "k_means": "kmeans",
        "kmeans": "kmeans",
        "fp_growth": "fpgrowth",
        "fpgrowth": "fpgrowth",
    }
    return aliases.get(a, a)


def _get_first(params: dict, keys, default=None):
    for k in keys:
        if k in params and params[k] not in (None, ""):
            return params[k]
    return default


def _parse_feature_cols(df, feature_cols, target_col=None, exclude_target=True):
    numeric_prefixes = ("int", "bigint", "double", "float", "decimal", "long", "smallint", "tinyint", "byte")
    if isinstance(feature_cols, str):
        parsed = [c.strip() for c in feature_cols.split(",") if c.strip()]
    elif isinstance(feature_cols, list):
        if any(not isinstance(c, str) or not c.strip() for c in feature_cols):
            raise ValueError("Invalid 'feature_cols': all column names must be non-empty strings.")
        parsed = [c.strip() for c in feature_cols]
    elif feature_cols is None:
        numeric_cols = [c for c, t in df.dtypes if t.lower().startswith(numeric_prefixes)]
        parsed = [c for c in numeric_cols if not (exclude_target and c == target_col)]
    else:
        raise ValueError("Invalid 'feature_cols': must be a list of column names or comma-separated string.")

    if not parsed:
        raise ValueError("No valid numeric feature columns found to train on.")

    missing = [c for c in parsed if c not in df.columns]
    if missing:
        raise ValueError(f"Feature columns not found in dataset: {missing}. Available columns: {df.columns}")

    return parsed


def _split_train_test(data, test_size):
    if not (0.0 < test_size < 1.0):
        raise ValueError("Invalid 'test_size': must be strictly between 0 and 1 (e.g., 0.2).")

    scored = data.withColumn("__rand__", F.rand(seed=42)).cache()
    total_rows = scored.count()
    if total_rows < 2:
        scored.unpersist()
        raise ValueError(
            "Insufficient rows to create disjoint train and test splits without data leakage (need at least 2 rows)."
        )

    train_df = scored.filter(F.col("__rand__") >= test_size).drop("__rand__")
    test_df = scored.filter(F.col("__rand__") < test_size).drop("__rand__")
    train_count = train_df.count()
    test_count = test_df.count()

    if train_count > 0 and test_count > 0:
        return train_df, test_df, scored, "distributed_random"

    if total_rows <= SMALL_DATASET_WINDOW_THRESHOLD:
        test_quota = max(1, min(total_rows - 1, int(round(total_rows * test_size))))
        train_quota = total_rows - test_quota
        numbered = scored.withColumn("__rn__", F.row_number().over(Window.orderBy("__rand__"))).cache()
        numbered.count()
        scored.unpersist()
        train_df = numbered.filter(F.col("__rn__") <= train_quota).drop("__rand__", "__rn__")
        test_df = numbered.filter(F.col("__rn__") > train_quota).drop("__rand__", "__rn__")
        return train_df, test_df, numbered, "disjoint_random_small_fallback"

    scored.unpersist()
    raise ValueError(
        "Distributed split produced an empty train or test set; adjust 'test_size' or provide more balanced data."
    )


def _stratified_split_train_test(data, label_col, test_size):
    if not (0.0 < test_size < 1.0):
        raise ValueError("Invalid 'test_size': must be strictly between 0 and 1 (e.g., 0.2).")

    scored = data.withColumn("__rand__", F.rand(seed=42)).cache()
    total_rows = scored.count()
    if total_rows < 3:
        scored.unpersist()
        raise ValueError(
            "Insufficient rows to create disjoint train and test splits with at least 2 classes without data leakage."
        )

    total_classes = scored.select(label_col).distinct().count()
    train_df = scored.filter(F.col("__rand__") >= test_size).drop("__rand__")
    test_df = scored.filter(F.col("__rand__") < test_size).drop("__rand__")
    train_count = train_df.count()
    test_count = test_df.count()
    train_classes = train_df.select(label_col).distinct().count()

    if (
        train_count >= 2
        and test_count >= 1
        and train_classes >= 2
        and train_classes == total_classes
    ):
        return train_df, test_df, scored, "distributed_random"

    if total_rows <= SMALL_DATASET_WINDOW_THRESHOLD:
        class_window = Window.partitionBy(label_col).orderBy("__rand__")
        indexed = (
            scored.withColumn("__cls_rn__", F.row_number().over(class_window))
            .withColumn("__cls_cnt__", F.count(F.lit(1)).over(Window.partitionBy(label_col)))
            .withColumn(
                "__train_quota__",
                F.when(F.col("__cls_cnt__") == 1, F.lit(1)).otherwise(
                    F.greatest(
                        F.lit(1),
                        F.least(
                            F.col("__cls_cnt__") - F.lit(1),
                            F.round(F.col("__cls_cnt__") * F.lit(1.0 - test_size)).cast("int"),
                        ),
                    )
                ),
            )
            .cache()
        )
        indexed.count()
        scored.unpersist()

        train_df = indexed.filter(F.col("__cls_rn__") <= F.col("__train_quota__")).drop(
            "__rand__", "__cls_rn__", "__cls_cnt__", "__train_quota__"
        )
        test_df = indexed.filter(F.col("__cls_rn__") > F.col("__train_quota__")).drop(
            "__rand__", "__cls_rn__", "__cls_cnt__", "__train_quota__"
        )

        train_count = train_df.count()
        test_count = test_df.count()
        train_classes = train_df.select(label_col).distinct().count()
        if (
            train_count >= 2
            and test_count >= 1
            and train_classes >= 2
            and train_classes == total_classes
        ):
            return train_df, test_df, indexed, "disjoint_stratified_small_fallback"

        indexed.unpersist()
        raise ValueError(
            "Dataset is too small or too imbalanced to split into disjoint train and test sets with all classes covered in training without data leakage."
        )

    unseen_rows = (
        test_df.select(label_col)
        .distinct()
        .subtract(train_df.select(label_col).distinct())
        .limit(10)
        .collect()
    )
    unseen_labels = [row[label_col] for row in unseen_rows]
    scored.unpersist()
    if unseen_labels:
        raise ValueError(
            f"Test split contains class(es) absent from training split: {unseen_labels}. "
            "All target classes must appear in training to avoid dropping test rows during evaluation; "
            "adjust 'test_size' or provide more samples for rare classes."
        )
    raise ValueError(
        "Distributed split could not keep all classes in training and a non-empty test set; adjust 'test_size' or check class balance."
    )


def _run_linear_regression(df, params):
    target_col = _get_first(params, ["target_col", "targetColumn", "target_column", "label", "target"], None)
    if not target_col:
        raise ValueError("'target_col' is required for linear_regression.")
    if target_col not in df.columns:
        raise ValueError(f"Target column '{target_col}' not found in dataset.")

    raw_features = _get_first(params, ["feature_cols", "featureCols", "feature_columns", "features"], None)
    feature_cols = _parse_feature_cols(df, raw_features, target_col=target_col, exclude_target=True)
    if target_col in feature_cols:
        raise ValueError(f"Target column '{target_col}' cannot also be in 'feature_cols'.")

    test_size = float(_get_first(params, ["test_size", "testSize"], 0.2))

    selected_cols = list(dict.fromkeys(feature_cols + [target_col]))
    work_df = df.select(*selected_cols).dropna()
    for c in selected_cols:
        work_df = work_df.withColumn(c, F.col(c).cast("double"))
    work_df = work_df.dropna()

    rows_used = work_df.count()
    if rows_used < 2:
        raise ValueError("Insufficient valid rows after removing nulls for linear_regression (need at least 2).")

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
    data = assembler.transform(work_df).select("features", target_col)

    train_df, test_df, cached_split, split_method = _split_train_test(data, test_size)
    try:
        train_rows = train_df.count()
        test_rows = test_df.count()

        lr = LinearRegression(featuresCol="features", labelCol=target_col)
        model = lr.fit(train_df)
        preds = model.transform(test_df)

        rmse_val = _clean_float(
            RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="rmse").evaluate(preds)
        )
        mse_val = _clean_float(
            RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="mse").evaluate(preds)
        )
        mae_val = _clean_float(
            RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="mae").evaluate(preds)
        )
        r2_val = _clean_float(
            RegressionEvaluator(labelCol=target_col, predictionCol="prediction", metricName="r2").evaluate(preds)
        )

        coef_list = [_clean_float(x) for x in model.coefficients]
        coef_map = {col: coef_list[idx] for idx, col in enumerate(feature_cols)}
        intercept_val = _clean_float(model.intercept)

        sample_preds = []
        for row in preds.select(target_col, "prediction").limit(5).collect():
            sample_preds.append({
                "actual": _clean_float(row[target_col]),
                "predicted": _clean_float(row["prediction"]),
            })
    finally:
        cached_split.unpersist()

    metrics = {
        "rmse": rmse_val,
        "mse": mse_val,
        "mae": mae_val,
        "r2": r2_val,
    }
    details = {
        "target_col": target_col,
        "feature_cols": feature_cols,
        "split_method": split_method,
        "train_rows": train_rows,
        "test_rows": test_rows,
        "intercept": intercept_val,
        "coefficients": coef_map,
        "predictions_sample": sample_preds,
    }
    return {
        "algorithm": "linear_regression",
        "rows_used": rows_used,
        "metrics": metrics,
        "details": details,
        "rmse": rmse_val,
        "mse": mse_val,
        "mae": mae_val,
        "r2": r2_val,
        "coefficients": coef_list,
        "intercept": intercept_val,
        "feature_cols": feature_cols,
        "target_col": target_col,
    }


def _run_logistic_regression(df, params):
    target_col = _get_first(params, ["target_col", "targetColumn", "target_column", "label", "target"], None)
    if not target_col:
        raise ValueError("'target_col' is required for logistic_regression.")
    if target_col not in df.columns:
        raise ValueError(f"Target column '{target_col}' not found in dataset.")

    raw_features = _get_first(params, ["feature_cols", "featureCols", "feature_columns", "features"], None)
    feature_cols = _parse_feature_cols(df, raw_features, target_col=target_col, exclude_target=True)
    if target_col in feature_cols:
        raise ValueError(f"Target column '{target_col}' cannot also be in 'feature_cols'.")

    test_size = float(_get_first(params, ["test_size", "testSize"], 0.2))

    selected_cols = list(dict.fromkeys(feature_cols + [target_col]))
    work_df = df.select(*selected_cols).dropna()

    dtype_map = {c: t.lower() for c, t in work_df.dtypes}
    is_string_target = dtype_map.get(target_col, "").startswith("string")

    for c in feature_cols:
        work_df = work_df.withColumn(c, F.col(c).cast("double"))

    if is_string_target:
        work_df = work_df.withColumn("__raw_label__", F.trim(F.col(target_col).cast("string")))
        work_df = work_df.filter(F.col("__raw_label__").isNotNull() & (F.col("__raw_label__") != ""))
    else:
        work_df = work_df.withColumn("__raw_label__", F.col(target_col).cast("double"))

    work_df = work_df.dropna(subset=feature_cols + ["__raw_label__"])
    rows_used = work_df.count()
    if rows_used < 3:
        raise ValueError(
            "Insufficient valid rows after removing nulls for logistic_regression (need at least 3 for disjoint split)."
        )

    total_classes = work_df.select("__raw_label__").distinct().count()
    if total_classes < 2:
        raise ValueError(
            f"Logistic Regression requires at least 2 distinct target classes; '{target_col}' has {total_classes}."
        )

    train_raw, test_raw, cached_split, split_method = _stratified_split_train_test(
        work_df.select(*(feature_cols + ["__raw_label__"])), "__raw_label__", test_size
    )
    try:
        unseen_rows = (
            test_raw.select("__raw_label__")
            .distinct()
            .subtract(train_raw.select("__raw_label__").distinct())
            .limit(10)
            .collect()
        )
        if unseen_rows:
            unseen_labels = [row["__raw_label__"] for row in unseen_rows]
            raise ValueError(
                f"Test split contains class(es) absent from training split: {unseen_labels}. "
                "Evaluation stopped instead of silently dropping test rows."
            )

        label_mapping = None
        if is_string_target:
            indexer_model = StringIndexer(
                inputCol="__raw_label__", outputCol="__label__", handleInvalid="error"
            ).fit(train_raw)
            train_indexed = indexer_model.transform(train_raw)
            test_indexed = indexer_model.transform(test_raw)
            label_mapping = list(indexer_model.labels)
        else:
            train_indexed = train_raw.withColumn("__label__", F.col("__raw_label__"))
            test_indexed = test_raw.withColumn("__label__", F.col("__raw_label__"))

        assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
        train_data = assembler.transform(train_indexed).select("features", "__label__")
        test_data = assembler.transform(test_indexed).select("features", "__label__")

        train_rows = train_data.count()
        test_rows = test_data.count()
        num_classes = train_data.select("__label__").distinct().count()

        if train_rows < 2 or test_rows < 1 or num_classes < 2:
            raise ValueError(
                "Insufficient valid rows or classes after fitting encoder on training split only."
            )

        lr = LogisticRegression(featuresCol="features", labelCol="__label__", maxIter=50)
        model = lr.fit(train_data)
        preds = model.transform(test_data)

        acc_val = _clean_float(
            MulticlassClassificationEvaluator(labelCol="__label__", predictionCol="prediction", metricName="accuracy").evaluate(preds)
        )
        prec_val = _clean_float(
            MulticlassClassificationEvaluator(labelCol="__label__", predictionCol="prediction", metricName="weightedPrecision").evaluate(preds)
        )
        rec_val = _clean_float(
            MulticlassClassificationEvaluator(labelCol="__label__", predictionCol="prediction", metricName="weightedRecall").evaluate(preds)
        )
        f1_val = _clean_float(
            MulticlassClassificationEvaluator(labelCol="__label__", predictionCol="prediction", metricName="f1").evaluate(preds)
        )

        auc_val = None
        if num_classes == 2 and preds.select("__label__").distinct().count() == 2:
            auc_val = _clean_float(
                BinaryClassificationEvaluator(
                    labelCol="__label__", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
                ).evaluate(preds)
            )

        sample_preds = []
        for row in preds.select("__label__", "prediction", "probability").limit(5).collect():
            probs = [_clean_float(p) for p in row["probability"].toArray()] if row["probability"] is not None else []
            sample_preds.append({
                "actual": _clean_float(row["__label__"]),
                "predicted": _clean_float(row["prediction"]),
                "probability": probs,
            })
    finally:
        cached_split.unpersist()

    metrics = {
        "accuracy": acc_val,
        "precision": prec_val,
        "recall": rec_val,
        "f1": f1_val,
        "auc_roc": auc_val,
    }
    details = {
        "target_col": target_col,
        "feature_cols": feature_cols,
        "split_method": split_method,
        "train_rows": train_rows,
        "test_rows": test_rows,
        "num_classes": num_classes,
        "predictions_sample": sample_preds,
    }
    if label_mapping is not None:
        details["label_mapping"] = label_mapping

    return {
        "algorithm": "logistic_regression",
        "rows_used": rows_used,
        "metrics": metrics,
        "details": details,
        "accuracy": acc_val,
        "precision": prec_val,
        "recall": rec_val,
        "f1": f1_val,
        "auc_roc": auc_val,
        "areaUnderROC": auc_val,
        "feature_cols": feature_cols,
        "target_col": target_col,
    }


def _run_kmeans(df, params):
    raw_features = _get_first(params, ["feature_cols", "featureCols", "feature_columns", "features"], None)
    feature_cols = _parse_feature_cols(df, raw_features, exclude_target=False)

    k = int(_get_first(params, ["k"], 3))
    if k < 2:
        raise ValueError("Invalid 'k' for kmeans: must be an integer >= 2.")

    work_df = df.select(*feature_cols).dropna()
    for c in feature_cols:
        work_df = work_df.withColumn(c, F.col(c).cast("double"))
    work_df = work_df.dropna()

    rows_used = work_df.count()
    if rows_used < k:
        raise ValueError(f"Insufficient valid rows ({rows_used}) for kmeans with k={k}.")

    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")
    data = assembler.transform(work_df).select("features")

    kmeans = KMeans(k=k, seed=42, featuresCol="features", predictionCol="prediction")
    model = kmeans.fit(data)
    preds = model.transform(data)

    wssse_val = _clean_float(model.summary.trainingCost)

    silhouette_val = None
    distinct_clusters = preds.select("prediction").distinct().count()
    if distinct_clusters >= 2 and rows_used > distinct_clusters:
        silhouette_val = _clean_float(
            ClusteringEvaluator(
                featuresCol="features", predictionCol="prediction", metricName="silhouette"
            ).evaluate(preds)
        )

    counts_map = {
        int(r["prediction"]): int(r["count"])
        for r in preds.groupBy("prediction").count().collect()
    }

    centers = model.clusterCenters()
    centers_list = [[_clean_float(v) for v in c.tolist()] for c in centers]
    clusters_detail = []
    for idx, center_vec in enumerate(centers_list):
        clusters_detail.append({
            "cluster_id": idx,
            "count": counts_map.get(idx, 0),
            "center": {col: center_vec[c_idx] for c_idx, col in enumerate(feature_cols)},
        })

    metrics = {
        "k": k,
        "silhouette": silhouette_val,
        "wssse": wssse_val,
    }
    details = {
        "feature_cols": feature_cols,
        "clusters": clusters_detail,
    }
    return {
        "algorithm": "kmeans",
        "rows_used": rows_used,
        "metrics": metrics,
        "details": details,
        "k": k,
        "silhouette": silhouette_val,
        "wssse": wssse_val,
        "cluster_centers": centers_list,
        "feature_cols": feature_cols,
    }


def _run_fpgrowth(df, params):
    min_support = float(_get_first(params, ["min_support", "minSupport"], 0.02))
    min_confidence = float(_get_first(params, ["min_confidence", "minConfidence"], 0.3))
    top_n = int(_get_first(params, ["top_n", "topN"], 20))

    if not (0.0 < min_support <= 1.0):
        raise ValueError("Invalid 'min_support': must be strictly greater than 0 and <= 1.")
    if not (0.0 < min_confidence <= 1.0):
        raise ValueError("Invalid 'min_confidence': must be strictly greater than 0 and <= 1.")

    transaction_col = _get_first(params, ["transaction_col", "transactionColumn", "invoice_col"], None)
    item_col = _get_first(params, ["item_col", "itemColumn"], None)
    items_col = _get_first(params, ["items_col", "itemsCol"], None)

    if not transaction_col and not item_col and not items_col:
        cols_lower = {c.lower(): c for c in df.columns}
        if "invoiceno" in cols_lower and ("description" in cols_lower or "stockcode" in cols_lower):
            transaction_col = cols_lower["invoiceno"]
            item_col = cols_lower.get("description") or cols_lower.get("stockcode")
        elif "items" in cols_lower:
            items_col = cols_lower["items"]
        elif len(df.columns) >= 2:
            transaction_col = df.columns[0]
            item_col = df.columns[1]
        else:
            items_col = df.columns[0]

    if transaction_col or item_col:
        if not transaction_col or not item_col:
            raise ValueError("Both 'transaction_col' and 'item_col' are required when grouping transactions.")
        if transaction_col not in df.columns:
            raise ValueError(f"Transaction column '{transaction_col}' not found in dataset.")
        if item_col not in df.columns:
            raise ValueError(f"Item column '{item_col}' not found in dataset.")
        if transaction_col == item_col:
            raise ValueError("'transaction_col' and 'item_col' must be different columns.")

        clean_rows = (
            df.select(
                F.trim(F.col(transaction_col).cast("string")).alias("__tx__"),
                F.trim(F.col(item_col).cast("string")).alias("__item__"),
            )
            .filter(
                F.col("__tx__").isNotNull()
                & (F.col("__tx__") != "")
                & F.col("__item__").isNotNull()
                & (F.col("__item__") != "")
            )
        )
        baskets_df = (
            clean_rows.groupBy("__tx__")
            .agg(F.collect_set("__item__").alias("__items__"))
            .filter(F.size(F.col("__items__")) > 0)
        )
        source_info = {"mode": "grouped", "transaction_col": transaction_col, "item_col": item_col}
    else:
        if items_col not in df.columns:
            raise ValueError(f"Items column '{items_col}' not found in dataset.")
        dtype_map = {c: t.lower() for c, t in df.dtypes}
        col_type = dtype_map.get(items_col, "")

        if col_type.startswith("array"):
            baskets_df = (
                df.select(F.array_distinct(F.col(items_col)).alias("__items__"))
                .filter(F.col("__items__").isNotNull() & (F.size(F.col("__items__")) > 0))
            )
        else:
            cleaned_arr = F.expr(
                f"filter(transform(split(trim(cast(`{items_col}` as string)), '\\\\s*,\\\\s*'), x -> trim(x)), x -> x != '')"
            )
            baskets_df = (
                df.filter(F.col(items_col).isNotNull() & (F.trim(F.col(items_col).cast("string")) != ""))
                .select(F.array_distinct(cleaned_arr).alias("__items__"))
                .filter(F.size(F.col("__items__")) > 0)
            )
        source_info = {"mode": "basket", "items_col": items_col}

    num_transactions = baskets_df.count()
    if num_transactions == 0:
        raise ValueError("No valid non-empty transactions found for fpgrowth.")

    fp = FPGrowth(itemsCol="__items__", minSupport=min_support, minConfidence=min_confidence)
    model = fp.fit(baskets_df)

    freq_df = model.freqItemsets.orderBy(F.col("freq").desc())
    frequent_itemsets_count = freq_df.count()
    frequent_itemsets = []
    for row in freq_df.limit(top_n).collect():
        freq_val = int(row["freq"])
        frequent_itemsets.append({
            "items": list(row["items"]),
            "freq": freq_val,
            "support": _clean_float(freq_val / float(num_transactions)),
        })

    rules_df = model.associationRules.orderBy(F.col("confidence").desc(), F.col("lift").desc())
    association_rules_count = rules_df.count()
    association_rules = []
    for row in rules_df.limit(top_n).collect():
        row_dict = row.asDict()
        association_rules.append({
            "antecedent": list(row_dict["antecedent"]),
            "consequent": list(row_dict["consequent"]),
            "confidence": _clean_float(row_dict["confidence"]),
            "lift": _clean_float(row_dict.get("lift")),
            "support": _clean_float(row_dict.get("support")),
        })

    metrics = {
        "num_transactions": num_transactions,
        "min_support": min_support,
        "min_confidence": min_confidence,
        "frequent_itemsets_count": frequent_itemsets_count,
        "association_rules_count": association_rules_count,
    }
    details = {
        **source_info,
        "frequent_itemsets": frequent_itemsets,
        "association_rules": association_rules,
    }
    return {
        "algorithm": "fpgrowth",
        "rows_used": num_transactions,
        "metrics": metrics,
        "details": details,
        "minSupport": min_support,
        "minConfidence": min_confidence,
        "frequent_items": [{"items": x["items"], "freq": x["freq"]} for x in frequent_itemsets],
        "association_rules": association_rules,
    }


def run_ml_job(df, params):
    if df is None or len(df.columns) == 0:
        raise ValueError("Dataset is empty or has no columns.")

    if not isinstance(params, dict):
        raise ValueError("Parameters must be a JSON object.")

    algo = _normalize_algo(_get_first(params, ["algorithm", "algo"], "linear_regression"))

    if algo == "linear_regression":
        return _run_linear_regression(df, params)
    elif algo == "logistic_regression":
        return _run_logistic_regression(df, params)
    elif algo == "kmeans":
        return _run_kmeans(df, params)
    elif algo == "fpgrowth":
        return _run_fpgrowth(df, params)
    else:
        raise ValueError(
            f"Unsupported algorithm '{algo}'. Allowed algorithms: linear_regression, logistic_regression, kmeans, fpgrowth."
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--params", required=False, default=None)
    parser.add_argument("--params-file", required=False, default=None)
    args = parser.parse_args()

    params = {}
    try:
        if args.params_file and os.path.exists(args.params_file):
            with open(args.params_file, "r", encoding="utf-8") as pf:
                file_params = json.load(pf)
                if isinstance(file_params, dict):
                    params.update(file_params)
        if args.params:
            inline_params = json.loads(args.params)
            if isinstance(inline_params, dict):
                params.update(inline_params)
    except json.JSONDecodeError as je:
        save_results({"error": f"Invalid JSON parameters: {str(je)}"}, args.output)
        sys.exit(1)

    algo = _normalize_algo(_get_first(params, ["algorithm", "algo"], "linear_regression"))
    spark = get_spark_session(f"MLJob_{algo}")

    try:
        df = read_data(spark, args.input)
        result_data = run_ml_job(df, params)
        save_results(result_data, args.output)
    except Exception as e:
        save_results({"error": str(e)}, args.output)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()