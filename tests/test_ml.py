import os
import sys

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from pyspark.sql import functions as F
from backend.jobs.utils import get_spark_session, read_data, save_results
from unittest.mock import patch
import backend.jobs.ml_job as ml_job
from backend.jobs.ml_job import run_ml_job, _split_train_test, _stratified_split_train_test

spark = get_spark_session("TestMLAssertions")

ml_csv = "tests/ml_sample.csv"
with open(ml_csv, "w", encoding="utf-8") as f:
    f.write("experience,hours,salary,high_earner,tier,unused_col\n")
    f.write("1,2,1000,0,low,\n")
    f.write("2,3,1500,0,low,\n")
    f.write("3,4,2000,0,low,note\n")
    f.write("4,5,2500,0,low,\n")
    f.write("5,6,3000,1,high,\n")
    f.write("6,7,3500,1,high,note\n")
    f.write("7,8,4000,1,high,\n")
    f.write("8,9,4500,1,high,\n")
    f.write("9,10,5000,1,high,\n")
    f.write("10,11,5500,1,high,\n")

df_ml = read_data(spark, ml_csv)

lr_res = run_ml_job(df_ml, {
    "algorithm": "linear_regression",
    "target_col": "salary",
    "feature_cols": ["experience", "hours"],
    "test_size": 0.2,
})
assert lr_res["algorithm"] == "linear_regression"
assert lr_res["rows_used"] == 10
assert lr_res["details"]["train_rows"] >= 1 and lr_res["details"]["test_rows"] >= 1
assert lr_res["details"]["train_rows"] + lr_res["details"]["test_rows"] == lr_res["rows_used"]
assert lr_res["metrics"]["rmse"] < 1.0
assert lr_res["metrics"]["mse"] is not None
assert lr_res["metrics"]["mae"] is not None
assert len(lr_res["details"]["predictions_sample"]) >= 1
assert set(lr_res["details"]["coefficients"].keys()) == {"experience", "hours"}

log_res = run_ml_job(df_ml, {
    "algorithm": "logistic_regression",
    "target_col": "high_earner",
    "feature_cols": ["experience", "hours"],
    "test_size": 0.2,
})
assert log_res["algorithm"] == "logistic_regression"
assert log_res["rows_used"] == 10
assert log_res["details"]["train_rows"] + log_res["details"]["test_rows"] == log_res["rows_used"]
assert log_res["details"]["train_rows"] >= 2 and log_res["details"]["test_rows"] >= 1
assert 0.0 <= log_res["metrics"]["accuracy"] <= 1.0
assert 0.0 <= log_res["metrics"]["precision"] <= 1.0
assert 0.0 <= log_res["metrics"]["recall"] <= 1.0
assert 0.0 <= log_res["metrics"]["f1"] <= 1.0
assert log_res["details"]["num_classes"] == 2

str_log_res = run_ml_job(df_ml, {
    "algorithm": "logistic_regression",
    "target_col": "tier",
    "feature_cols": ["experience", "hours"],
    "test_size": 0.2,
})
assert str_log_res["details"]["train_rows"] + str_log_res["details"]["test_rows"] == 10
assert str_log_res["details"]["num_classes"] == 2
assert set(str_log_res["details"]["label_mapping"]) == {"low", "high"}

id_df = spark.range(20).withColumn("label", (F.col("id") >= 16).cast("int"))
tr_lr, te_lr, cached_lr, _ = _split_train_test(id_df, 0.2)
try:
    assert tr_lr.join(te_lr, on="id", how="inner").count() == 0
    assert tr_lr.count() + te_lr.count() == 20
finally:
    cached_lr.unpersist()

tr_st, te_st, cached_st, _ = _stratified_split_train_test(id_df, "label", 0.2)
try:
    assert tr_st.join(te_st, on="id", how="inner").count() == 0
    assert tr_st.count() + te_st.count() == 20
    assert tr_st.select("label").distinct().count() == 2
finally:
    cached_st.unpersist()

small_lr_csv = "tests/small_lr_sample.csv"
with open(small_lr_csv, "w", encoding="utf-8") as f:
    f.write("x,y\n")
    f.write("1,2\n")
    f.write("2,4\n")
    f.write("3,6\n")

df_small_lr = read_data(spark, small_lr_csv)
small_lr_res = run_ml_job(df_small_lr, {
    "algorithm": "linear_regression",
    "target_col": "y",
    "feature_cols": ["x"],
    "test_size": 0.2,
})
assert small_lr_res["details"]["train_rows"] >= 1
assert small_lr_res["details"]["test_rows"] >= 1
assert small_lr_res["details"]["train_rows"] + small_lr_res["details"]["test_rows"] == 3

imbalanced_csv = "tests/imbalanced_cls_sample.csv"
with open(imbalanced_csv, "w", encoding="utf-8") as f:
    f.write("x1,x2,label\n")
    f.write("1,1,0\n")
    f.write("2,1,0\n")
    f.write("3,2,0\n")
    f.write("4,2,0\n")
    f.write("5,3,0\n")
    f.write("6,3,0\n")
    f.write("7,4,0\n")
    f.write("8,4,0\n")
    f.write("20,25,1\n")
    f.write("22,27,1\n")

df_imbalanced = read_data(spark, imbalanced_csv)
imb_res = run_ml_job(df_imbalanced, {
    "algorithm": "logistic_regression",
    "target_col": "label",
    "feature_cols": ["x1", "x2"],
    "test_size": 0.2,
})
assert imb_res["details"]["train_rows"] >= 2
assert imb_res["details"]["test_rows"] >= 1
assert imb_res["details"]["train_rows"] + imb_res["details"]["test_rows"] == 10
assert imb_res["metrics"]["auc_roc"] is None or (0.0 <= imb_res["metrics"]["auc_roc"] <= 1.0)

singleton_cls_csv = "tests/singleton_cls_sample.csv"
with open(singleton_cls_csv, "w", encoding="utf-8") as f:
    f.write("x,label\n")
    f.write("1,0\n")
    f.write("2,0\n")
    f.write("3,0\n")
    f.write("4,0\n")
    f.write("50,1\n")

df_singleton = read_data(spark, singleton_cls_csv)
sing_res = run_ml_job(df_singleton, {
    "algorithm": "logistic_regression",
    "target_col": "label",
    "feature_cols": ["x"],
    "test_size": 0.2,
})
assert sing_res["details"]["train_rows"] >= 2
assert sing_res["details"]["test_rows"] >= 1
assert sing_res["details"]["train_rows"] + sing_res["details"]["test_rows"] == 5

tiny_unsplit_csv = "tests/tiny_unsplit_sample.csv"
with open(tiny_unsplit_csv, "w", encoding="utf-8") as f:
    f.write("x,label\n")
    f.write("1,0\n")
    f.write("10,1\n")

df_tiny_unsplit = read_data(spark, tiny_unsplit_csv)
try:
    run_ml_job(df_tiny_unsplit, {
        "algorithm": "logistic_regression",
        "target_col": "label",
        "feature_cols": ["x"],
        "test_size": 0.2,
    })
    assert False, "Expected ValueError when dataset cannot be split without data leakage"
except ValueError:
    pass

large_df = (
    spark.range(1200)
    .withColumn("x", F.col("id").cast("double"))
    .withColumn("y", (F.col("id") * 2.5 + 10.0).cast("double"))
    .withColumn("label", (F.col("id") >= 600).cast("int"))
)
large_lr = run_ml_job(large_df, {
    "algorithm": "linear_regression",
    "target_col": "y",
    "feature_cols": ["x"],
    "test_size": 0.2,
})
assert large_lr["details"]["split_method"] == "distributed_random"
assert large_lr["details"]["train_rows"] + large_lr["details"]["test_rows"] == 1200
assert large_lr["metrics"]["r2"] > 0.999

large_cls = run_ml_job(large_df, {
    "algorithm": "logistic_regression",
    "target_col": "label",
    "feature_cols": ["x"],
    "test_size": 0.2,
})
assert large_cls["details"]["split_method"] == "distributed_random"
assert large_cls["details"]["train_rows"] + large_cls["details"]["test_rows"] == 1200

km_res = run_ml_job(df_ml, {
    "algorithm": "kmeans",
    "feature_cols": ["experience", "salary"],
    "k": 2,
})
assert km_res["algorithm"] == "kmeans"
assert km_res["rows_used"] == 10
assert km_res["metrics"]["k"] == 2
assert km_res["metrics"]["wssse"] >= 0.0
assert km_res["metrics"]["silhouette"] is not None and km_res["metrics"]["silhouette"] > 0.5
assert len(km_res["details"]["clusters"]) == 2
assert sum(c["count"] for c in km_res["details"]["clusters"]) == 10

retail_csv = "tests/retail_sample.csv"
with open(retail_csv, "w", encoding="utf-8") as f:
    f.write("InvoiceNo,Description,CustomerID\n")
    f.write("INV1,Bread,\n")
    f.write("INV1,Milk,\n")
    f.write("INV1,Bread,\n")
    f.write("INV2,Bread,101\n")
    f.write("INV2,Milk,101\n")
    f.write("INV2,Butter,101\n")
    f.write("INV3,Bread,102\n")
    f.write("INV3,Milk,102\n")
    f.write("INV4,Butter,103\n")
    f.write("INV4,Jam,103\n")

df_retail = read_data(spark, retail_csv)
fp_grouped = run_ml_job(df_retail, {
    "algorithm": "fpgrowth",
    "transaction_col": "InvoiceNo",
    "item_col": "Description",
    "min_support": 0.5,
    "min_confidence": 0.7,
})
assert fp_grouped["algorithm"] == "fpgrowth"
assert fp_grouped["rows_used"] == 4
assert fp_grouped["metrics"]["num_transactions"] == 4
assert fp_grouped["metrics"]["frequent_itemsets_count"] >= 3
assert fp_grouped["metrics"]["association_rules_count"] >= 2
top_rule = fp_grouped["details"]["association_rules"][0]
assert top_rule["confidence"] == 1.0
assert top_rule["support"] == 0.75
assert top_rule["lift"] is not None and top_rule["lift"] > 1.0

basket_csv = "tests/basket_sample.csv"
with open(basket_csv, "w", encoding="utf-8") as f:
    f.write("id,items\n")
    f.write("1,\"apple, banana, apple\"\n")
    f.write("2,\"apple, banana, orange\"\n")
    f.write("3,\"apple, banana\"\n")
    f.write("4,\"orange, grape\"\n")

df_basket = read_data(spark, basket_csv)
fp_basket = run_ml_job(df_basket, {
    "algorithm": "fpgrowth",
    "items_col": "items",
    "min_support": 0.5,
    "min_confidence": 0.7,
})
assert fp_basket["rows_used"] == 4
assert fp_basket["metrics"]["association_rules_count"] >= 2

for bad_params in [
    {"algorithm": "unknown_algo"},
    {"algorithm": "linear_regression", "target_col": "missing_col"},
    {"algorithm": "kmeans", "feature_cols": ["experience"], "k": 1},
    {"algorithm": "fpgrowth", "transaction_col": "InvoiceNo", "item_col": "Description", "min_support": 0.0},
    {"algorithm": "fpgrowth", "transaction_col": "InvoiceNo", "item_col": "Description", "min_confidence": 1.5},
]:
    try:
        run_ml_job(df_retail if bad_params.get("algorithm") == "fpgrowth" else df_ml, bad_params)
        assert False, f"Expected ValueError for invalid params: {bad_params}"
    except ValueError:
        pass

multiclass_csv = "tests/multiclass_cls_sample.csv"
with open(multiclass_csv, "w", encoding="utf-8") as f:
    f.write("x,label\n")
    f.write("1,alpha\n")
    f.write("2,alpha\n")
    f.write("3,alpha\n")
    f.write("4,alpha\n")
    f.write("5,alpha\n")
    f.write("10,beta\n")
    f.write("11,beta\n")
    f.write("12,beta\n")
    f.write("13,beta\n")
    f.write("14,beta\n")
    f.write("25,rare\n")

df_multiclass = read_data(spark, multiclass_csv)
mc_res = run_ml_job(df_multiclass, {
    "algorithm": "logistic_regression",
    "target_col": "label",
    "feature_cols": ["x"],
    "test_size": 0.2,
})
assert mc_res["details"]["num_classes"] == 3
assert set(mc_res["details"]["label_mapping"]) == {"alpha", "beta", "rare"}
assert mc_res["details"]["train_rows"] + mc_res["details"]["test_rows"] == 11

large_mc_df = (
    spark.range(1020)
    .withColumn("x", F.col("id").cast("double"))
    .withColumn(
        "label",
        F.when(F.col("id") < 500, F.lit("class_a"))
        .when(F.col("id") < 1000, F.lit("class_b"))
        .otherwise(F.concat(F.lit("rare_"), (F.col("id") - F.lit(1000)).cast("string"))),
    )
)
try:
    run_ml_job(large_mc_df, {
        "algorithm": "logistic_regression",
        "target_col": "label",
        "feature_cols": ["x"],
        "test_size": 0.5,
    })
    assert False, "Expected ValueError when distributed split leaves unseen class(es) in test"
except ValueError as exc:
    assert "absent from training split" in str(exc), f"Unexpected error: {exc}"

forced_base = df_multiclass.select(
    F.col("x").cast("double").alias("x"),
    F.col("label").alias("__raw_label__"),
).cache()
forced_base.count()
forced_train = forced_base.filter(F.col("__raw_label__").isin("alpha", "beta"))
forced_test = forced_base.filter(F.col("__raw_label__") == "rare")
with patch.object(
    ml_job,
    "_stratified_split_train_test",
    return_value=(forced_train, forced_test, forced_base, "forced_unseen_test"),
):
    try:
        run_ml_job(df_multiclass, {
            "algorithm": "logistic_regression",
            "target_col": "label",
            "feature_cols": ["x"],
            "test_size": 0.2,
        })
        assert False, "Expected ValueError when test split contains unseen string class"
    except ValueError as exc:
        assert "absent from training split" in str(exc), f"Unexpected error: {exc}"
        assert "rare" in str(exc), f"Expected unseen label 'rare' in error: {exc}"

save_results(fp_grouped, "tests/ml_fpgrowth_summary.json")

for tmp_file in [
    ml_csv,
    small_lr_csv,
    imbalanced_csv,
    singleton_cls_csv,
    tiny_unsplit_csv,
    multiclass_csv,
    retail_csv,
    basket_csv,
    "tests/ml_fpgrowth_summary.json",
]:
    if os.path.exists(tmp_file):
        os.remove(tmp_file)

print("ALL ML AND FP-GROWTH ASSERTIONS PASSED")
spark.stop()