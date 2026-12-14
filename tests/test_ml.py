import os
import sys

sys.path.append(os.getcwd())
sys.path.append(os.path.join(os.getcwd(), "backend", "jobs"))

from backend.jobs.utils import get_spark_session, read_data, save_results
from backend.jobs.ml_job import run_ml_job

spark = get_spark_session("TestMLAssertions")

ml_csv = "tests/ml_sample.csv"
with open(ml_csv, "w", encoding="utf-8") as f:
    f.write("experience,hours,salary,high_earner,unused_col\n")
    f.write("1,2,1000,0,\n")
    f.write("2,3,1500,0,\n")
    f.write("3,4,2000,0,note\n")
    f.write("4,5,2500,0,\n")
    f.write("5,6,3000,1,\n")
    f.write("6,7,3500,1,note\n")
    f.write("7,8,4000,1,\n")
    f.write("8,9,4500,1,\n")
    f.write("9,10,5000,1,\n")
    f.write("10,11,5500,1,\n")

df_ml = read_data(spark, ml_csv)

lr_res = run_ml_job(df_ml, {
    "algorithm": "linear_regression",
    "target_col": "salary",
    "feature_cols": ["experience", "hours"],
    "test_size": 0.2,
})
assert lr_res["algorithm"] == "linear_regression"
assert lr_res["rows_used"] == 10
assert lr_res["metrics"]["r2"] > 0.99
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
assert 0.0 <= log_res["metrics"]["accuracy"] <= 1.0
assert 0.0 <= log_res["metrics"]["precision"] <= 1.0
assert 0.0 <= log_res["metrics"]["recall"] <= 1.0
assert 0.0 <= log_res["metrics"]["f1"] <= 1.0
assert log_res["details"]["num_classes"] == 2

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

save_results(fp_grouped, "tests/ml_fpgrowth_summary.json")

for tmp_file in [ml_csv, retail_csv, basket_csv, "tests/ml_fpgrowth_summary.json"]:
    if os.path.exists(tmp_file):
        os.remove(tmp_file)

print("ALL ML AND FP-GROWTH ASSERTIONS PASSED")
spark.stop()