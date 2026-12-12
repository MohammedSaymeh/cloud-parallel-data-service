import os
import sys

sys.path.append(os.getcwd())

from backend.jobs.utils import get_spark_session, read_data

spark = get_spark_session("TestFormats")

csv_file = "tests/sample.csv"
with open(csv_file, "w", encoding="utf-8") as f:
    f.write("id,name,age,salary\n")
    f.write("1,Ali,25,1500\n")
    f.write("2,Sara,30,2200\n")
    f.write("3,Omar,28,1900\n")

json_file = "tests/sample.json"
with open(json_file, "w", encoding="utf-8") as f:
    f.write('[\n')
    f.write('  {"id": 1, "name": "Ali", "age": 25, "salary": 1500},\n')
    f.write('  {"id": 2, "name": "Sara", "age": 30, "salary": 2200},\n')
    f.write('  {"id": 3, "name": "Omar", "age": 28, "salary": 1900}\n')
    f.write(']')

df_csv = read_data(spark, csv_file)
print("--- CSV Data ---")
df_csv.printSchema()
df_csv.show()

df_json = read_data(spark, json_file)
print("--- JSON Data ---")
df_json.printSchema()
df_json.show()

parquet_file = "tests/sample.parquet"
df_csv.write.mode("overwrite").parquet(parquet_file)

df_parquet = read_data(spark, parquet_file)
print("--- Parquet Data ---")
df_parquet.printSchema()
df_parquet.show()

spark.stop()