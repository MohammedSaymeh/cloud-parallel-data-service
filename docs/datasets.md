# Selected Datasets Documentation

## 1. Online Retail Dataset (UCI)

- **Source:** UCI Machine Learning Repository (https://archive.ics.uci.edu/dataset/352/online+retail)
- **License:** CC BY 4.0
- **Size & Format:** ~45 MB (CSV), 541,909 rows, 8 columns
- **Why we chose it:** Good for testing data cleaning (has null CustomerIDs and duplicate rows), FP-Growth association rules on invoices, and K-Means clustering.
- **Columns (Schema):**
  - `InvoiceNo` (string): Invoice number
  - `StockCode` (string): Product code
  - `Description` (string): Product name
  - `Quantity` (int): Quantity per transaction
  - `InvoiceDate` (string): Date and time of invoice
  - `UnitPrice` (double): Price per unit
  - `CustomerID` (double): Customer ID (contains missing values)
  - `Country` (string): Customer country

## 2. NYC Yellow Taxi Trip Data

- **Source:** NYC TLC Trip Record Data (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- **License:** NYC Open Data (Public)
- **Size & Format:** ~50 MB to 300+ MB (Parquet), 3,000,000+ rows per file, 19 columns
- **Why we chose it:** Large enough for distributed cluster scaling tests (1, 2, 4, 8 workers) and suitable for regression (predicting total_amount) and time-based aggregations.
- **Main Columns:**
  - `VendorID` (long): Provider ID
  - `tpep_pickup_datetime` (timestamp): Pickup time
  - `tpep_dropoff_datetime` (timestamp): Dropoff time
  - `passenger_count` (double): Number of passengers
  - `trip_distance` (double): Distance in miles
  - `PULocationID` (long): Pickup zone ID
  - `DOLocationID` (long): Dropoff zone ID
  - `payment_type` (long): Payment method
  - `fare_amount` (double): Base fare
  - `tip_amount` (double): Tip amount
  - `total_amount` (double): Total trip cost

## 3. Runtime Requirements

To run the Spark data processing jobs and verification tests locally:

- **Python:** Python 3.10 or higher with an active virtual environment (`venv`).
- **Java (JDK):** JDK 17 installed with `JAVA_HOME` set and `%JAVA_HOME%\bin` added to `PATH`.
- **Dependencies:** Install project requirements (`pyspark`, `numpy`, `fastapi`, etc.) via `pip install -r requirements.txt` (note: `pyspark.ml` requires `numpy`).
- **Windows Hadoop Setup (`HADOOP_HOME`):**
  - Place `winutils.exe` and `hadoop.dll` inside a `bin` subdirectory of your Hadoop folder (e.g., `C:\hadoop\bin` or any custom directory).
  - Set the `HADOOP_HOME` environment variable to your Hadoop root directory and add `%HADOOP_HOME%\bin` to `PATH`.
  - `backend/jobs/utils.py` dynamically reads `HADOOP_HOME` from the system environment without requiring hardcoded paths.
  - **Local Windows Fallback (`HADOOP_HOME` unset):** Reading datasets (`stats_job.py`, `ml_job.py`) works on Windows without `winutils.exe`, while native Spark file writes (`clean_job.py`) rely on Hadoop binaries. If `HADOOP_HOME` is unset on Windows, `write_data` in `backend/jobs/utils.py` automatically falls back to direct local CSV/JSON file output for single-file results, whereas Parquet writes still require `HADOOP_HOME` with `winutils.exe` and `hadoop.dll`.
- **Machine Learning Jobs (`backend/jobs/ml_job.py`):**
  - Supports `linear_regression` (`rmse`, `mse`, `mae`, `r2`), `logistic_regression` (`accuracy`, `precision`, `recall`, `f1`, `auc_roc`), `kmeans` (`silhouette`, `wssse`), and `fpgrowth` (supports both grouped `transaction_col` + `item_col` and pre-aggregated `items_col`).
- **Verification Tests:**
  ```bash
  python tests/test_formats.py
  python tests/test_cleaning.py
  python tests/test_ml.py
  ```
