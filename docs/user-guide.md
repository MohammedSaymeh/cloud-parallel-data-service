# User Guide

Setup and startup are described in the main `README.md`. Once the backend is running,
open `frontend/index.html` in the browser.

## 1. Upload a dataset

Choose a CSV, JSON or Parquet file and press **Upload**. The server checks the content,
so an empty file or a renamed file of another type is rejected with a message.

## 2. Inspect and prepare

Select the dataset and press **Inspect**. You get the number of rows and columns, then for
every column its type, missing values, distinct values, min, max and mean, and a sample.

![Inspect](images/inspect.jpg)

While inspect or clean is running, a waiting message is shown next to the button and both
buttons are disabled.

To clean the data, choose whether to remove duplicate rows and what to do with missing values:

| Option | Meaning |
|---|---|
| Drop the rows | rows with a missing value are removed |
| Fill with the mean | numbers get the column mean, text gets `unknown` |
| Fill with zero | numbers get 0, text stays empty |
| Leave as is | missing values are not touched |

The result shows the rows before and after. The cleaned copy is added to the list as
`cleaned_<name>` and becomes the selected dataset. The original file is not changed.

![Cleaning](images/clean.jpg)

## 3. Configure a job

Pick **Descriptive Statistics** or **Machine Learning**, and the number of workers.
For machine learning the column lists come from the file, so inspect it first
(or press **Load columns**). Only the fields of the chosen algorithm are shown.

| Algorithm | Settings |
|---|---|
| Linear Regression | numeric target, feature columns, test size |
| Logistic Regression | target with 2 or more values, feature columns, test size |
| K-Means | feature columns, number of clusters (2 or more) |
| FP-Growth | transaction and item columns, or one column of item lists; min support, min confidence |

![Job settings](images/job-settings.jpg)

## 4. Status and results

The status is updated every 2 seconds until the job ends. The results are shown as tables
and can be downloaded as JSON.
For logistic regression with a text target, the **Classes** table shows the number given to each class.
Every class needs enough rows to appear in the training part, otherwise the job fails.

![Results](images/results.jpg)

## 5. Job history

The last 20 jobs with time, algorithm, file, workers, status and duration. **Results** opens
a finished job again. A failed job shows a short message, the details stay in the server log.

![History](images/history.jpg)

## Notes

- A job takes some time even for a small file, because Spark has to start.
- On a cluster you can't ask for more workers than are configured.
