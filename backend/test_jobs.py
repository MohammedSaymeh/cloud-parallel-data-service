import tempfile
import unittest
from unittest import mock

from fastapi.testclient import TestClient

from main import app
from routers import jobs
from services import storage


class JobParamsTests(unittest.TestCase):
    # spark is replaced, only the checks before the job are tested

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_path = storage.STORAGE_PATH
        storage.STORAGE_PATH = self.tmp.name
        self.client = TestClient(app)
        upload = self.client.post("/files/upload", files={"file": ("p.csv", b"x,y\n1,2\n")})
        self.name = upload.json()["stored_filename"]

    def tearDown(self):
        storage.STORAGE_PATH = self.old_path
        self.tmp.cleanup()

    def submit(self, params, job_type="ml"):
        with mock.patch.object(jobs.SparkManager, "submit_job", return_value="id") as fake:
            response = self.client.post(
                "/jobs/submit", json={"filename": self.name, "job_type": job_type, "params": params}
            )
        self.sent = fake.call_args[0][2] if fake.called else None
        return response

    def test_good_params(self):
        good = [
            {"algorithm": "linear_regression", "target_col": "y", "feature_cols": ["x"], "test_size": 0.3},
            {"algorithm": "kmeans", "feature_cols": ["x", "y"], "k": 2, "num_workers": 4},
            {"algorithm": "fpgrowth", "transaction_col": "x", "item_col": "y", "min_support": 0.1},
            {"algorithm": "fpgrowth", "items_col": "x"},
        ]
        for params in good:
            self.assertEqual(self.submit(params).status_code, 200, params)
        self.assertEqual(self.submit({"num_workers": "8"}, "stats").status_code, 200)
        self.assertEqual(self.sent["num_workers"], 8)

    def test_booleans_are_not_numbers(self):
        for params in (
            {"algorithm": "kmeans", "num_workers": True},
            {"algorithm": "kmeans", "num_workers": False},
            {"algorithm": "kmeans", "k": True},
        ):
            self.assertEqual(self.submit(params).status_code, 422, params)
            self.assertIsNone(self.sent)

    def test_nan_and_infinity(self):
        # raw body, the client refuses to encode these itself
        cases = [
            '"algorithm": "kmeans", "k": NaN',
            '"algorithm": "kmeans", "k": Infinity',
            '"algorithm": "kmeans", "k": "inf"',
            '"algorithm": "kmeans", "num_workers": "nan"',
            '"algorithm": "kmeans", "num_workers": -Infinity',
            '"algorithm": "linear_regression", "target_col": "y", "test_size": NaN',
            '"algorithm": "kmeans", "other": Infinity',
        ]
        for params in cases:
            body = '{"filename": "%s", "job_type": "ml", "params": {%s}}' % (self.name, params)
            with mock.patch.object(jobs.SparkManager, "submit_job") as fake:
                response = self.client.post(
                    "/jobs/submit", content=body, headers={"Content-Type": "application/json"}
                )
            self.assertEqual(response.status_code, 422, params)
            fake.assert_not_called()

    def test_bad_params(self):
        bad = [
            {"algorithm": "svm"},
            {"algorithm": "kmeans", "k": 1},
            {"algorithm": "kmeans", "k": 2.5},
            {"algorithm": "kmeans", "feature_cols": []},
            {"algorithm": "kmeans", "num_workers": 3},
            {"algorithm": "linear_regression", "target_col": "y", "feature_cols": ["y"]},
            {"algorithm": "linear_regression", "target_col": "y", "test_size": 1},
            {"algorithm": "fpgrowth"},
            {"algorithm": "fpgrowth", "items_col": "x", "min_support": "abc"},
        ]
        for params in bad:
            self.assertEqual(self.submit(params).status_code, 422, params)
            self.assertIsNone(self.sent)


if __name__ == "__main__":
    unittest.main()
