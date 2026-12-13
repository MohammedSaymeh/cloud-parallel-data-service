import tempfile
import unittest
from unittest import mock

from fastapi.testclient import TestClient

from main import app
from routers import files
from services import storage


class FakeProcess:
    def __init__(self, code):
        self.returncode = code

    def wait(self, timeout=None):
        return self.returncode

    def poll(self):
        return self.returncode


class PrepareTests(unittest.TestCase):
    # spark is replaced here, these tests only cover the endpoints

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_path = storage.STORAGE_PATH
        storage.STORAGE_PATH = self.tmp.name
        self.client = TestClient(app)
        upload = self.client.post("/files/upload", files={"file": ("people.csv", b"name\nali\n")})
        self.name = upload.json()["stored_filename"]

    def tearDown(self):
        storage.STORAGE_PATH = self.old_path
        self.tmp.cleanup()

    def fake_job(self, result, code=0):
        def submit(job_type, filename, params=None):
            self.submitted = (job_type, filename, params)
            files.SparkManager.JOBS["test"] = {"process": FakeProcess(code)}
            return "test"

        return mock.patch.multiple(
            files.SparkManager,
            submit_job=staticmethod(submit),
            get_job_result=staticmethod(lambda job_id: result if code == 0 else None),
        )

    def test_inspect(self):
        stats = {"rows": 1, "columns": 1, "num_columns": 1, "column_details": [], "sample": []}
        with self.fake_job(stats):
            response = self.client.post("/files/inspect", json={"filename": self.name})
        self.assertEqual(response.json(), stats)
        self.assertEqual(self.submitted[0], "stats")

    def test_clean_names_the_output(self):
        output = "cleaned_" + self.name
        with open(storage.get_file_path(output), "w") as f:
            f.write("name\nali\n")
        with self.fake_job({"output_file": output}):
            response = self.client.post(
                "/files/clean", json={"filename": self.name, "missing_strategy": "fill_zero"}
            )
        self.assertEqual(response.status_code, 200)
        params = self.submitted[2]
        self.assertTrue(params.pop("output_filename").endswith(".csv"))
        self.assertEqual(params, {"drop_duplicates": True, "missing_strategy": "fill_zero"})
        self.assertEqual(storage.get_original_name(output), "cleaned_people.csv")

    def test_errors(self):
        post = self.client.post
        self.assertEqual(post("/files/inspect", json={"filename": "no.csv"}).status_code, 404)
        bad = post("/files/clean", json={"filename": self.name, "missing_strategy": "x"})
        self.assertEqual(bad.status_code, 400)
        with self.fake_job({"rows": 1}, code=1):
            failed = post("/files/inspect", json={"filename": self.name})
        self.assertEqual(failed.status_code, 500)
        self.assertEqual(failed.json()["detail"], "The job failed")


if __name__ == "__main__":
    unittest.main()
