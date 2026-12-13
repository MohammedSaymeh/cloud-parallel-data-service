import os
import tempfile
import unittest

from fastapi.testclient import TestClient

from main import app
from services import storage

PARQUET_FILE = os.path.join(os.path.dirname(__file__), "test_data", "people.parquet")


class UploadTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.old_path = storage.STORAGE_PATH
        storage.STORAGE_PATH = self.tmp.name
        self.client = TestClient(app)

    def tearDown(self):
        storage.STORAGE_PATH = self.old_path
        self.tmp.cleanup()

    def upload(self, name, content):
        return self.client.post("/files/upload", files={"file": (name, content)})

    def test_valid_files(self):
        self.assertEqual(self.upload("people.csv", b"name,age\nali,20\n").status_code, 200)
        self.assertEqual(self.upload("people.JSON", b'{"age": 20}\n').status_code, 200)
        with open(PARQUET_FILE, "rb") as f:
            self.assertEqual(self.upload("people.parquet", f.read()).status_code, 200)

    def test_invalid_files(self):
        self.assertEqual(self.upload("notes.txt", b"hello").status_code, 400)
        self.assertEqual(self.upload("empty.csv", b"").status_code, 400)
        self.assertEqual(self.upload("fake.parquet", b"name,age").status_code, 400)
        self.assertEqual(self.upload("fake.json", b"name,age").status_code, 400)
        self.assertEqual(self.upload("image.csv", b"\x89PNG\x00\x00").status_code, 400)
        self.assertEqual(self.client.get("/files/").json(), [])

    def test_broken_parquet(self):
        with open(PARQUET_FILE, "rb") as f:
            good = f.read()
        for bad in (
            b"PAR1" + b"not really parquet" + b"PAR1",
            good[:4] + b"\x00" * 40 + good[44:],  # footer is fine, data is damaged
        ):
            self.assertEqual(self.upload("bad.parquet", bad).status_code, 400)
        self.assertEqual(self.client.get("/files/").json(), [])

    def test_json_content(self):
        self.assertEqual(self.upload("lines.json", b'{"a": 1}\n{"a": 2}\n').status_code, 200)
        self.assertEqual(self.upload("array.json", b'[\n  {"a": 1},\n  {"a": 2}\n]').status_code, 200)
        for bad in (b'{"a": 1', b'{"a": 1}\nhello\n', b"[1, 2]", b"[]", b"   \n"):
            self.assertEqual(self.upload("bad.json", bad).status_code, 400, bad)

    def test_list_hides_job_files(self):
        self.upload("people.csv", b"name\nali\n")
        for name in ("abc_results.json", "abc_params.json", "abc.log", ".gitkeep"):
            with open(storage.get_file_path(name), "w") as f:
                f.write("{}")
        files = self.client.get("/files/").json()
        self.assertEqual([f["original_name"] for f in files], ["people.csv"])

    def test_no_path_outside_storage(self):
        self.assertFalse(storage.file_exists("../README.md"))
        self.assertFalse(storage.file_exists("..\\secret.csv"))


if __name__ == "__main__":
    unittest.main()
