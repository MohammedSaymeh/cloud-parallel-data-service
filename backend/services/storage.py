import os

STORAGE_PATH = os.path.abspath(
    os.environ.get(
        "CLOUD_STORAGE_PATH",
        os.path.join(os.path.dirname(__file__), "..", "..", "storage")
    )
)

DATA_TYPES = (".csv", ".json", ".parquet")
# files created by the jobs, they live in the same folder but are not datasets
JOB_FILES = ("_results.json", "_params.json")


def get_file_path(filename: str) -> str:
    return os.path.join(STORAGE_PATH, filename)


def is_dataset(filename: str) -> bool:
    # only a plain file name, no folders
    if "/" in filename or "\\" in filename:
        return False
    name = filename.lower()
    return name.endswith(DATA_TYPES) and not name.endswith(JOB_FILES)


def list_files() -> list:
    if not os.path.exists(STORAGE_PATH):
        return []
    return [f for f in os.listdir(STORAGE_PATH) if file_exists(f)]


def file_exists(filename: str) -> bool:
    return is_dataset(filename) and os.path.isfile(get_file_path(filename))


# the stored name is a uuid, so the original name is kept in a small side file
def save_original_name(stored_name: str, original_name: str):
    with open(get_file_path(stored_name + ".meta"), "w", encoding="utf-8") as f:
        f.write(original_name)


def get_original_name(stored_name: str) -> str:
    meta = get_file_path(stored_name + ".meta")
    if not os.path.isfile(meta):
        return stored_name
    with open(meta, "r", encoding="utf-8") as f:
        return f.read()
