import sqlite3
import json
from pathlib import Path
from contextlib import closing
from datetime import datetime, timezone

STORAGE_DIR = Path(__file__).resolve().parents[2] / "storage"
DB_PATH = STORAGE_DIR / "jobs.sqlite3"


def init_db():
    STORAGE_DIR.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                job_type TEXT NOT NULL,
                filename TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                params TEXT NOT NULL DEFAULT '{}',
                started_at TEXT,
                finished_at TEXT,
                duration_seconds REAL,
                output_path TEXT,
                log_path TEXT,
                error TEXT,
                exit_code INTEGER
            )
        """)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def create_job(job_id, job_type, filename, params, output_path, log_path):
    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("""
            INSERT INTO jobs (
                job_id, job_type, filename, params,
                status, created_at, output_path, log_path
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            job_id,
            job_type,
            filename,
            json.dumps(params),
            "SUBMITTED",
            utc_now(),
            str(output_path),
            str(log_path)
        ))


def get_job(job_id):
    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.row_factory = sqlite3.Row

        row = conn.execute(
            "SELECT * FROM jobs WHERE job_id = ?",
            (job_id,)
        ).fetchone()

        return dict(row) if row else None