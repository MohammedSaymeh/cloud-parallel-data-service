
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


def update_job(job_id, status=None, error=None, exit_code=None,
               output_path=None, log_path=None):

    valid_statuses = {
        "SUBMITTED", "RUNNING", "COMPLETED",
        "FAILED", "CANCELLED", "INTERRUPTED"
    }

    terminal_statuses = {
        "COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED"
    }

    allowed_transitions = {
        "SUBMITTED": {
            "RUNNING", "FAILED", "CANCELLED", "INTERRUPTED"
        },
        "RUNNING": {
            "COMPLETED", "FAILED", "CANCELLED", "INTERRUPTED"
        },
        "COMPLETED": set(),
        "FAILED": set(),
        "CANCELLED": set(),
        "INTERRUPTED": set(),
    }

    if status is not None and status not in valid_statuses:
        raise ValueError(f"Invalid job status: {status}")

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.row_factory = sqlite3.Row

        row = conn.execute(
            "SELECT * FROM jobs WHERE job_id = ?",
            (job_id,)
        ).fetchone()

        if row is None:
            return False

        current_status = row["status"]

        if status is not None and status != current_status:
            if status not in allowed_transitions[current_status]:
                return False

        if current_status in terminal_statuses:
            return True

        updates = {}

        if status is not None:
            updates["status"] = status

            if status == "RUNNING" and not row["started_at"]:
                updates["started_at"] = utc_now()

            if status in terminal_statuses:
                if not row["finished_at"]:
                    finished = utc_now()
                    updates["finished_at"] = finished

                    started = row["started_at"] or updates.get("started_at")

                    if started and status != "INTERRUPTED":
                        start_time = datetime.fromisoformat(started)
                        end_time = datetime.fromisoformat(finished)

                        updates["duration_seconds"] = max(
                            0.0,
                            (end_time - start_time).total_seconds()
                        )

        optional_fields = {
            "error": error,
            "exit_code": exit_code,
            "output_path": output_path,
            "log_path": log_path,
        }

        for field, value in optional_fields.items():
            if value is not None:
                updates[field] = value

        if not updates:
            return True

        assignments = ", ".join(
            f"{field} = ?" for field in updates
        )

        conn.execute(
            f"UPDATE jobs SET {assignments} WHERE job_id = ?",
            (*updates.values(), job_id)
        )

        return True


def recover_unfinished_jobs():
    """
    Mark unfinished jobs as INTERRUPTED after server restart.
    Only SUBMITTED and RUNNING jobs are affected.
    """

    init_db()

    finished = utc_now()

    error_message = (
        "Job interrupted because the server restarted."
    )

    with closing(sqlite3.connect(DB_PATH)) as conn, conn:
        cursor = conn.execute("""
            UPDATE jobs
            SET
                status = 'INTERRUPTED',
                finished_at = COALESCE(finished_at, ?),
                error = COALESCE(error, ?)
            WHERE status IN ('SUBMITTED', 'RUNNING')
        """, (finished, error_message))

        recovered = cursor.rowcount

    return recovered


def list_jobs(limit=100, offset=0):
    """Return persisted jobs, newest first."""

    with closing(sqlite3.connect(DB_PATH)) as conn:
        conn.row_factory = sqlite3.Row

        rows = conn.execute("""
            SELECT *
            FROM jobs
            ORDER BY created_at DESC, job_id DESC
            LIMIT ? OFFSET ?
        """, (limit, offset)).fetchall()

        return [dict(row) for row in rows]
