
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any


DEFAULT_DB_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "job_state.sqlite3"
)

DB_PATH = Path(os.getenv("JOB_DATABASE_PATH", str(DEFAULT_DB_PATH)))
CACHE_TTL_SECONDS = 3600


def get_connection() -> sqlite3.Connection:
    """Create a connection to the persistent job database."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    connection = sqlite3.connect(
        str(DB_PATH),
        timeout=30,
        isolation_level=None,
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 30000")
    connection.execute("PRAGMA journal_mode = WAL")
    connection.execute("PRAGMA foreign_keys = ON")

    return connection


def init_store() -> None:
    """Create the job and cache tables if they do not exist."""
    with get_connection() as connection:
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                payload TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
             CREATE TABLE IF NOT EXISTS job_cache (
                cache_key TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                expires_at REAL NOT NULL
            );
    
            CREATE INDEX IF NOT EXISTS idx_jobs_status
            ON jobs(status);
            """
        )
        foreign_keys = connection.execute(
            "PRAGMA foreign_key_list(job_cache)"
        ).fetchall()

        if foreign_keys:
            connection.execute(
                """
                CREATE TABLE job_cache_new (
                    cache_key TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL,
                    expires_at REAL NOT NULL
                )
                """
            )

            connection.execute(
                """
                INSERT OR IGNORE INTO job_cache_new
                (cache_key, job_id, expires_at)
                SELECT cache_key, job_id, expires_at
                FROM job_cache
                """
            )

            connection.execute("DROP TABLE job_cache")
            connection.execute(
                "ALTER TABLE job_cache_new RENAME TO job_cache"
            )

def _serialize(payload: dict[str, Any]) -> str:
    return json.dumps(payload, default=str)


def _deserialize(payload: str) -> dict[str, Any]:
    return json.loads(payload)


def save_job(job_id: str, payload: dict[str, Any]) -> None:
    """Insert or update a job's complete status payload."""
    init_store()

    import datetime

    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    status = str(payload.get("status", "queued"))

    with get_connection() as connection:
        connection.execute(
            """
            INSERT INTO jobs (
                job_id, status, payload, created_at, updated_at
            )
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(job_id) DO UPDATE SET
                status = excluded.status,
                payload = excluded.payload,
                updated_at = excluded.updated_at
            """,
            (job_id, status, _serialize(payload), now, now),
        )


def get_job(job_id: str) -> dict[str, Any] | None:
    """Retrieve a job's status payload."""
    init_store()

    with get_connection() as connection:
        row = connection.execute(
            "SELECT payload FROM jobs WHERE job_id = ?",
            (job_id,),
        ).fetchone()

    if row is None:
        return None

    return _deserialize(row["payload"])


def get_all_jobs() -> dict[str, dict[str, Any]]:
    """Retrieve all stored jobs."""
    init_store()

    with get_connection() as connection:
        rows = connection.execute(
            "SELECT job_id, payload FROM jobs"
        ).fetchall()

    return {
        row["job_id"]: _deserialize(row["payload"])
        for row in rows
    }


def delete_job(job_id: str) -> None:
    """Delete a job and its associated cache entry."""
    init_store()

    with get_connection() as connection:
        connection.execute(
            "DELETE FROM jobs WHERE job_id = ?",
            (job_id,),
        )


def get_active_jobs() -> set[str]:
    """Return IDs of queued and processing jobs."""
    init_store()

    with get_connection() as connection:
        rows = connection.execute(
            """
            SELECT job_id FROM jobs
            WHERE status IN ('queued', 'processing')
            """
        ).fetchall()

    return {row["job_id"] for row in rows}


def get_cache_entries() -> dict[str, str]:
    """Return unexpired generation-cache entries."""
    init_store()

    import time

    with get_connection() as connection:
        connection.execute(
            "DELETE FROM job_cache WHERE expires_at <= ?",
            (time.time(),),
        )
        rows = connection.execute(
            "SELECT cache_key, job_id FROM job_cache"
        ).fetchall()

    return {
        row["cache_key"]: row["job_id"]
        for row in rows
    }


def set_cache_entry(cache_key: str, job_id: str) -> None:
    """Store a generation-cache entry with a one-hour expiry."""
    init_store()

    import time

    with get_connection() as connection:
        connection.execute(
            """
            INSERT INTO job_cache (cache_key, job_id, expires_at)
            VALUES (?, ?, ?)
            ON CONFLICT(cache_key) DO UPDATE SET
                job_id = excluded.job_id,
                expires_at = excluded.expires_at
            """,
            (cache_key, job_id, time.time() + CACHE_TTL_SECONDS),
        )


def delete_cache_entry(cache_key: str) -> None:
    init_store()

    with get_connection() as connection:
        connection.execute(
            "DELETE FROM job_cache WHERE cache_key = ?",
            (cache_key,),
        )


def remove_cache_for_job(job_id: str) -> None:
    init_store()

    with get_connection() as connection:
        connection.execute(
            "DELETE FROM job_cache WHERE job_id = ?",
            (job_id,),
        )


def clear_jobs() -> None:
    """Clear all jobs and associated cache entries."""
    init_store()

    with get_connection() as connection:
        connection.execute("DELETE FROM job_cache")
        connection.execute("DELETE FROM jobs")


def clear_cache() -> None:
    init_store()

    with get_connection() as connection:
        connection.execute("DELETE FROM job_cache")


def reserve_job(
    job_id: str,
    initial_status: dict[str, Any],
    cache_key: str | None = None,
    force: bool = False,
    max_active_jobs: int = 2,
) -> dict[str, Any]:
    """
    Atomically check for a cached job, check capacity, and reserve a job.

    Returns:
        {"result": "cached", "job_id": ..., "status": ...}
        {"result": "full"}
        {"result": "queued", "job_id": ...}
    """
    init_store()

    import datetime
    import time

    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    timestamp = time.time()

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        try:
            connection.execute(
                "DELETE FROM job_cache WHERE expires_at <= ?",
                (timestamp,),
            )

            if not force and cache_key:
                cached = connection.execute(
                    """
                    SELECT jobs.job_id, jobs.payload, jobs.status
                    FROM job_cache
                    JOIN jobs ON jobs.job_id = job_cache.job_id
                    WHERE job_cache.cache_key = ?
                    """,
                    (cache_key,),
                ).fetchone()

                if cached and cached["status"] != "failed":
                    connection.commit()
                    return {
                        "result": "cached",
                        "job_id": cached["job_id"],
                        "status": _deserialize(cached["payload"]),
                    }

                if cached:
                    connection.execute(
                        "DELETE FROM job_cache WHERE cache_key = ?",
                        (cache_key,),
                    )

            active_count = connection.execute(
                """
                SELECT COUNT(*) AS total
                FROM jobs
                WHERE status IN ('queued', 'processing')
                """
            ).fetchone()["total"]

            if active_count >= max_active_jobs:
                connection.commit()
                return {"result": "full"}

            connection.execute(
                """
                INSERT INTO jobs (
                    job_id, status, payload, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    str(initial_status.get("status", "queued")),
                    _serialize(initial_status),
                    now,
                    now,
                ),
            )

            if not force and cache_key:
                connection.execute(
                    """
                    INSERT INTO job_cache (
                        cache_key, job_id, expires_at
                    )
                    VALUES (?, ?, ?)
                    """,
                    (
                        cache_key,
                        job_id,
                        timestamp + CACHE_TTL_SECONDS,
                    ),
                )

            connection.commit()
            return {
                "result": "queued",
                "job_id": job_id,
            }

        except Exception:
            connection.rollback()
            raise


def recover_interrupted_jobs() -> list[str]:
    """
    Mark queued or processing jobs as failed after a process restart.

    BackgroundTasks cannot resume work that was running in a terminated
    process, so these jobs must not remain stuck as active.
    """
    init_store()

    import datetime

    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    recovered: list[str] = []

    with get_connection() as connection:
        connection.execute("BEGIN IMMEDIATE")

        try:
            rows = connection.execute(
                """
                SELECT job_id, payload
                FROM jobs
                WHERE status IN ('queued', 'processing')
                """
            ).fetchall()

            for row in rows:
                payload = _deserialize(row["payload"])
                payload.update(
                    {
                        "status": "failed",
                        "error": "Job interrupted because the worker restarted.",
                        "failure_code": "worker_restarted",
                        "failed_at": now,
                    }
                )

                connection.execute(
                    """
                    UPDATE jobs
                    SET status = 'failed',
                        payload = ?,
                        updated_at = ?
                    WHERE job_id = ?
                    """,
                    (_serialize(payload), now, row["job_id"]),
                )

                connection.execute(
                    "DELETE FROM job_cache WHERE job_id = ?",
                    (row["job_id"],),
                )

                recovered.append(row["job_id"])

            connection.commit()

        except Exception:
            connection.rollback()
            raise

    return recovered
