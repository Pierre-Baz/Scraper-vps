from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any

from .types import JobStatus, TelegramMedia
from .utils import next_attempt_iso, utc_now_iso


class PipelineDB:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._lock = threading.Lock()
        with self._conn:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA foreign_keys=ON;")

    def init_schema(self) -> None:
        schema = """
        CREATE TABLE IF NOT EXISTS media_jobs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            telegram_message_id INTEGER NOT NULL UNIQUE,
            telegram_chat_id TEXT,
            telegram_file_id TEXT,
            telegram_unique_file_id TEXT,
            original_filename TEXT,
            title TEXT,
            local_path TEXT,
            processed_path TEXT,
            bundle_dir TEXT,
            thumbnail_path TEXT,
            mime_type TEXT,
            file_size INTEGER,
            sha256 TEXT,
            duration REAL,
            width INTEGER,
            height INTEGER,
            status TEXT NOT NULL,
            retries_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            cdn_url TEXT,
            cdn_object_key TEXT,
            next_attempt_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_media_jobs_status_due
            ON media_jobs(status, next_attempt_at);
        CREATE INDEX IF NOT EXISTS idx_media_jobs_sha256
            ON media_jobs(sha256);
        CREATE TABLE IF NOT EXISTS pipeline_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
        with self._lock:
            with self._conn:
                self._conn.executescript(schema)
                self._ensure_column_exists("media_jobs", "title", "TEXT")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def insert_media_job(self, media: TelegramMedia) -> tuple[int, bool]:
        now = utc_now_iso()
        with self._lock:
            with self._conn:
                cursor = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO media_jobs (
                        telegram_message_id,
                        telegram_chat_id,
                        telegram_file_id,
                        telegram_unique_file_id,
                        original_filename,
                        title,
                        mime_type,
                        file_size,
                        duration,
                        width,
                        height,
                        status,
                        retries_count,
                        next_attempt_at,
                        created_at,
                        updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL, ?, ?)
                    """,
                    (
                        media.message_id,
                        media.chat_id,
                        media.file_id,
                        media.file_unique_id,
                        media.filename,
                        media.title,
                        media.mime_type,
                        media.file_size,
                        media.duration,
                        media.width,
                        media.height,
                        JobStatus.NEW.value,
                        now,
                        now,
                    ),
                )
                created = cursor.rowcount == 1
                job_id_row = self._conn.execute(
                    "SELECT id FROM media_jobs WHERE telegram_message_id = ?",
                    (media.message_id,),
                ).fetchone()
        if job_id_row is None:
            raise RuntimeError("Failed to fetch media job id after insert")
        return int(job_id_row["id"]), created

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM media_jobs WHERE id = ?", (job_id,)).fetchone()
        return dict(row) if row else None

    def get_due_job_ids(self, status: JobStatus, limit: int) -> list[int]:
        now = utc_now_iso()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT id FROM media_jobs
                WHERE status = ?
                  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY id ASC
                LIMIT ?
                """,
                (status.value, now, limit),
            ).fetchall()
        return [int(r["id"]) for r in rows]

    def update_job(self, job_id: int, fields: dict[str, Any]) -> None:
        if not fields:
            return
        values = dict(fields)
        values["updated_at"] = utc_now_iso()
        assignments = ", ".join(f"{key} = ?" for key in values.keys())
        params = tuple(values.values()) + (job_id,)
        with self._lock:
            with self._conn:
                self._conn.execute(f"UPDATE media_jobs SET {assignments} WHERE id = ?", params)

    def transition_status(
        self,
        job_id: int,
        status: JobStatus,
        *,
        last_error: str | None = None,
        next_attempt_at: str | None = None,
        extra_fields: dict[str, Any] | None = None,
    ) -> None:
        fields = dict(extra_fields or {})
        fields["status"] = status.value
        fields["last_error"] = last_error
        fields["next_attempt_at"] = next_attempt_at
        self.update_job(job_id=job_id, fields=fields)

    def schedule_retry(
        self,
        job_id: int,
        retry_status: JobStatus,
        error_message: str,
        max_retries: int,
        base_seconds: int,
        max_seconds: int,
    ) -> tuple[JobStatus, int, str | None]:
        with self._lock:
            row = self._conn.execute("SELECT retries_count FROM media_jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise RuntimeError(f"Job {job_id} not found for retry")
            retries = int(row["retries_count"]) + 1
            if retries > max_retries:
                target_status = JobStatus.FAILED
                next_attempt = None
            else:
                target_status = retry_status
                next_attempt = next_attempt_iso(
                    retry_number=retries,
                    base_seconds=base_seconds,
                    max_seconds=max_seconds,
                )
            with self._conn:
                self._conn.execute(
                    """
                    UPDATE media_jobs
                    SET retries_count = ?,
                        status = ?,
                        last_error = ?,
                        next_attempt_at = ?,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (retries, target_status.value, error_message, next_attempt, utc_now_iso(), job_id),
                )
        return target_status, retries, next_attempt

    def find_uploaded_by_sha256(self, sha256_value: str, exclude_job_id: int | None = None) -> dict[str, Any] | None:
        query = """
            SELECT * FROM media_jobs
            WHERE sha256 = ?
              AND status = ?
        """
        params: tuple[Any, ...] = (sha256_value, JobStatus.UPLOADED.value)
        if exclude_job_id is not None:
            query += " AND id <> ?"
            params += (exclude_job_id,)
        query += " ORDER BY id ASC LIMIT 1"
        with self._lock:
            row = self._conn.execute(query, params).fetchone()
        return dict(row) if row else None

    def counts_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT status, COUNT(*) AS count
                FROM media_jobs
                GROUP BY status
                ORDER BY status ASC
                """
            ).fetchall()
        return {str(row["status"]): int(row["count"]) for row in rows}

    def requeue_failed(self, to_status: JobStatus) -> int:
        now = utc_now_iso()
        with self._lock:
            with self._conn:
                cursor = self._conn.execute(
                    """
                    UPDATE media_jobs
                    SET status = ?,
                        retries_count = 0,
                        last_error = NULL,
                        next_attempt_at = NULL,
                        updated_at = ?
                    WHERE status = ?
                    """,
                    (to_status.value, now, JobStatus.FAILED.value),
                )
        return int(cursor.rowcount)

    def recover_inflight_jobs(self) -> dict[str, int]:
        now = utc_now_iso()
        with self._lock:
            with self._conn:
                reset_processing = self._conn.execute(
                    """
                    UPDATE media_jobs
                    SET status = ?,
                        next_attempt_at = NULL,
                        updated_at = ?
                    WHERE status IN (?, ?)
                    """,
                    (JobStatus.NEW.value, now, JobStatus.PROCESSING.value, JobStatus.DOWNLOADED.value),
                ).rowcount
                reset_uploading = self._conn.execute(
                    """
                    UPDATE media_jobs
                    SET status = ?,
                        next_attempt_at = NULL,
                        updated_at = ?
                    WHERE status = ?
                    """,
                    (JobStatus.READY.value, now, JobStatus.UPLOADING.value),
                ).rowcount
        return {"to_new": int(reset_processing), "to_ready": int(reset_uploading)}

    def set_state(self, key: str, value: str) -> None:
        now = utc_now_iso()
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO pipeline_state(key, value, updated_at)
                    VALUES(?, ?, ?)
                    ON CONFLICT(key) DO UPDATE SET
                        value = excluded.value,
                        updated_at = excluded.updated_at
                    """,
                    (key, value, now),
                )

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM pipeline_state WHERE key = ?", (key,)).fetchone()
        if row is None:
            return default
        return str(row["value"])

    def _ensure_column_exists(self, table: str, column: str, column_sql: str) -> None:
        rows = self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        existing = {str(row["name"]) for row in rows}
        if column in existing:
            return
        self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {column_sql}")
