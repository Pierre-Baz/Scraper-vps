from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .types import JobStatus, TelegramMedia
from .utils import next_attempt_iso, utc_now_iso


class PipelineDB:
    _JOB_MUTABLE_COLUMNS = {
        "telegram_file_id",
        "telegram_unique_file_id",
        "original_filename",
        "title",
        "local_path",
        "processed_path",
        "bundle_dir",
        "thumbnail_path",
        "mime_type",
        "file_size",
        "sha256",
        "duration",
        "width",
        "height",
        "status",
        "retries_count",
        "last_error",
        "cdn_url",
        "cdn_object_key",
        "next_attempt_at",
        "telegram_chat_id",
    }

    def __init__(self, db_path: Path | None = None) -> None:
        target_path = db_path or Path("pipeline.db")
        self.db_path = target_path.resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")

    def init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    telegram_message_id INTEGER NOT NULL,
                    telegram_chat_id TEXT NOT NULL,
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
                    updated_at TEXT NOT NULL,
                    UNIQUE (telegram_chat_id, telegram_message_id)
                );
                CREATE INDEX IF NOT EXISTS idx_jobs_status_due ON jobs (status, next_attempt_at, id);
                CREATE INDEX IF NOT EXISTS idx_jobs_sha_uploaded ON jobs (sha256, status);

                CREATE TABLE IF NOT EXISTS state (
                    key TEXT PRIMARY KEY,
                    value TEXT,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS requests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('NEW', 'DONE', 'FAILED')),
                    channel_identifier TEXT NOT NULL,
                    message_id INTEGER NOT NULL,
                    title TEXT,
                    requested_by TEXT NOT NULL,
                    request_chat_id INTEGER,
                    request_message_id INTEGER,
                    pipeline_job_id INTEGER,
                    error TEXT,
                    completion_notified_at TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_requests_status_id ON requests (status, id);
                CREATE INDEX IF NOT EXISTS idx_requests_notify ON requests (status, completion_notified_at, id);
                """
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def insert_media_job(self, media: TelegramMedia) -> tuple[int, bool]:
        with self._lock:
            now = utc_now_iso()
            self._conn.execute(
                """
                INSERT INTO jobs (
                    telegram_message_id,
                    telegram_chat_id,
                    telegram_file_id,
                    telegram_unique_file_id,
                    original_filename,
                    title,
                    local_path,
                    processed_path,
                    bundle_dir,
                    thumbnail_path,
                    mime_type,
                    file_size,
                    sha256,
                    duration,
                    width,
                    height,
                    status,
                    retries_count,
                    last_error,
                    cdn_url,
                    cdn_object_key,
                    next_attempt_at,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(telegram_chat_id, telegram_message_id) DO NOTHING
                """,
                (
                    int(media.message_id),
                    str(media.chat_id),
                    media.file_id,
                    media.file_unique_id,
                    media.filename,
                    media.title,
                    None,
                    None,
                    None,
                    None,
                    media.mime_type,
                    media.file_size,
                    None,
                    media.duration,
                    media.width,
                    media.height,
                    JobStatus.NEW.value,
                    0,
                    None,
                    None,
                    None,
                    None,
                    now,
                    now,
                ),
            )
            created = bool(self._conn.execute("SELECT changes()").fetchone()[0])
            row = self._conn.execute(
                """
                SELECT id
                FROM jobs
                WHERE telegram_chat_id = ? AND telegram_message_id = ?
                LIMIT 1
                """,
                (str(media.chat_id), int(media.message_id)),
            ).fetchone()
            if row is None:
                raise RuntimeError("Failed to insert or resolve media job id")
            self._conn.commit()
            return int(row["id"]), created

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM jobs WHERE id = ? LIMIT 1", (int(job_id),)).fetchone()
            return self._row_to_dict(row)

    def get_due_job_ids(self, status: JobStatus, limit: int) -> list[int]:
        with self._lock:
            now_iso = datetime.now(timezone.utc).isoformat(timespec="seconds")
            rows = self._conn.execute(
                """
                SELECT id
                FROM jobs
                WHERE status = ?
                  AND (
                    next_attempt_at IS NULL
                    OR next_attempt_at = ''
                    OR next_attempt_at <= ?
                  )
                ORDER BY id ASC
                LIMIT ?
                """,
                (status.value, now_iso, max(1, int(limit))),
            ).fetchall()
            return [int(row["id"]) for row in rows]

    def update_job(self, job_id: int, fields: dict[str, Any]) -> None:
        if not fields:
            return
        with self._lock:
            updates = {
                key: value
                for key, value in fields.items()
                if key in self._JOB_MUTABLE_COLUMNS and key not in {"id", "created_at", "updated_at"}
            }
            if not updates:
                return
            updates["updated_at"] = utc_now_iso()
            assignments = ", ".join(f"{column} = ?" for column in updates.keys())
            params = list(updates.values()) + [int(job_id)]
            self._conn.execute(f"UPDATE jobs SET {assignments} WHERE id = ?", params)
            self._conn.commit()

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
            row = self._conn.execute(
                "SELECT retries_count FROM jobs WHERE id = ? LIMIT 1",
                (int(job_id),),
            ).fetchone()
            if row is None:
                raise RuntimeError(f"Job {job_id} not found for retry")

            retries = int(row["retries_count"] or 0) + 1
            if retries > max_retries:
                target_status = JobStatus.FAILED
                next_attempt = None
            else:
                target_status = retry_status
                next_attempt = next_attempt_iso(retry_number=retries, base_seconds=base_seconds, max_seconds=max_seconds)

            self._conn.execute(
                """
                UPDATE jobs
                SET retries_count = ?,
                    status = ?,
                    last_error = ?,
                    next_attempt_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    retries,
                    target_status.value,
                    error_message,
                    next_attempt,
                    utc_now_iso(),
                    int(job_id),
                ),
            )
            self._conn.commit()

            return target_status, retries, next_attempt

    def find_uploaded_by_sha256(self, sha256_value: str, exclude_job_id: int | None = None) -> dict[str, Any] | None:
        with self._lock:
            if exclude_job_id is None:
                row = self._conn.execute(
                    """
                    SELECT *
                    FROM jobs
                    WHERE sha256 = ? AND status = ?
                    ORDER BY id ASC
                    LIMIT 1
                    """,
                    (sha256_value, JobStatus.UPLOADED.value),
                ).fetchone()
            else:
                row = self._conn.execute(
                    """
                    SELECT *
                    FROM jobs
                    WHERE sha256 = ? AND status = ? AND id != ?
                    ORDER BY id ASC
                    LIMIT 1
                    """,
                    (sha256_value, JobStatus.UPLOADED.value, int(exclude_job_id)),
                ).fetchone()
            return self._row_to_dict(row)

    def counts_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS total FROM jobs GROUP BY status",
            ).fetchall()
            return {str(row["status"]): int(row["total"]) for row in rows}

    def request_counts_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS total FROM requests GROUP BY status",
            ).fetchall()
            return {str(row["status"]): int(row["total"]) for row in rows}

    def requeue_failed(self, to_status: JobStatus) -> int:
        with self._lock:
            cursor = self._conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    retries_count = 0,
                    last_error = NULL,
                    next_attempt_at = NULL,
                    updated_at = ?
                WHERE status = ?
                """,
                (to_status.value, utc_now_iso(), JobStatus.FAILED.value),
            )
            self._conn.commit()
            return int(cursor.rowcount or 0)

    def recover_inflight_jobs(self) -> dict[str, int]:
        with self._lock:
            now = utc_now_iso()
            to_new_cursor = self._conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    next_attempt_at = NULL,
                    updated_at = ?
                WHERE status IN (?, ?)
                """,
                (JobStatus.NEW.value, now, JobStatus.PROCESSING.value, JobStatus.DOWNLOADED.value),
            )
            to_ready_cursor = self._conn.execute(
                """
                UPDATE jobs
                SET status = ?,
                    next_attempt_at = NULL,
                    updated_at = ?
                WHERE status = ?
                """,
                (JobStatus.READY.value, now, JobStatus.UPLOADING.value),
            )
            self._conn.commit()
            return {
                "to_new": int(to_new_cursor.rowcount or 0),
                "to_ready": int(to_ready_cursor.rowcount or 0),
            }

    def set_state(self, key: str, value: str) -> None:
        with self._lock:
            now = utc_now_iso()
            self._conn.execute(
                """
                INSERT INTO state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
                """,
                (str(key), str(value), now),
            )
            self._conn.commit()

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM state WHERE key = ? LIMIT 1",
                (str(key),),
            ).fetchone()
            if row is None:
                return default
            return str(row["value"]) if row["value"] is not None else default

    def insert_request(
        self,
        *,
        channel_identifier: str,
        message_id: int,
        title: str | None,
        requested_by: str,
        request_chat_id: int | None = None,
        request_message_id: int | None = None,
    ) -> int:
        with self._lock:
            now = utc_now_iso()
            cursor = self._conn.execute(
                """
                INSERT INTO requests (
                    created_at,
                    updated_at,
                    status,
                    channel_identifier,
                    message_id,
                    title,
                    requested_by,
                    request_chat_id,
                    request_message_id,
                    pipeline_job_id,
                    error,
                    completion_notified_at
                )
                VALUES (?, ?, 'NEW', ?, ?, ?, ?, ?, ?, NULL, NULL, NULL)
                """,
                (
                    now,
                    now,
                    str(channel_identifier),
                    int(message_id),
                    title,
                    str(requested_by),
                    request_chat_id,
                    request_message_id,
                ),
            )
            self._conn.commit()
            return int(cursor.lastrowid)

    def get_request(self, request_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM requests WHERE id = ? LIMIT 1",
                (int(request_id),),
            ).fetchone()
            return self._row_to_dict(row)

    def get_new_requests(self, limit: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT *
                FROM requests
                WHERE status = 'NEW'
                ORDER BY id ASC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
            return [self._row_to_dict(row) for row in rows if row is not None]

    def mark_request_done(self, request_id: int, *, pipeline_job_id: int) -> None:
        with self._lock:
            self._conn.execute(
                """
                UPDATE requests
                SET status = 'DONE',
                    pipeline_job_id = ?,
                    error = NULL,
                    updated_at = ?
                WHERE id = ?
                """,
                (int(pipeline_job_id), utc_now_iso(), int(request_id)),
            )
            self._conn.commit()

    def mark_request_failed(self, request_id: int, *, error: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                UPDATE requests
                SET status = 'FAILED',
                    error = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (error[:1000], utc_now_iso(), int(request_id)),
            )
            self._conn.commit()

    def get_requests_pending_completion_notice(self, limit: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT *
                FROM requests
                WHERE status = 'DONE'
                  AND request_chat_id IS NOT NULL
                  AND pipeline_job_id IS NOT NULL
                  AND completion_notified_at IS NULL
                ORDER BY id ASC
                LIMIT ?
                """,
                (max(1, int(limit)),),
            ).fetchall()
            return [self._row_to_dict(row) for row in rows if row is not None]

    def mark_request_completion_notified(self, request_id: int) -> None:
        with self._lock:
            now = utc_now_iso()
            self._conn.execute(
                """
                UPDATE requests
                SET completion_notified_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (now, now, int(request_id)),
            )
            self._conn.commit()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        return dict(row)

    @staticmethod
    def _is_due(next_attempt_at: str | None, now: datetime) -> bool:
        if not next_attempt_at:
            return True
        try:
            scheduled = datetime.fromisoformat(next_attempt_at)
            if scheduled.tzinfo is None:
                scheduled = scheduled.replace(tzinfo=timezone.utc)
            return scheduled <= now
        except Exception:  # noqa: BLE001
            return True
