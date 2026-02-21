from __future__ import annotations

import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .types import JobStatus, TelegramMedia
from .utils import next_attempt_iso, utc_now_iso


class PipelineDB:
    """
    In-memory runtime state store.

    This intentionally does not persist to SQLite or any other database.
    State is reset on process restart.
    """

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._next_job_id = 1
        self._jobs: dict[int, dict[str, Any]] = {}
        self._message_id_index: dict[int, int] = {}
        self._state: dict[str, str] = {}

    def init_schema(self) -> None:
        return None

    def close(self) -> None:
        return None

    def insert_media_job(self, media: TelegramMedia) -> tuple[int, bool]:
        with self._lock:
            existing_id = self._message_id_index.get(media.message_id)
            if existing_id is not None:
                return existing_id, False

            now = utc_now_iso()
            job_id = self._next_job_id
            self._next_job_id += 1

            row: dict[str, Any] = {
                "id": job_id,
                "telegram_message_id": media.message_id,
                "telegram_chat_id": media.chat_id,
                "telegram_file_id": media.file_id,
                "telegram_unique_file_id": media.file_unique_id,
                "original_filename": media.filename,
                "title": media.title,
                "local_path": None,
                "processed_path": None,
                "bundle_dir": None,
                "thumbnail_path": None,
                "mime_type": media.mime_type,
                "file_size": media.file_size,
                "sha256": None,
                "duration": media.duration,
                "width": media.width,
                "height": media.height,
                "status": JobStatus.NEW.value,
                "retries_count": 0,
                "last_error": None,
                "cdn_url": None,
                "cdn_object_key": None,
                "next_attempt_at": None,
                "created_at": now,
                "updated_at": now,
            }
            self._jobs[job_id] = row
            self._message_id_index[media.message_id] = job_id
            return job_id, True

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._jobs.get(job_id)
            return dict(row) if row is not None else None

    def get_due_job_ids(self, status: JobStatus, limit: int) -> list[int]:
        with self._lock:
            due_ids: list[int] = []
            now = datetime.now(timezone.utc)
            for job_id in sorted(self._jobs.keys()):
                row = self._jobs[job_id]
                if row.get("status") != status.value:
                    continue
                next_attempt_at = row.get("next_attempt_at")
                if self._is_due(next_attempt_at, now):
                    due_ids.append(job_id)
                if len(due_ids) >= limit:
                    break
            return due_ids

    def update_job(self, job_id: int, fields: dict[str, Any]) -> None:
        if not fields:
            return
        with self._lock:
            row = self._jobs.get(job_id)
            if row is None:
                return
            row.update(fields)
            row["updated_at"] = utc_now_iso()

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
            row = self._jobs.get(job_id)
            if row is None:
                raise RuntimeError(f"Job {job_id} not found for retry")

            retries = int(row.get("retries_count", 0)) + 1
            if retries > max_retries:
                target_status = JobStatus.FAILED
                next_attempt = None
            else:
                target_status = retry_status
                next_attempt = next_attempt_iso(retry_number=retries, base_seconds=base_seconds, max_seconds=max_seconds)

            row["retries_count"] = retries
            row["status"] = target_status.value
            row["last_error"] = error_message
            row["next_attempt_at"] = next_attempt
            row["updated_at"] = utc_now_iso()

            return target_status, retries, next_attempt

    def find_uploaded_by_sha256(self, sha256_value: str, exclude_job_id: int | None = None) -> dict[str, Any] | None:
        with self._lock:
            for job_id in sorted(self._jobs.keys()):
                if exclude_job_id is not None and job_id == exclude_job_id:
                    continue
                row = self._jobs[job_id]
                if row.get("sha256") == sha256_value and row.get("status") == JobStatus.UPLOADED.value:
                    return dict(row)
        return None

    def counts_by_status(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        with self._lock:
            for row in self._jobs.values():
                status = str(row.get("status"))
                counts[status] = counts.get(status, 0) + 1
        return counts

    def requeue_failed(self, to_status: JobStatus) -> int:
        changed = 0
        with self._lock:
            for row in self._jobs.values():
                if row.get("status") != JobStatus.FAILED.value:
                    continue
                row["status"] = to_status.value
                row["retries_count"] = 0
                row["last_error"] = None
                row["next_attempt_at"] = None
                row["updated_at"] = utc_now_iso()
                changed += 1
        return changed

    def recover_inflight_jobs(self) -> dict[str, int]:
        to_new = 0
        to_ready = 0
        with self._lock:
            for row in self._jobs.values():
                status = row.get("status")
                if status in {JobStatus.PROCESSING.value, JobStatus.DOWNLOADED.value}:
                    row["status"] = JobStatus.NEW.value
                    row["next_attempt_at"] = None
                    row["updated_at"] = utc_now_iso()
                    to_new += 1
                elif status == JobStatus.UPLOADING.value:
                    row["status"] = JobStatus.READY.value
                    row["next_attempt_at"] = None
                    row["updated_at"] = utc_now_iso()
                    to_ready += 1
        return {"to_new": to_new, "to_ready": to_ready}

    def set_state(self, key: str, value: str) -> None:
        with self._lock:
            self._state[key] = value

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            return self._state.get(key, default)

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

