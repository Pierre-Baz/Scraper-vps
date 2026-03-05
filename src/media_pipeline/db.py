from __future__ import annotations

import threading
from pathlib import Path
from typing import Any

from pymongo import ASCENDING, MongoClient, ReturnDocument
from pymongo.collection import Collection
from pymongo.errors import DuplicateKeyError

from .types import JobStatus, TelegramMedia
from .utils import next_attempt_iso, utc_now_iso

try:
    import mongomock  # type: ignore
except Exception:  # pragma: no cover
    mongomock = None  # type: ignore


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
        "routing_reason",
        "routing_library_id",
        "routing_collection_id",
    }

    def __init__(self, database_url_or_path: str | Path, database_name: str | None = None) -> None:
        raw = str(database_url_or_path or "").strip()
        if not raw:
            raise ValueError("database url is required")

        self._lock = threading.RLock()
        self.db_path = raw
        self._client, resolved_db_name = self._build_client(raw, database_name)
        self._db = self._client[resolved_db_name]
        self._jobs: Collection = self._db["jobs"]
        self._state: Collection = self._db["state"]
        self._requests: Collection = self._db["requests"]
        self._counters: Collection = self._db["counters"]

    def _build_client(
        self, raw: str, database_name: str | None
    ) -> tuple[MongoClient, str]:
        if raw.startswith("mongodb://") or raw.startswith("mongodb+srv://"):
            client = MongoClient(raw)
            parsed_name: str | None = None
            try:
                default_db = client.get_default_database()
                parsed_name = default_db.name if default_db else None
            except Exception:
                parsed_name = None
            resolved = (database_name or parsed_name or "media_pipeline").strip()
            return client, resolved

        if raw.startswith("mongomock://"):
            if mongomock is None:
                raise RuntimeError("mongomock is required for mongomock:// urls")
            client = mongomock.MongoClient()
            resolved = (database_name or "media_pipeline_test").strip()
            return client, resolved

        # Legacy path input is treated as an in-memory mock DB for tests/local dry-runs.
        if mongomock is None:
            raise RuntimeError(
                "Legacy sqlite paths are no longer supported without mongomock installed."
            )
        legacy_path = Path(raw).expanduser()
        db_name = (database_name or legacy_path.stem or "media_pipeline").strip()
        return mongomock.MongoClient(), db_name

    def init_schema(self) -> None:
        with self._lock:
            self._jobs.create_index(
                [("telegram_chat_id", ASCENDING), ("telegram_message_id", ASCENDING)],
                unique=True,
                name="uniq_chat_message",
            )
            self._jobs.create_index(
                [("status", ASCENDING), ("next_attempt_at", ASCENDING), ("id", ASCENDING)],
                name="idx_jobs_status_due",
            )
            self._jobs.create_index(
                [("sha256", ASCENDING), ("status", ASCENDING)],
                name="idx_jobs_sha_status",
            )
            self._state.create_index([("key", ASCENDING)], unique=True, name="uniq_state_key")
            self._requests.create_index([("id", ASCENDING)], unique=True, name="uniq_request_id")
            self._requests.create_index([("status", ASCENDING), ("id", ASCENDING)], name="idx_requests_status_id")
            self._requests.create_index(
                [("status", ASCENDING), ("completion_notified_at", ASCENDING), ("id", ASCENDING)],
                name="idx_requests_done_notify",
            )
            # MongoDB always provides a unique _id index automatically.
            # Creating another _id index with explicit "unique" can fail on managed Mongo providers.

    def close(self) -> None:
        with self._lock:
            self._client.close()

    def _next_id(self, key: str) -> int:
        result = self._counters.find_one_and_update(
            {"_id": key},
            {"$inc": {"value": 1}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        value = int((result or {}).get("value", 1))
        if value < 1:
            self._counters.update_one({"_id": key}, {"$set": {"value": 1}}, upsert=True)
            return 1
        return value

    def insert_media_job(self, media: TelegramMedia) -> tuple[int, bool]:
        with self._lock:
            now = utc_now_iso()
            job_id = self._next_id("jobs")
            payload: dict[str, Any] = {
                "id": job_id,
                "telegram_message_id": int(media.message_id),
                "telegram_chat_id": str(media.chat_id),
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
            try:
                self._jobs.insert_one(payload)
                return job_id, True
            except DuplicateKeyError:
                existing = self._jobs.find_one(
                    {
                        "telegram_chat_id": str(media.chat_id),
                        "telegram_message_id": int(media.message_id),
                    },
                    {"id": 1},
                )
                if not existing:
                    raise RuntimeError("Failed to insert or resolve media job id")
                return int(existing["id"]), False

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            doc = self._jobs.find_one({"id": int(job_id)})
            return self._doc_to_dict(doc)

    def get_due_job_ids(self, status: JobStatus, limit: int) -> list[int]:
        with self._lock:
            now_iso = utc_now_iso()
            query = {
                "status": status.value,
                "$or": [
                    {"next_attempt_at": None},
                    {"next_attempt_at": ""},
                    {"next_attempt_at": {"$lte": now_iso}},
                ],
            }
            cursor = (
                self._jobs.find(query, {"id": 1})
                .sort("id", ASCENDING)
                .limit(max(1, int(limit)))
            )
            return [int(item["id"]) for item in cursor]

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
            self._jobs.update_one({"id": int(job_id)}, {"$set": updates})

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
            doc = self._jobs.find_one({"id": int(job_id)}, {"retries_count": 1})
            if not doc:
                raise RuntimeError(f"Job {job_id} not found for retry")

            retries = int(doc.get("retries_count") or 0) + 1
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

            self._jobs.update_one(
                {"id": int(job_id)},
                {
                    "$set": {
                        "retries_count": retries,
                        "status": target_status.value,
                        "last_error": error_message[:1000],
                        "next_attempt_at": next_attempt,
                        "updated_at": utc_now_iso(),
                    }
                },
            )
            return target_status, retries, next_attempt

    def find_uploaded_by_sha256(
        self, sha256_value: str, exclude_job_id: int | None = None
    ) -> dict[str, Any] | None:
        with self._lock:
            query: dict[str, Any] = {
                "sha256": sha256_value,
                "status": JobStatus.UPLOADED.value,
            }
            if exclude_job_id is not None:
                query["id"] = {"$ne": int(exclude_job_id)}
            doc = self._jobs.find_one(query, sort=[("id", ASCENDING)])
            return self._doc_to_dict(doc)

    def counts_by_status(self) -> dict[str, int]:
        with self._lock:
            pipeline = [
                {"$group": {"_id": "$status", "total": {"$sum": 1}}},
            ]
            rows = list(self._jobs.aggregate(pipeline))
            return {
                str(row["_id"]): int(row.get("total", 0))
                for row in rows
                if row.get("_id") is not None
            }

    def request_counts_by_status(self) -> dict[str, int]:
        with self._lock:
            pipeline = [{"$group": {"_id": "$status", "total": {"$sum": 1}}}]
            rows = list(self._requests.aggregate(pipeline))
            return {
                str(row["_id"]): int(row.get("total", 0))
                for row in rows
                if row.get("_id") is not None
            }

    def requeue_failed(self, to_status: JobStatus) -> int:
        with self._lock:
            result = self._jobs.update_many(
                {"status": JobStatus.FAILED.value},
                {
                    "$set": {
                        "status": to_status.value,
                        "retries_count": 0,
                        "last_error": None,
                        "next_attempt_at": None,
                        "updated_at": utc_now_iso(),
                    }
                },
            )
            return int(result.modified_count or 0)

    def recover_inflight_jobs(self) -> dict[str, int]:
        with self._lock:
            now = utc_now_iso()
            to_new = self._jobs.update_many(
                {"status": {"$in": [JobStatus.PROCESSING.value, JobStatus.DOWNLOADED.value]}},
                {"$set": {"status": JobStatus.NEW.value, "next_attempt_at": None, "updated_at": now}},
            )
            to_ready = self._jobs.update_many(
                {"status": JobStatus.UPLOADING.value},
                {"$set": {"status": JobStatus.READY.value, "next_attempt_at": None, "updated_at": now}},
            )
            return {
                "to_new": int(to_new.modified_count or 0),
                "to_ready": int(to_ready.modified_count or 0),
            }

    def set_state(self, key: str, value: str) -> None:
        with self._lock:
            now = utc_now_iso()
            self._state.update_one(
                {"key": str(key)},
                {"$set": {"value": str(value), "updated_at": now}},
                upsert=True,
            )

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            doc = self._state.find_one({"key": str(key)}, {"value": 1})
            if not doc:
                return default
            value = doc.get("value")
            return str(value) if value is not None else default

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
            request_id = self._next_id("requests")
            self._requests.insert_one(
                {
                    "id": request_id,
                    "created_at": now,
                    "updated_at": now,
                    "status": "NEW",
                    "channel_identifier": str(channel_identifier),
                    "message_id": int(message_id),
                    "title": title,
                    "requested_by": str(requested_by),
                    "request_chat_id": request_chat_id,
                    "request_message_id": request_message_id,
                    "pipeline_job_id": None,
                    "error": None,
                    "completion_notified_at": None,
                }
            )
            return request_id

    def get_request(self, request_id: int) -> dict[str, Any] | None:
        with self._lock:
            doc = self._requests.find_one({"id": int(request_id)})
            return self._doc_to_dict(doc)

    def get_new_requests(self, limit: int) -> list[dict[str, Any]]:
        with self._lock:
            cursor = (
                self._requests.find({"status": "NEW"})
                .sort("id", ASCENDING)
                .limit(max(1, int(limit)))
            )
            return [doc for doc in (self._doc_to_dict(item) for item in cursor) if doc is not None]

    def mark_request_done(self, request_id: int, *, pipeline_job_id: int) -> None:
        with self._lock:
            self._requests.update_one(
                {"id": int(request_id)},
                {
                    "$set": {
                        "status": "DONE",
                        "pipeline_job_id": int(pipeline_job_id),
                        "error": None,
                        "updated_at": utc_now_iso(),
                    }
                },
            )

    def mark_request_failed(self, request_id: int, *, error: str) -> None:
        with self._lock:
            self._requests.update_one(
                {"id": int(request_id)},
                {
                    "$set": {
                        "status": "FAILED",
                        "error": error[:1000],
                        "updated_at": utc_now_iso(),
                    }
                },
            )

    def get_requests_pending_completion_notice(self, limit: int) -> list[dict[str, Any]]:
        with self._lock:
            query = {
                "status": "DONE",
                "request_chat_id": {"$ne": None},
                "pipeline_job_id": {"$ne": None},
                "completion_notified_at": None,
            }
            cursor = self._requests.find(query).sort("id", ASCENDING).limit(max(1, int(limit)))
            return [doc for doc in (self._doc_to_dict(item) for item in cursor) if doc is not None]

    def mark_request_completion_notified(self, request_id: int) -> None:
        with self._lock:
            now = utc_now_iso()
            self._requests.update_one(
                {"id": int(request_id)},
                {"$set": {"completion_notified_at": now, "updated_at": now}},
            )

    @staticmethod
    def _doc_to_dict(doc: dict[str, Any] | None) -> dict[str, Any] | None:
        if doc is None:
            return None
        normalized = dict(doc)
        normalized.pop("_id", None)
        return normalized
