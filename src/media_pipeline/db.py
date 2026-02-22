from __future__ import annotations

import threading
from urllib.parse import urlparse
from typing import Any

from pymongo import ASCENDING, MongoClient, ReturnDocument
from pymongo.database import Database
from pymongo.errors import DuplicateKeyError

try:
    import mongomock
except ImportError:  # pragma: no cover - optional dependency
    mongomock = None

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

    def __init__(self, mongo_uri: str, db_name: str) -> None:
        uri = str(mongo_uri or "").strip()
        name = str(db_name or "").strip()
        if not uri:
            raise ValueError("database.mongo_uri is required (set MEDIA_PIPELINE_MONGO_URI or MONGODB_URI)")
        if not name:
            raise ValueError("database.name is required")

        self._lock = threading.RLock()
        self._client = self._create_client(uri)
        self._db: Database = self._client[name]
        self._jobs = self._db["jobs"]
        self._state = self._db["state"]
        self._requests = self._db["requests"]
        self._counters = self._db["counters"]
        self.db_path = self._build_db_label(uri=uri, db_name=name)

    @staticmethod
    def _create_client(uri: str) -> Any:
        if uri.lower().startswith("mongomock://"):
            if mongomock is None:
                raise ValueError("mongomock URI requested but mongomock is not installed")
            return mongomock.MongoClient()

        client = MongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        return client

    @staticmethod
    def _build_db_label(*, uri: str, db_name: str) -> str:
        parsed = urlparse(uri)
        if parsed.scheme.lower() == "mongomock":
            return f"mongomock://{db_name}"
        host = parsed.hostname or "unknown-host"
        port = f":{parsed.port}" if parsed.port else ""
        return f"mongodb://{host}{port}/{db_name}"

    def init_schema(self) -> None:
        with self._lock:
            self._jobs.create_index([("id", ASCENDING)], unique=True)
            self._jobs.create_index([("telegram_chat_id", ASCENDING), ("telegram_message_id", ASCENDING)], unique=True)
            self._jobs.create_index([("status", ASCENDING), ("next_attempt_at", ASCENDING), ("id", ASCENDING)])
            self._jobs.create_index([("sha256", ASCENDING), ("status", ASCENDING)])

            self._state.create_index([("key", ASCENDING)], unique=True)

            self._requests.create_index([("id", ASCENDING)], unique=True)
            self._requests.create_index([("status", ASCENDING), ("id", ASCENDING)])
            self._requests.create_index([("status", ASCENDING), ("completion_notified_at", ASCENDING), ("id", ASCENDING)])

    def close(self) -> None:
        with self._lock:
            self._client.close()

    def _next_sequence(self, name: str) -> int:
        row = self._counters.find_one_and_update(
            {"_id": str(name)},
            {"$inc": {"seq": 1}},
            upsert=True,
            return_document=ReturnDocument.AFTER,
        )
        if not row:
            raise RuntimeError(f"Failed to allocate id for sequence: {name}")
        return int(row.get("seq", 0))

    def insert_media_job(self, media: TelegramMedia) -> tuple[int, bool]:
        with self._lock:
            now = utc_now_iso()
            job_id = self._next_sequence("jobs")
            payload = {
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
                    {"_id": 0, "id": 1},
                )
                if existing is None or existing.get("id") is None:
                    raise RuntimeError("Failed to insert or resolve media job id")
                return int(existing["id"]), False

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._jobs.find_one({"id": int(job_id)})
            return self._doc_to_dict(row)

    def get_due_job_ids(self, status: JobStatus, limit: int) -> list[int]:
        with self._lock:
            now_iso = utc_now_iso()
            rows = self._jobs.find(
                {
                    "status": status.value,
                    "$or": [
                        {"next_attempt_at": {"$exists": False}},
                        {"next_attempt_at": None},
                        {"next_attempt_at": ""},
                        {"next_attempt_at": {"$lte": now_iso}},
                    ],
                },
                {"_id": 0, "id": 1},
            ).sort("id", ASCENDING).limit(max(1, int(limit)))
            return [int(row["id"]) for row in rows if row.get("id") is not None]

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
            row = self._jobs.find_one({"id": int(job_id)}, {"_id": 0, "retries_count": 1})
            if row is None:
                raise RuntimeError(f"Job {job_id} not found for retry")

            retries = int(row.get("retries_count") or 0) + 1
            if retries > max_retries:
                target_status = JobStatus.FAILED
                next_attempt = None
            else:
                target_status = retry_status
                next_attempt = next_attempt_iso(retry_number=retries, base_seconds=base_seconds, max_seconds=max_seconds)

            self._jobs.update_one(
                {"id": int(job_id)},
                {
                    "$set": {
                        "retries_count": retries,
                        "status": target_status.value,
                        "last_error": error_message,
                        "next_attempt_at": next_attempt,
                        "updated_at": utc_now_iso(),
                    }
                },
            )
            return target_status, retries, next_attempt

    def find_uploaded_by_sha256(self, sha256_value: str, exclude_job_id: int | None = None) -> dict[str, Any] | None:
        with self._lock:
            query: dict[str, Any] = {"sha256": sha256_value, "status": JobStatus.UPLOADED.value}
            if exclude_job_id is not None:
                query["id"] = {"$ne": int(exclude_job_id)}
            row = self._jobs.find_one(query, sort=[("id", ASCENDING)])
            return self._doc_to_dict(row)

    def counts_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._jobs.aggregate([{"$group": {"_id": "$status", "total": {"$sum": 1}}}])
            return {str(row["_id"]): int(row["total"]) for row in rows if row.get("_id") is not None}

    def request_counts_by_status(self) -> dict[str, int]:
        with self._lock:
            rows = self._requests.aggregate([{"$group": {"_id": "$status", "total": {"$sum": 1}}}])
            return {str(row["_id"]): int(row["total"]) for row in rows if row.get("_id") is not None}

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
            row = self._state.find_one({"key": str(key)}, {"_id": 0, "value": 1})
            if row is None:
                return default
            value = row.get("value")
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
            request_id = self._next_sequence("requests")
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
            row = self._requests.find_one({"id": int(request_id)})
            return self._doc_to_dict(row)

    def get_new_requests(self, limit: int) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._requests.find({"status": "NEW"}).sort("id", ASCENDING).limit(max(1, int(limit)))
            return [doc for doc in (self._doc_to_dict(row) for row in rows) if doc is not None]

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
            rows = self._requests.find(
                {
                    "status": "DONE",
                    "request_chat_id": {"$ne": None},
                    "pipeline_job_id": {"$ne": None},
                    "$or": [
                        {"completion_notified_at": {"$exists": False}},
                        {"completion_notified_at": None},
                    ],
                }
            ).sort("id", ASCENDING).limit(max(1, int(limit)))
            return [doc for doc in (self._doc_to_dict(row) for row in rows) if doc is not None]

    def mark_request_completion_notified(self, request_id: int) -> None:
        with self._lock:
            now = utc_now_iso()
            self._requests.update_one(
                {"id": int(request_id)},
                {"$set": {"completion_notified_at": now, "updated_at": now}},
            )

    @staticmethod
    def _doc_to_dict(row: dict[str, Any] | None) -> dict[str, Any] | None:
        if row is None:
            return None
        result = dict(row)
        result.pop("_id", None)
        return result
