from __future__ import annotations

import asyncio
import logging
import shutil
from pathlib import Path
from typing import Any

from .cdn.base import CdnAdapter
from .config import AppConfig
from .db import PipelineDB
from .logging_utils import kv_event
from .processing import MediaProcessor
from .telegram.base import TelegramSource
from .types import JobStatus
from .utils import build_remote_key, normalize_bunny_title_metadata, sanitize_filename


class PipelineRunner:
    def __init__(
        self,
        *,
        cfg: AppConfig,
        db: PipelineDB,
        source: TelegramSource,
        processor: MediaProcessor,
        cdn_adapter: CdnAdapter,
        logger: logging.Logger,
    ) -> None:
        self._cfg = cfg
        self._db = db
        self._source = source
        self._processor = processor
        self._cdn = cdn_adapter
        self._logger = logger
        self._download_queue: asyncio.Queue[int] = asyncio.Queue(maxsize=max(10, cfg.workers.max_concurrent_downloads * 4))
        self._upload_queue: asyncio.Queue[int] = asyncio.Queue(maxsize=max(10, cfg.workers.max_concurrent_uploads * 4))
        self._queued_new: set[int] = set()
        self._queued_ready: set[int] = set()

    async def run_forever(self, *, watch_source: bool = True) -> None:
        tasks = [
            asyncio.create_task(self._scheduler_loop(), name="scheduler"),
            asyncio.create_task(self._health_loop(), name="health"),
        ]
        if watch_source:
            tasks.append(asyncio.create_task(self._watcher_loop(), name="watcher"))
        for idx in range(self._cfg.workers.max_concurrent_downloads):
            tasks.append(asyncio.create_task(self._download_worker(idx), name=f"download-{idx}"))
        for idx in range(self._cfg.workers.max_concurrent_uploads):
            tasks.append(asyncio.create_task(self._upload_worker(idx), name=f"upload-{idx}"))

        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self._source.close()
            self._cdn.close()

    async def backfill_once(self, limit: int) -> int:
        messages = await self._source.backfill(limit=limit)
        inserted = 0
        for media in messages:
            _, created = self._db.insert_media_job(media)
            if created:
                inserted += 1
        self._logger.info(kv_event("backfill_complete", requested=limit, seen=len(messages), inserted=inserted))
        return inserted

    async def _watcher_loop(self) -> None:
        interval = self._cfg.telegram.polling_interval_seconds
        while True:
            try:
                messages = await self._source.poll_new_media(limit=self._cfg.telegram.poll_batch_size)
                inserted = 0
                for media in messages:
                    job_id, created = self._db.insert_media_job(media)
                    if created:
                        inserted += 1
                        self._logger.info(
                            kv_event(
                                "job_enqueued",
                                job_id=job_id,
                                telegram_message_id=media.message_id,
                                filename=media.filename,
                            )
                        )
                if inserted:
                    self._logger.info(kv_event("watcher_batch", received=len(messages), inserted=inserted))
            except Exception as exc:  # noqa: BLE001
                self._logger.exception("watcher_error %s", str(exc))
            await asyncio.sleep(interval)

    async def _scheduler_loop(self) -> None:
        while True:
            try:
                await self._queue_due_jobs()
            except Exception as exc:  # noqa: BLE001
                self._logger.exception("scheduler_error %s", str(exc))
            await asyncio.sleep(self._cfg.workers.scheduler_interval_seconds)

    async def _queue_due_jobs(self) -> None:
        new_limit = self._cfg.workers.max_concurrent_downloads * 4
        ready_limit = self._cfg.workers.max_concurrent_uploads * 4

        for job_id in self._db.get_due_job_ids(JobStatus.NEW, new_limit):
            if job_id in self._queued_new:
                continue
            await self._download_queue.put(job_id)
            self._queued_new.add(job_id)

        for job_id in self._db.get_due_job_ids(JobStatus.READY, ready_limit):
            if job_id in self._queued_ready:
                continue
            await self._upload_queue.put(job_id)
            self._queued_ready.add(job_id)

    async def _download_worker(self, worker_id: int) -> None:
        while True:
            job_id = await self._download_queue.get()
            try:
                await self._handle_download_stage(job_id=job_id, worker_id=worker_id)
            finally:
                self._queued_new.discard(job_id)
                self._download_queue.task_done()

    async def _upload_worker(self, worker_id: int) -> None:
        while True:
            job_id = await self._upload_queue.get()
            try:
                await self._handle_upload_stage(job_id=job_id, worker_id=worker_id)
            finally:
                self._queued_ready.discard(job_id)
                self._upload_queue.task_done()

    async def _handle_download_stage(self, *, job_id: int, worker_id: int) -> None:
        job = self._db.get_job(job_id)
        if not job or job["status"] != JobStatus.NEW.value:
            return
        self._transition(job, JobStatus.PROCESSING)

        try:
            downloaded_path = await self._source.download_media(job, self._cfg.paths.incoming)
            local_size = int(downloaded_path.stat().st_size) if downloaded_path.exists() else job.get("file_size")
            self._transition(
                self._db.get_job(job_id) or job,
                JobStatus.DOWNLOADED,
                extra_fields={
                    "local_path": str(downloaded_path),
                    "file_size": local_size,
                },
            )

            processed = await self._processor.process_file(downloaded_path, self._db.get_job(job_id) or job)
            duplicate_url: str | None = None
            duplicate_key: str | None = None
            if self._cfg.workers.dedupe_by_sha256 and processed.sha256:
                duplicate = self._db.find_uploaded_by_sha256(processed.sha256, exclude_job_id=job_id)
                if duplicate:
                    duplicate_url = duplicate.get("cdn_url")
                    duplicate_key = duplicate.get("cdn_object_key")

            if duplicate_url and duplicate_key:
                self._transition(
                    self._db.get_job(job_id) or job,
                    JobStatus.UPLOADED,
                    last_error=None,
                    extra_fields={
                        "processed_path": str(processed.output_path),
                        "bundle_dir": str(processed.bundle_dir) if processed.bundle_dir else None,
                        "thumbnail_path": str(processed.thumbnail_path) if processed.thumbnail_path else None,
                        "sha256": processed.sha256,
                        "file_size": processed.file_size,
                        "duration": processed.duration,
                        "width": processed.width,
                        "height": processed.height,
                        "cdn_url": duplicate_url,
                        "cdn_object_key": duplicate_key,
                    },
                )
                self._logger.info(kv_event("upload_skipped_duplicate", job_id=job_id, worker=worker_id))
                await self._cleanup_uploaded_artifacts(self._db.get_job(job_id) or job)
                return

            self._transition(
                self._db.get_job(job_id) or job,
                JobStatus.READY,
                last_error=None,
                extra_fields={
                    "processed_path": str(processed.output_path),
                    "bundle_dir": str(processed.bundle_dir) if processed.bundle_dir else None,
                    "thumbnail_path": str(processed.thumbnail_path) if processed.thumbnail_path else None,
                    "sha256": processed.sha256,
                    "file_size": processed.file_size,
                    "duration": processed.duration,
                    "width": processed.width,
                    "height": processed.height,
                    "next_attempt_at": None,
                },
            )
        except Exception as exc:  # noqa: BLE001
            await self._handle_failure(job_id=job_id, retry_to=JobStatus.NEW, stage="download", exc=exc)

    async def _handle_upload_stage(self, *, job_id: int, worker_id: int) -> None:
        job = self._db.get_job(job_id)
        if not job or job["status"] != JobStatus.READY.value:
            return
        self._transition(job, JobStatus.UPLOADING, last_error=None)

        try:
            latest = self._db.get_job(job_id) or job
            bundle_dir_raw = latest.get("bundle_dir")
            if bundle_dir_raw:
                if self._cfg.cdn.adapter == "bunny_stream":
                    raise RuntimeError(
                        "Bunny Stream adapter does not support uploading local HLS bundles. "
                        "Set processing.transcode.enabled=false or format=mp4."
                    )
                bundle_dir = Path(bundle_dir_raw)
                if not bundle_dir.exists():
                    raise FileNotFoundError(f"HLS bundle directory not found: {bundle_dir}")
                url, object_key = await self._upload_bundle(latest, bundle_dir)
            else:
                path_raw = latest.get("processed_path") or latest.get("local_path")
                if not path_raw:
                    raise RuntimeError("No file path available for upload")
                file_path = Path(path_raw)
                if not file_path.exists():
                    raise FileNotFoundError(f"Upload file not found: {file_path}")
                remote_key = build_remote_key(
                    self._cfg.cdn.key_prefix,
                    int(latest["telegram_message_id"]),
                    file_path.name,
                )
                metadata = self._build_upload_metadata(latest)
                self._db.update_job(
                    job_id=job_id,
                    fields={
                        "routing_reason": metadata.get("routing_reason"),
                        "routing_library_id": metadata.get("library_id_override"),
                        "routing_collection_id": metadata.get("collection_id_override"),
                    },
                )
                result = await asyncio.to_thread(self._cdn.upload_file, file_path, remote_key, metadata)
                url = result.public_url
                object_key = result.cdn_id or remote_key

            self._transition(
                self._db.get_job(job_id) or job,
                JobStatus.UPLOADED,
                last_error=None,
                extra_fields={
                    "cdn_url": url,
                    "cdn_object_key": object_key,
                    "next_attempt_at": None,
                },
            )
            self._logger.info(kv_event("job_uploaded", job_id=job_id, worker=worker_id, cdn_key=object_key))
            await self._cleanup_uploaded_artifacts(self._db.get_job(job_id) or latest)
        except Exception as exc:  # noqa: BLE001
            await self._handle_failure(job_id=job_id, retry_to=JobStatus.READY, stage="upload", exc=exc)

    async def _upload_bundle(self, job: dict[str, Any], bundle_dir: Path) -> tuple[str, str]:
        playlist_path = bundle_dir / "index.m3u8"
        if not playlist_path.exists():
            raise FileNotFoundError(f"HLS playlist not found: {playlist_path}")

        prefix = self._cfg.cdn.key_prefix.strip("/")
        message_id = int(job["telegram_message_id"])
        folder_name = sanitize_filename(bundle_dir.name, fallback=f"{message_id}_hls")

        playlist_url: str | None = None
        playlist_key: str | None = None
        files = sorted(path for path in bundle_dir.rglob("*") if path.is_file())
        if not files:
            raise RuntimeError(f"No files found in bundle directory: {bundle_dir}")

        for path in files:
            rel = path.relative_to(bundle_dir).as_posix()
            key = f"{prefix}/{message_id}/{folder_name}/{rel}" if prefix else f"{message_id}/{folder_name}/{rel}"
            metadata = self._build_upload_metadata(job)
            result = await asyncio.to_thread(self._cdn.upload_file, path, key, metadata)
            if path.resolve() == playlist_path.resolve():
                playlist_url = result.public_url
                playlist_key = key

        if not playlist_url or not playlist_key:
            raise RuntimeError("Playlist upload did not complete for HLS bundle")
        return playlist_url, playlist_key

    @staticmethod
    def _as_positive_float(value: Any) -> float | None:
        if value in (None, ""):
            return None
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        if parsed <= 0:
            return None
        return parsed

    def _resolve_bunny_routing(
        self, duration_seconds: float | None
    ) -> tuple[int | None, str | None, str]:
        if self._cfg.cdn.adapter != "bunny_stream" or not self._cfg.cdn.bunny_stream:
            return None, None, "adapter_not_bunny_stream"

        bunny_cfg = self._cfg.cdn.bunny_stream
        media_library_id = int(bunny_cfg.media_library_id)
        shorts_library_id = int(bunny_cfg.shorts_library_id or bunny_cfg.media_library_id)
        media_collection_id = (bunny_cfg.media_collection_id or "").strip() or None
        shorts_collection_id = (bunny_cfg.shorts_collection_id or "").strip() or None
        if not duration_seconds:
            return media_library_id, media_collection_id, "missing_duration_fallback_media"
        if duration_seconds <= bunny_cfg.short_video_max_duration_seconds:
            return shorts_library_id, shorts_collection_id, "duration_within_short_threshold"
        return media_library_id, media_collection_id, "duration_exceeds_short_threshold"

    def _build_upload_metadata(self, job: dict[str, Any]) -> dict[str, Any]:
        raw_title = (
            job.get("title")
            or job.get("original_filename")
            or f"message_{job.get('telegram_message_id')}"
        )
        normalized_title, normalization_source = normalize_bunny_title_metadata(raw_title)
        if normalized_title != raw_title:
            self._logger.info(
                kv_event(
                    "normalized_title_metadata",
                    job_id=job.get("id"),
                    telegram_message_id=job.get("telegram_message_id"),
                    source=normalization_source,
                )
            )
        duration_seconds = self._as_positive_float(job.get("duration"))
        selected_library_id, selected_collection_id, routing_reason = self._resolve_bunny_routing(
            duration_seconds
        )
        metadata = {
            "title": normalized_title,
            "telegram_message_id": job.get("telegram_message_id"),
            "telegram_file_id": job.get("telegram_file_id"),
            "sha256": job.get("sha256"),
            "duration": job.get("duration"),
            "width": job.get("width"),
            "height": job.get("height"),
            "library_id_override": selected_library_id,
            "collection_id_override": selected_collection_id,
            "routing_reason": routing_reason,
        }
        if self._cfg.cdn.adapter == "bunny_stream":
            self._logger.info(
                kv_event(
                    "bunny_library_routing",
                    job_id=job.get("id"),
                    telegram_message_id=job.get("telegram_message_id"),
                    duration_seconds=duration_seconds,
                    short_threshold_seconds=(
                        self._cfg.cdn.bunny_stream.short_video_max_duration_seconds
                        if self._cfg.cdn.bunny_stream
                        else None
                    ),
                    selected_library_id=selected_library_id,
                    selected_collection_id=selected_collection_id,
                    reason=routing_reason,
                )
            )
        return metadata

    async def _handle_failure(self, *, job_id: int, retry_to: JobStatus, stage: str, exc: Exception) -> None:
        message = f"{type(exc).__name__}: {str(exc)}"
        status, retries, next_attempt = self._db.schedule_retry(
            job_id=job_id,
            retry_status=retry_to,
            error_message=message[:1000],
            max_retries=self._cfg.workers.max_retries,
            base_seconds=self._cfg.workers.retry_base_seconds,
            max_seconds=self._cfg.workers.retry_max_seconds,
        )
        self._logger.error(
            kv_event(
                "job_error",
                job_id=job_id,
                stage=stage,
                retries=retries,
                next_status=status.value,
                next_attempt_at=next_attempt,
                error=message,
            )
        )
        if status == JobStatus.FAILED:
            job = self._db.get_job(job_id)
            if job:
                await self._move_to_failed(job)

    async def _move_to_failed(self, job: dict[str, Any]) -> None:
        # Keep persistent volume lean: delete failed artifacts instead of archiving them.
        deleted_files = 0
        deleted_dirs = 0

        bundle_dir_raw = job.get("bundle_dir")
        if bundle_dir_raw:
            bundle_dir = Path(bundle_dir_raw)
            if bundle_dir.exists():
                try:
                    await asyncio.to_thread(shutil.rmtree, str(bundle_dir), True)
                    deleted_dirs += 1
                except Exception as exc:  # noqa: BLE001
                    self._logger.warning(
                        kv_event(
                            "failed_artifact_cleanup_error",
                            job_id=job.get("id"),
                            artifact=str(bundle_dir),
                            error=str(exc),
                        )
                    )

        for key in ("processed_path", "local_path", "thumbnail_path"):
            path_raw = job.get(key)
            if not path_raw:
                continue
            artifact = Path(path_raw)
            if not artifact.exists() or not artifact.is_file():
                continue
            try:
                await asyncio.to_thread(artifact.unlink)
                deleted_files += 1
            except Exception as exc:  # noqa: BLE001
                self._logger.warning(
                    kv_event(
                        "failed_artifact_cleanup_error",
                        job_id=job.get("id"),
                        artifact=str(artifact),
                        error=str(exc),
                    )
                )

        self._logger.info(
            kv_event(
                "failed_artifacts_deleted",
                job_id=job.get("id"),
                files=deleted_files,
                dirs=deleted_dirs,
            )
        )

    async def _cleanup_uploaded_artifacts(self, job: dict[str, Any]) -> None:
        bundle_dir_raw = job.get("bundle_dir")
        if bundle_dir_raw:
            bundle_dir = Path(bundle_dir_raw)
            if bundle_dir.exists():
                await asyncio.to_thread(shutil.rmtree, str(bundle_dir), True)

        processed_path_raw = job.get("processed_path")
        if processed_path_raw:
            processed_path = Path(processed_path_raw)
            if processed_path.exists() and processed_path.is_file():
                await asyncio.to_thread(processed_path.unlink)

        thumbnail_path_raw = job.get("thumbnail_path")
        if thumbnail_path_raw:
            thumbnail_path = Path(thumbnail_path_raw)
            if thumbnail_path.exists() and thumbnail_path.is_file():
                await asyncio.to_thread(thumbnail_path.unlink)

    async def _health_loop(self) -> None:
        interval_seconds = self._cfg.logging.health_interval_minutes * 60
        while True:
            counts = self._db.counts_by_status()
            self._logger.info(
                kv_event(
                    "health",
                    NEW=counts.get(JobStatus.NEW.value, 0),
                    DOWNLOADED=counts.get(JobStatus.DOWNLOADED.value, 0),
                    PROCESSING=counts.get(JobStatus.PROCESSING.value, 0),
                    READY=counts.get(JobStatus.READY.value, 0),
                    UPLOADING=counts.get(JobStatus.UPLOADING.value, 0),
                    UPLOADED=counts.get(JobStatus.UPLOADED.value, 0),
                    FAILED=counts.get(JobStatus.FAILED.value, 0),
                )
            )
            await asyncio.sleep(interval_seconds)

    def _transition(
        self,
        current_job: dict[str, Any],
        to_status: JobStatus,
        *,
        last_error: str | None = None,
        extra_fields: dict[str, Any] | None = None,
    ) -> None:
        from_status = current_job.get("status")
        job_id = int(current_job["id"])
        self._db.transition_status(
            job_id=job_id,
            status=to_status,
            last_error=last_error,
            next_attempt_at=None,
            extra_fields=extra_fields,
        )
        self._logger.info(kv_event("job_transition", job_id=job_id, from_status=from_status, to_status=to_status.value))
