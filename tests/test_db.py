from __future__ import annotations

from pathlib import Path

from media_pipeline.db import PipelineDB
from media_pipeline.types import JobStatus, TelegramMedia


def _media(message_id: int) -> TelegramMedia:
    return TelegramMedia(
        message_id=message_id,
        chat_id="12345",
        file_id=f"file_{message_id}",
        file_unique_id=f"unique_{message_id}",
        title="sample title",
        filename=f"video_{message_id}.mp4",
        file_size=123,
        duration=10.5,
        width=1920,
        height=1080,
        mime_type="video/mp4",
        posted_at=None,
    )


def test_insert_is_deduped_by_message_id(tmp_path: Path) -> None:
    db = PipelineDB("mongomock://localhost", f"test_{tmp_path.name}_dedupe")
    db.init_schema()
    try:
        job_1, created_1 = db.insert_media_job(_media(100))
        job_2, created_2 = db.insert_media_job(_media(100))
        assert created_1 is True
        assert created_2 is False
        assert job_1 == job_2
    finally:
        db.close()


def test_schedule_retry_moves_to_failed_after_limit(tmp_path: Path) -> None:
    db = PipelineDB("mongomock://localhost", f"test_{tmp_path.name}_retry")
    db.init_schema()
    try:
        job_id, _ = db.insert_media_job(_media(200))
        status_1, retries_1, _ = db.schedule_retry(
            job_id=job_id,
            retry_status=JobStatus.NEW,
            error_message="temporary",
            max_retries=1,
            base_seconds=1,
            max_seconds=5,
        )
        status_2, retries_2, _ = db.schedule_retry(
            job_id=job_id,
            retry_status=JobStatus.NEW,
            error_message="again",
            max_retries=1,
            base_seconds=1,
            max_seconds=5,
        )
        assert status_1 == JobStatus.NEW
        assert retries_1 == 1
        assert status_2 == JobStatus.FAILED
        assert retries_2 == 2
    finally:
        db.close()


def test_request_lifecycle(tmp_path: Path) -> None:
    db = PipelineDB("mongomock://localhost", f"test_{tmp_path.name}_request")
    db.init_schema()
    try:
        request_id = db.insert_request(
            channel_identifier="-1001234567890",
            message_id=44,
            title="Title",
            requested_by="api",
        )
        queued = db.get_request(request_id)
        assert queued is not None
        assert queued["status"] == "NEW"

        db.mark_request_done(request_id, pipeline_job_id=10)
        done = db.get_request(request_id)
        assert done is not None
        assert done["status"] == "DONE"
        assert done["pipeline_job_id"] == 10

        request_id_2 = db.insert_request(
            channel_identifier="-1001234567890",
            message_id=45,
            title=None,
            requested_by="api",
        )
        db.mark_request_failed(request_id_2, error="bad")
        failed = db.get_request(request_id_2)
        assert failed is not None
        assert failed["status"] == "FAILED"
        assert failed["error"] == "bad"
    finally:
        db.close()
