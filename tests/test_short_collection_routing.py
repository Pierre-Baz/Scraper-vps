from __future__ import annotations

import logging
from pathlib import Path
from types import SimpleNamespace

from media_pipeline.cdn.bunny_stream_adapter import BunnyStreamAdapter
from media_pipeline.config import BunnyStreamConfig
from media_pipeline.pipeline import PipelineRunner


def _build_runner(short_collection_id: str | None, threshold_seconds: int) -> PipelineRunner:
    cfg = SimpleNamespace(
        cdn=SimpleNamespace(
            adapter="bunny_stream",
            bunny_stream=SimpleNamespace(
                short_collection_id=short_collection_id,
                short_video_max_duration_seconds=threshold_seconds,
            ),
        ),
        workers=SimpleNamespace(max_concurrent_downloads=1, max_concurrent_uploads=1),
    )
    logger = logging.getLogger("short_collection_routing_test")
    logger.handlers.clear()
    logger.addHandler(logging.NullHandler())
    return PipelineRunner(
        cfg=cfg,  # type: ignore[arg-type]
        db=object(),  # type: ignore[arg-type]
        source=object(),  # type: ignore[arg-type]
        processor=object(),  # type: ignore[arg-type]
        cdn_adapter=object(),  # type: ignore[arg-type]
        logger=logger,
    )


def test_build_upload_metadata_routes_short_duration_to_short_collection() -> None:
    runner = _build_runner(short_collection_id="short-videos", threshold_seconds=120)
    metadata = runner._build_upload_metadata(
        {
            "id": 1,
            "telegram_message_id": 44,
            "duration": 90,
            "title": "Short title",
        }
    )

    assert metadata["collection_id_override"] == "short-videos"


def test_build_upload_metadata_routes_long_or_missing_duration_to_no_collection() -> None:
    runner = _build_runner(short_collection_id="short-videos", threshold_seconds=120)

    long_video_metadata = runner._build_upload_metadata(
        {
            "id": 2,
            "telegram_message_id": 45,
            "duration": 121,
            "title": "Long title",
        }
    )
    missing_duration_metadata = runner._build_upload_metadata(
        {
            "id": 3,
            "telegram_message_id": 46,
            "title": "Missing duration",
        }
    )

    assert long_video_metadata["collection_id_override"] is None
    assert missing_duration_metadata["collection_id_override"] is None


class _ResponseStub:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload
        self.content = b"{}"

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, object]:
        return self._payload


class _SessionStub:
    def __init__(self) -> None:
        self.create_payloads: list[dict[str, object]] = []

    def post(self, url: str, *, headers: dict[str, str], json: dict[str, object], timeout: int) -> _ResponseStub:
        self.create_payloads.append(dict(json))
        return _ResponseStub({"guid": "video-guid"})

    def put(self, url: str, *, headers: dict[str, str], data: object, timeout: int) -> _ResponseStub:
        return _ResponseStub({"success": True})

    def close(self) -> None:
        return None


def test_bunny_adapter_collection_override_precedence(tmp_path: Path) -> None:
    cfg = BunnyStreamConfig(
        library_id=595425,
        api_key="secret",
        collection_id="legacy-collection",
        short_collection_id="short-videos",
        short_video_max_duration_seconds=120,
        playback_base_url="https://iframe.mediadelivery.net/embed",
    )
    adapter = BunnyStreamAdapter(cfg)
    session = _SessionStub()
    adapter._session = session  # noqa: SLF001 - intentional test seam

    local_file = tmp_path / "video.mp4"
    local_file.write_bytes(b"video")

    adapter.upload_file(local_file, "media/1/video.mp4", {"title": "short", "collection_id_override": "short-videos"})
    adapter.upload_file(local_file, "media/2/video.mp4", {"title": "normal", "collection_id_override": None})
    adapter.upload_file(local_file, "media/3/video.mp4", {"title": "legacy-default"})

    assert session.create_payloads[0].get("collectionId") == "short-videos"
    assert "collectionId" not in session.create_payloads[1]
    assert session.create_payloads[2].get("collectionId") == "legacy-collection"
