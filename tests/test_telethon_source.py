from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
import logging

import pytest

from media_pipeline.db import PipelineDB
from media_pipeline.telegram.telethon_source import TelethonSource


class _ReconnectClient:
    def __init__(self) -> None:
        self._connected = True
        self.get_entity_calls = 0
        self.connect_calls = 0
        self.disconnect_calls = 0

    def is_connected(self) -> bool:
        return self._connected

    async def connect(self) -> None:
        self.connect_calls += 1
        self._connected = True

    async def disconnect(self) -> None:
        self.disconnect_calls += 1
        self._connected = False

    async def is_user_authorized(self) -> bool:
        return True

    async def get_entity(self, ident: str) -> object:
        self.get_entity_calls += 1
        if self.get_entity_calls == 1:
            raise ConnectionError("Cannot send requests while disconnected")
        return SimpleNamespace(id=1854785121, username="MyChannel_123")

    async def iter_dialogs(self):  # pragma: no cover - only here for interface completeness
        if False:
            yield None


class _DownloadClient:
    def __init__(self) -> None:
        self._connected = True
        self.download_calls = 0

    def is_connected(self) -> bool:
        return self._connected

    async def connect(self) -> None:
        self._connected = True

    async def disconnect(self) -> None:
        self._connected = False

    async def is_user_authorized(self) -> bool:
        return True

    async def get_entity(self, ident: str) -> object:
        return SimpleNamespace(id=1854785121, username="mychannel")

    async def get_messages(self, entity: object, ids: int) -> object:
        return SimpleNamespace(
            id=ids,
            file=SimpleNamespace(size=4, name="clip.mp4"),
        )

    async def download_media(self, message: object, file: str) -> str:
        self.download_calls += 1
        Path(file).write_bytes(b"data")
        return file

    async def iter_dialogs(self):  # pragma: no cover - only here for interface completeness
        if False:
            yield None


def _build_source(tmp_path: Path, *, min_free_bytes: int = 0) -> tuple[TelethonSource, PipelineDB]:
    db = PipelineDB("mongomock://localhost", f"test_{tmp_path.name}_telethon")
    db.init_schema()
    logger = logging.getLogger("telethon_source_test")
    logger.handlers.clear()
    logger.addHandler(logging.NullHandler())
    source = TelethonSource(
        api_id=1234,
        api_hash="hash",
        session_name="dummy_session",
        channel_identifier="@mychannel",
        include_documents=True,
        download_min_free_bytes=min_free_bytes,
        db=db,
        logger=logger,
    )
    return source, db


def test_resolve_channel_entity_retries_after_disconnect(tmp_path: Path) -> None:
    source, db = _build_source(tmp_path)
    try:
        fake_client = _ReconnectClient()
        source._client = fake_client  # noqa: SLF001 - intentional test seam

        resolved = asyncio.run(source.resolve_channel_entity("https://t.me/MyChannel_123/77"))
        assert resolved["id"] == "1854785121"
        assert (resolved["username"] or "").lower() == "@mychannel_123"
        assert fake_client.get_entity_calls == 2
    finally:
        db.close()


def test_download_media_uses_temp_then_atomic_rename(tmp_path: Path) -> None:
    source, db = _build_source(tmp_path)
    try:
        fake_client = _DownloadClient()
        source._client = fake_client  # noqa: SLF001 - intentional test seam

        output = asyncio.run(
            source.download_media(
                {
                    "telegram_chat_id": "-1001854785121",
                    "telegram_message_id": 44,
                    "original_filename": "clip.mp4",
                },
                tmp_path,
            )
        )
        assert output.exists()
        assert output.read_bytes() == b"data"
        assert not output.with_name(f"{output.name}.part").exists()
        assert fake_client.download_calls == 1
    finally:
        db.close()


def test_download_media_fails_fast_when_disk_threshold_is_not_met(tmp_path: Path) -> None:
    source, db = _build_source(tmp_path, min_free_bytes=10**18)
    try:
        source._client = _DownloadClient()  # noqa: SLF001 - intentional test seam
        with pytest.raises(RuntimeError, match="Insufficient free disk space"):
            asyncio.run(
                source.download_media(
                    {
                        "telegram_chat_id": "-1001854785121",
                        "telegram_message_id": 44,
                        "original_filename": "clip.mp4",
                    },
                    tmp_path,
                )
            )
    finally:
        db.close()
