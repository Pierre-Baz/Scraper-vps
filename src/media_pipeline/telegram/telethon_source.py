from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from telethon import TelegramClient
from telethon.tl.types import DocumentAttributeVideo, Message

from ..db import PipelineDB
from ..types import TelegramMedia
from ..utils import is_video_candidate, sanitize_filename, safe_join
from .base import TelegramSource


class TelethonSource(TelegramSource):
    def __init__(
        self,
        *,
        api_id: int,
        api_hash: str,
        session_name: str,
        channel_identifier: str,
        include_documents: bool,
        db: PipelineDB,
        logger: logging.Logger,
    ) -> None:
        self._api_id = api_id
        self._api_hash = api_hash
        self._session_name = session_name
        self._channel_identifier = channel_identifier
        self._include_documents = include_documents
        self._db = db
        self._logger = logger
        self._client: TelegramClient | None = None
        self._entity: Any = None

    async def _ensure_client(self) -> TelegramClient:
        if self._client is None:
            self._client = TelegramClient(self._session_name, self._api_id, self._api_hash)
            await self._client.connect()
            if not await self._client.is_user_authorized():
                raise RuntimeError(
                    "Telethon session is not authorized. Create an authorized session first "
                    "or set TELETHON_SESSION to an existing authorized session file path."
                )
        if self._entity is None:
            self._entity = await self._client.get_entity(self._channel_identifier)
        return self._client

    def _parse_message(self, message: Message) -> TelegramMedia | None:
        if not message or not message.id:
            return None

        file = message.file
        if file is None:
            return None

        mime_type: str | None = getattr(message.document, "mime_type", None) if message.document else None
        include = False
        if message.video:
            include = True
        elif self._include_documents and message.document:
            include = is_video_candidate(mime_type, getattr(file, "name", None))
        if not include:
            return None

        duration: float | None = None
        width: int | None = None
        height: int | None = None
        if message.document and getattr(message.document, "attributes", None):
            for attr in message.document.attributes:
                if isinstance(attr, DocumentAttributeVideo):
                    duration = float(attr.duration) if attr.duration is not None else None
                    width = int(attr.w) if attr.w is not None else None
                    height = int(attr.h) if attr.h is not None else None
                    break

        filename = getattr(file, "name", None)
        if not filename:
            ext = getattr(file, "ext", "") or ""
            filename = f"message_{message.id}{ext}"

        peer_id = getattr(message.peer_id, "channel_id", None)
        chat_id = str(peer_id) if peer_id is not None else str(self._channel_identifier)

        return TelegramMedia(
            message_id=int(message.id),
            chat_id=chat_id,
            file_id=str(getattr(file, "id", "")) or None,
            file_unique_id=str(getattr(file, "unique_id", "")) or None,
            filename=filename,
            file_size=int(getattr(file, "size", 0)) if getattr(file, "size", None) is not None else None,
            duration=duration,
            width=width,
            height=height,
            mime_type=mime_type,
            posted_at=message.date.isoformat(timespec="seconds") if message.date else None,
        )

    async def poll_new_media(self, limit: int | None = None) -> list[TelegramMedia]:
        client = await self._ensure_client()
        last_message = int(self._db.get_state("user_last_message_id", "0") or 0)
        messages = await client.get_messages(
            self._entity,
            limit=limit or 100,
            min_id=last_message,
        )
        parsed = [self._parse_message(msg) for msg in messages]
        media = [m for m in parsed if m is not None]
        media.sort(key=lambda item: item.message_id)
        if media:
            self._db.set_state("user_last_message_id", str(media[-1].message_id))
        return media

    async def backfill(self, limit: int) -> list[TelegramMedia]:
        client = await self._ensure_client()
        messages = await client.get_messages(self._entity, limit=max(1, limit))
        parsed = [self._parse_message(msg) for msg in messages]
        media = [m for m in parsed if m is not None]
        media.sort(key=lambda item: item.message_id)
        return media

    async def download_media(self, job: dict[str, Any], destination_dir: Path) -> Path:
        destination_dir.mkdir(parents=True, exist_ok=True)
        client = await self._ensure_client()
        message_id = int(job["telegram_message_id"])
        message = await client.get_messages(self._entity, ids=message_id)
        if message is None:
            raise RuntimeError(f"Telegram message {message_id} not found during download")

        preferred = job.get("original_filename")
        if not preferred and getattr(message, "file", None):
            preferred = getattr(message.file, "name", None)
        safe_name = sanitize_filename(preferred, fallback=f"{message_id}.bin")
        target = safe_join(destination_dir, f"{message_id}_{safe_name}")
        output = await client.download_media(message, file=str(target))
        if not output:
            raise RuntimeError(f"Failed to download media for Telegram message {message_id}")
        output_path = Path(output).resolve()
        return output_path

    async def close(self) -> None:
        if self._client is not None:
            await self._client.disconnect()

