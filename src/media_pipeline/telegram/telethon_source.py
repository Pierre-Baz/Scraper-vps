from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
from dataclasses import asdict
from pathlib import Path
from typing import Any, Awaitable, Callable

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import DocumentAttributeVideo, Message

from ..admin_sync import AdminSyncClient
from ..db import PipelineDB
from ..logging_utils import kv_event
from ..trigger_parser import normalize_channel_identifier
from ..types import TelegramMedia
from ..utils import is_sync_command, is_video_candidate, parse_title_command, sanitize_filename, safe_join
from .base import TelegramSource


class TelethonSource(TelegramSource):
    def __init__(
        self,
        *,
        api_id: int,
        api_hash: str,
        session_name: str,
        session_string: str | None,
        channel_identifier: str,
        include_documents: bool,
        download_min_free_bytes: int,
        db: PipelineDB,
        logger: logging.Logger,
    ) -> None:
        self._api_id = api_id
        self._api_hash = api_hash
        self._session_name = session_name
        self._session_string = str(session_string).strip() if session_string else None
        self._channel_identifier = normalize_channel_identifier(channel_identifier.strip())
        self._include_documents = include_documents
        self._download_min_free_bytes = max(0, int(download_min_free_bytes))
        self._db = db
        self._logger = logger
        self._client: TelegramClient | None = None
        self._default_entity: Any = None
        self._entity_cache: dict[str, Any] = {}
        self._max_client_retries = 4
        self._pending_title_media: list[TelegramMedia] = self._load_pending_title_media()
        self._admin_sync = AdminSyncClient(logger)

    async def _ensure_client(self) -> TelegramClient:
        if self._client is None:
            if self._session_string:
                self._client = TelegramClient(StringSession(self._session_string), self._api_id, self._api_hash)
            else:
                session_path = Path(self._session_name)
                if str(session_path.parent) not in {"", "."}:
                    session_path.parent.mkdir(parents=True, exist_ok=True)
                self._client = TelegramClient(str(session_path), self._api_id, self._api_hash)
            await self._client.connect()
            if not await self._client.is_user_authorized():
                raise RuntimeError(
                    "Telethon session is not authorized. Create an authorized session first "
                    "or set TELETHON_SESSION/TELETHON_SESSION_STRING to a valid authorized session."
                )
        return await self._ensure_connected()

    async def _ensure_connected(self, *, force_reconnect: bool = False) -> TelegramClient:
        client = self._client
        if client is None:
            raise RuntimeError("Telethon client was not initialized")

        if force_reconnect:
            self._clear_entity_cache()
            try:
                if client.is_connected():
                    await client.disconnect()
            except Exception:  # noqa: BLE001
                pass

        if not client.is_connected():
            await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError(
                "Telethon session is not authorized. Create an authorized session first "
                "or set TELETHON_SESSION/TELETHON_SESSION_STRING to a valid authorized session."
            )
        return client

    async def _run_with_reconnect(
        self,
        *,
        operation: str,
        call: Callable[[TelegramClient], Awaitable[Any]],
    ) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, self._max_client_retries + 1):
            force_reconnect = attempt > 1
            client = await self._ensure_connected(force_reconnect=force_reconnect)
            try:
                return await call(client)
            except Exception as exc:  # noqa: BLE001
                if not self._is_disconnect_error(exc) or attempt >= self._max_client_retries:
                    raise
                last_exc = exc
                backoff_seconds = min(2 ** (attempt - 1), 8)
                self._logger.warning(
                    kv_event(
                        "telethon_reconnect_retry",
                        operation=operation,
                        attempt=attempt,
                        backoff_seconds=backoff_seconds,
                        error=str(exc),
                    )
                )
                self._clear_entity_cache()
                await asyncio.sleep(backoff_seconds)
        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"Unexpected reconnect failure during {operation}")

    @staticmethod
    def _is_disconnect_error(exc: Exception) -> bool:
        if isinstance(exc, ConnectionError):
            return True
        message = str(exc).lower()
        return "disconnected" in message or "not connected" in message

    def _clear_entity_cache(self) -> None:
        self._entity_cache.clear()
        self._default_entity = None

    async def _resolve_entity(self, channel_identifier: str | None = None) -> Any:
        ident = normalize_channel_identifier(str(channel_identifier or self._channel_identifier).strip())
        if not ident:
            raise ValueError("Channel identifier is empty")
        if ident in self._entity_cache:
            return self._entity_cache[ident]

        await self._ensure_client()
        try:
            entity = await self._run_with_reconnect(
                operation="get_entity",
                call=lambda client: client.get_entity(ident),
            )
            self._entity_cache[ident] = entity
            if ident == self._channel_identifier:
                self._default_entity = entity
            return entity
        except Exception:
            target_candidates = {ident.lower()}
            if ident.startswith("@"):
                target_candidates.add(ident[1:].lower())
            if ident.startswith("-100") and len(ident) > 4:
                target_candidates.add(ident[4:].lower())
            matched: Any = None

            async def resolve_from_dialogs(client: TelegramClient) -> Any:
                async for dialog in client.iter_dialogs():
                    if not dialog.is_channel:
                        continue
                    entity_id = getattr(dialog.entity, "id", None)
                    if entity_id is None:
                        continue
                    entity_id_str = str(entity_id)
                    candidates = {entity_id_str.lower(), f"-100{entity_id_str}".lower()}
                    username = getattr(dialog.entity, "username", None)
                    if username:
                        candidates.update({str(username).lower(), f"@{str(username).lower()}"})
                    if target_candidates.intersection(candidates):
                        return dialog.entity
                return None

            matched = await self._run_with_reconnect(
                operation="resolve_entity_iter_dialogs",
                call=resolve_from_dialogs,
            )

            if matched is None:
                raise ValueError(
                    f'Cannot resolve channel "{ident}". '
                    "Use a channel @username, or ensure your account is a member of the channel."
                )
            self._entity_cache[ident] = matched
            if ident == self._channel_identifier:
                self._default_entity = matched
            return matched

    def _parse_message(self, message: Message, *, channel_identifier: str | None = None) -> TelegramMedia | None:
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
        if peer_id is not None:
            chat_id = f"-100{peer_id}"
        else:
            chat_id = normalize_channel_identifier(str(channel_identifier or self._channel_identifier))

        return TelegramMedia(
            message_id=int(message.id),
            chat_id=chat_id,
            file_id=str(getattr(file, "id", "")) or None,
            file_unique_id=str(getattr(file, "unique_id", "")) or None,
            title=None,
            filename=filename,
            file_size=int(getattr(file, "size", 0)) if getattr(file, "size", None) is not None else None,
            duration=duration,
            width=width,
            height=height,
            mime_type=mime_type,
            posted_at=message.date.isoformat(timespec="seconds") if message.date else None,
        )

    def _extract_title_from_message(self, message: Message) -> str | None:
        text = getattr(message, "raw_text", None)
        if text is None:
            text = getattr(message, "message", None)
        return parse_title_command(str(text) if text is not None else None)

    def _extract_text_from_message(self, message: Message) -> str | None:
        text = getattr(message, "raw_text", None)
        if text is None:
            text = getattr(message, "message", None)
        if text is None:
            return None
        return str(text)

    async def _try_trigger_sync(self, *, message_id: int, text: str | None) -> None:
        if not is_sync_command(text):
            return
        state_key = "user_last_sync_message_id"
        last_handled = int(self._db.get_state(state_key, "0") or 0)
        if message_id <= last_handled:
            return
        try:
            triggered = await asyncio.to_thread(
                self._admin_sync.trigger,
                source="user",
                message_id=message_id,
            )
            if triggered:
                self._db.set_state(state_key, str(message_id))
        except Exception as exc:  # noqa: BLE001
            self._logger.exception("admin_sync_error source=user message_id=%s error=%s", message_id, str(exc))

    async def poll_new_media(self, limit: int | None = None) -> list[TelegramMedia]:
        await self._ensure_client()
        entity = await self._resolve_entity(self._channel_identifier)
        last_seen_message_id = int(self._db.get_state("user_last_message_id", "0") or 0)
        fetched_messages = await self._run_with_reconnect(
            operation="poll_get_messages",
            call=lambda client: client.get_messages(
                entity,
                limit=limit or 100,
                min_id=last_seen_message_id,
            ),
        )
        ordered_messages = sorted(fetched_messages, key=lambda msg: int(msg.id) if msg and msg.id else 0)
        matched_media: list[TelegramMedia] = []
        max_seen = last_seen_message_id

        for message in ordered_messages:
            if not message or not message.id:
                continue
            if int(message.id) > max_seen:
                max_seen = int(message.id)

            media = self._parse_message(message)
            if media:
                self._pending_title_media.append(media)

            text = self._extract_text_from_message(message)
            await self._try_trigger_sync(message_id=int(message.id), text=text)
            title = parse_title_command(text)
            if title and self._pending_title_media:
                pending = self._pending_title_media.pop(0)
                pending.title = title
                matched_media.append(pending)

        if max_seen > last_seen_message_id:
            self._db.set_state("user_last_message_id", str(max_seen))
        self._save_pending_title_media()
        return matched_media

    async def backfill(self, limit: int) -> list[TelegramMedia]:
        await self._ensure_client()
        entity = await self._resolve_entity(self._channel_identifier)
        messages = await self._run_with_reconnect(
            operation="backfill_get_messages",
            call=lambda client: client.get_messages(entity, limit=max(1, limit)),
        )
        ordered_messages = sorted(messages, key=lambda msg: int(msg.id) if msg and msg.id else 0)
        pending_media: list[TelegramMedia] = []
        matched_media: list[TelegramMedia] = []

        for message in ordered_messages:
            media = self._parse_message(message)
            if media:
                pending_media.append(media)
            title = self._extract_title_from_message(message)
            if title and pending_media:
                pending = pending_media.pop(0)
                pending.title = title
                matched_media.append(pending)
        return matched_media

    async def download_media(self, job: dict[str, Any], destination_dir: Path) -> Path:
        destination_dir.mkdir(parents=True, exist_ok=True)
        await self._ensure_client()
        channel_identifier = str(job.get("telegram_chat_id") or self._channel_identifier).strip()
        entity = await self._resolve_entity(channel_identifier)
        message_id = int(job["telegram_message_id"])
        message = await self._run_with_reconnect(
            operation="download_get_message",
            call=lambda client: client.get_messages(entity, ids=message_id),
        )
        if message is None:
            raise RuntimeError(
                f"Telegram message {message_id} not found during download for channel {channel_identifier}"
            )

        expected_size = None
        if getattr(message, "file", None) is not None and getattr(message.file, "size", None) is not None:
            expected_size = int(message.file.size)
        elif job.get("file_size") is not None:
            expected_size = int(job["file_size"])
        self._assert_disk_space(destination_dir, expected_size)

        preferred = job.get("original_filename")
        if not preferred and getattr(message, "file", None):
            preferred = getattr(message.file, "name", None)
        safe_name = sanitize_filename(preferred, fallback=f"{message_id}.bin")
        target = safe_join(destination_dir, f"{message_id}_{safe_name}")
        temp_target = safe_join(destination_dir, f"{target.name}.part")
        if temp_target.exists():
            temp_target.unlink()

        try:
            output = await self._run_with_reconnect(
                operation="download_media",
                call=lambda client: client.download_media(message, file=str(temp_target)),
            )
            if not output:
                raise RuntimeError(f"Failed to download media for Telegram message {message_id}")

            downloaded_path = Path(output).resolve()
            if not downloaded_path.exists():
                raise RuntimeError(f"Temporary download file was not created: {downloaded_path}")
            os.replace(str(downloaded_path), str(target))
            return target.resolve()
        except Exception:
            if temp_target.exists():
                temp_target.unlink()
            raise

    async def resolve_media(
        self,
        *,
        channel_identifier: str,
        message_id: int,
        title: str | None = None,
    ) -> TelegramMedia:
        await self._ensure_client()
        entity = await self._resolve_entity(channel_identifier)
        message = await self._run_with_reconnect(
            operation="resolve_media_get_message",
            call=lambda client: client.get_messages(entity, ids=int(message_id)),
        )
        if message is None:
            raise RuntimeError(f"Telegram message {message_id} was not found in {channel_identifier}")

        media = self._parse_message(message, channel_identifier=channel_identifier)
        if media is None:
            raise RuntimeError(f"Telegram message {message_id} in {channel_identifier} does not contain a supported video")
        if title:
            media.title = title.strip() or None
        return media

    async def resolve_channel_entity(self, channel_identifier: str | None = None) -> dict[str, str | None]:
        entity = await self._resolve_entity(channel_identifier or self._channel_identifier)
        username = getattr(entity, "username", None)
        entity_id = getattr(entity, "id", None)
        return {
            "id": str(entity_id) if entity_id is not None else None,
            "username": f"@{username}" if username else None,
        }

    async def close(self) -> None:
        if self._client is not None:
            await self._client.disconnect()
        await asyncio.to_thread(self._admin_sync.close)

    def _load_pending_title_media(self) -> list[TelegramMedia]:
        payload = self._db.get_state("user_pending_title_media", "[]") or "[]"
        try:
            raw_items = json.loads(payload)
        except json.JSONDecodeError:
            self._logger.warning("user_pending_title_media state was invalid JSON and has been reset.")
            return []
        if not isinstance(raw_items, list):
            return []
        restored: list[TelegramMedia] = []
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            try:
                restored.append(TelegramMedia(**item))
            except TypeError:
                continue
        return restored

    def _save_pending_title_media(self) -> None:
        serialized = [asdict(media) for media in self._pending_title_media]
        self._db.set_state("user_pending_title_media", json.dumps(serialized, separators=(",", ":")))

    def _assert_disk_space(self, destination_dir: Path, expected_size_bytes: int | None) -> None:
        if self._download_min_free_bytes <= 0:
            return

        usage = shutil.disk_usage(destination_dir)
        expected = max(0, int(expected_size_bytes or 0))
        required_free = self._download_min_free_bytes + expected
        if usage.free >= required_free:
            return

        raise RuntimeError(
            "Insufficient free disk space for Telegram download. "
            f"path={destination_dir} free_bytes={usage.free} required_free_bytes={required_free} "
            f"(configured_min_free_bytes={self._download_min_free_bytes}, expected_download_bytes={expected})"
        )
