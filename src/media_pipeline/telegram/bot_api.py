from __future__ import annotations

import asyncio
from dataclasses import asdict
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from ..admin_sync import AdminSyncClient
from ..db import PipelineDB
from ..types import TelegramMedia
from ..utils import is_sync_command, is_video_candidate, parse_title_command, sanitize_filename, safe_join
from .base import TelegramSource


class BotApiSource(TelegramSource):
    def __init__(
        self,
        *,
        bot_token: str,
        channel_identifier: str,
        include_documents: bool,
        allowed_updates: list[str],
        db: PipelineDB,
        logger: logging.Logger,
    ) -> None:
        self._bot_token = bot_token
        self._channel_identifier = channel_identifier.strip()
        self._include_documents = include_documents
        self._allowed_updates = allowed_updates
        self._db = db
        self._logger = logger
        self._session = requests.Session()
        self._base_api = f"https://api.telegram.org/bot{bot_token}"
        self._base_file = f"https://api.telegram.org/file/bot{bot_token}"
        self._pending_title_media: list[TelegramMedia] = self._load_pending_title_media()
        self._admin_sync = AdminSyncClient(logger)

    def _request_api(self, method: str, *, params: dict[str, Any]) -> Any:
        endpoint = f"{self._base_api}/{method}"
        response = self._session.post(endpoint, data=params, timeout=60)
        response.raise_for_status()
        payload = response.json()
        if not payload.get("ok", False):
            raise RuntimeError(f"Bot API error for {method}: {payload}")
        return payload.get("result")

    def _matches_channel(self, chat: dict[str, Any]) -> bool:
        configured = self._channel_identifier
        if not configured:
            return True
        chat_id = str(chat.get("id", "")).strip()
        username = str(chat.get("username", "")).strip()
        configured_lower = configured.lower()
        if configured == chat_id:
            return True
        if username and configured_lower in {username.lower(), f"@{username.lower()}"}:
            return True
        return False

    def _extract_media_from_message(self, message: dict[str, Any]) -> TelegramMedia | None:
        chat = message.get("chat") or {}
        payload: dict[str, Any] | None = None
        mime_type: str | None = None
        duration: float | None = None
        width: int | None = None
        height: int | None = None

        if "video" in message:
            payload = message["video"]
            mime_type = payload.get("mime_type")
            duration = float(payload["duration"]) if payload.get("duration") is not None else None
            width = int(payload["width"]) if payload.get("width") is not None else None
            height = int(payload["height"]) if payload.get("height") is not None else None
        elif self._include_documents and "document" in message:
            document = message["document"]
            if is_video_candidate(document.get("mime_type"), document.get("file_name")):
                payload = document
                mime_type = document.get("mime_type")
        if not payload:
            return None

        unix_date = message.get("date")
        posted_at = None
        if unix_date is not None:
            posted_at = datetime.fromtimestamp(int(unix_date), tz=timezone.utc).isoformat(timespec="seconds")

        return TelegramMedia(
            message_id=int(message["message_id"]),
            chat_id=str(chat.get("id", "")),
            file_id=payload.get("file_id"),
            file_unique_id=payload.get("file_unique_id"),
            title=None,
            filename=payload.get("file_name"),
            file_size=int(payload["file_size"]) if payload.get("file_size") is not None else None,
            duration=duration,
            width=width,
            height=height,
            mime_type=mime_type,
            posted_at=posted_at,
        )

    def _extract_title_from_message(self, message: dict[str, Any]) -> str | None:
        text = message.get("text")
        if text is None:
            text = message.get("caption")
        return parse_title_command(str(text) if text is not None else None)

    def _extract_text(self, message: dict[str, Any]) -> str | None:
        text = message.get("text")
        if text is None:
            text = message.get("caption")
        if text is None:
            return None
        return str(text)

    def _try_trigger_sync(self, *, message_id: int, text: str | None) -> None:
        if not is_sync_command(text):
            return
        state_key = "bot_last_sync_message_id"
        last_handled = int(self._db.get_state(state_key, "0") or 0)
        if message_id <= last_handled:
            return
        try:
            triggered = self._admin_sync.trigger(source="bot", message_id=message_id)
            if triggered:
                self._db.set_state(state_key, str(message_id))
        except Exception as exc:  # noqa: BLE001
            self._logger.exception("admin_sync_error source=bot message_id=%s error=%s", message_id, str(exc))

    def _poll_sync(self, limit: int) -> list[TelegramMedia]:
        offset_raw = self._db.get_state("bot_last_update_id", "0")
        offset = int(offset_raw or 0)
        params: dict[str, Any] = {
            "timeout": 0,
            "limit": max(1, min(limit, 100)),
            "allowed_updates": json.dumps(
                self._allowed_updates if self._allowed_updates else ["channel_post", "edited_channel_post"]
            ),
            "offset": offset + 1,
        }
        updates = self._request_api("getUpdates", params=params)
        latest_update = offset
        media_messages: list[TelegramMedia] = []
        for update in updates:
            update_id = int(update.get("update_id", 0))
            if update_id > latest_update:
                latest_update = update_id
            message = update.get("channel_post") or update.get("edited_channel_post")
            if not message:
                continue
            chat = message.get("chat") or {}
            if not self._matches_channel(chat):
                continue

            media = self._extract_media_from_message(message)
            if media:
                self._pending_title_media.append(media)

            text = self._extract_text(message)
            self._try_trigger_sync(message_id=int(message.get("message_id", 0) or 0), text=text)

            title = parse_title_command(text)
            if title and self._pending_title_media:
                pending = self._pending_title_media.pop(0)
                pending.title = title
                media_messages.append(pending)

        if latest_update != offset:
            self._db.set_state("bot_last_update_id", str(latest_update))
        self._save_pending_title_media()
        media_messages.sort(key=lambda item: item.message_id)
        return media_messages

    def _load_pending_title_media(self) -> list[TelegramMedia]:
        payload = self._db.get_state("bot_pending_title_media", "[]") or "[]"
        try:
            raw_items = json.loads(payload)
        except json.JSONDecodeError:
            self._logger.warning("bot_pending_title_media state was invalid JSON and has been reset.")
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
        self._db.set_state("bot_pending_title_media", json.dumps(serialized, separators=(",", ":")))

    async def poll_new_media(self, limit: int | None = None) -> list[TelegramMedia]:
        batch_size = limit or 100
        return await asyncio.to_thread(self._poll_sync, batch_size)

    async def backfill(self, limit: int) -> list[TelegramMedia]:
        self._logger.warning(
            "Bot API mode backfill only sees updates still available via getUpdates queue (not full channel history)."
        )
        return await self.poll_new_media(limit=limit)

    def _download_sync(self, job: dict[str, Any], destination_dir: Path) -> Path:
        file_id = job.get("telegram_file_id")
        if not file_id:
            raise ValueError(f"Missing telegram_file_id for job {job.get('id')}")

        file_info = self._request_api("getFile", params={"file_id": file_id})
        file_path = file_info.get("file_path")
        if not file_path:
            raise RuntimeError(f"Bot API getFile returned no file_path for file_id={file_id}")

        preferred = job.get("original_filename") or Path(file_path).name
        safe_name = sanitize_filename(str(preferred), fallback=f"{job['telegram_message_id']}.bin")
        local_name = f"{job['telegram_message_id']}_{safe_name}"
        target_path = safe_join(destination_dir, local_name)

        download_url = f"{self._base_file}/{file_path}"
        with self._session.get(download_url, stream=True, timeout=120) as response:
            response.raise_for_status()
            with target_path.open("wb") as handle:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        handle.write(chunk)
        return target_path

    async def download_media(self, job: dict[str, Any], destination_dir: Path) -> Path:
        destination_dir.mkdir(parents=True, exist_ok=True)
        return await asyncio.to_thread(self._download_sync, job, destination_dir)

    async def close(self) -> None:
        await asyncio.to_thread(self._session.close)
        await asyncio.to_thread(self._admin_sync.close)
