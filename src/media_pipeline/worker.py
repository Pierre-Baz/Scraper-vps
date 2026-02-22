from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import requests

from .admin_sync import AdminSyncClient
from .config import AppConfig
from .db import PipelineDB
from .logging_utils import kv_event
from .pipeline import PipelineRunner
from .telegram.telethon_source import TelethonSource
from .trigger_parser import (
    ParsedTrigger,
    TRIGGER_USAGE,
    TriggerParseError,
    extract_optional_title,
    is_channel_allowed,
    parse_forwarded_trigger,
    parse_trigger_text,
)
from .types import JobStatus
from .utils import parse_sync_command_token


class WorkerService:
    def __init__(
        self,
        *,
        cfg: AppConfig,
        db: PipelineDB,
        runner: PipelineRunner,
        source: TelethonSource,
        logger: logging.Logger,
    ) -> None:
        self._cfg = cfg
        self._db = db
        self._runner = runner
        self._source = source
        self._logger = logger

        self._bot_token = (cfg.telegram_secrets.bot_token or "").strip()
        self._bot_enabled = bool(self._bot_token)
        self._allowed_user_ids = set(cfg.telegram.bot.allowed_user_ids)
        self._bot_session = requests.Session() if self._bot_enabled else None
        self._bot_base_api = f"https://api.telegram.org/bot{self._bot_token}" if self._bot_enabled else ""
        self._admin_sync = AdminSyncClient(logger)

    async def run_forever(self) -> None:
        tasks = [
            asyncio.create_task(self._runner.run_forever(watch_source=False), name="pipeline"),
            asyncio.create_task(self._request_dispatch_loop(), name="request-dispatch"),
        ]
        if self._bot_enabled:
            tasks.append(asyncio.create_task(self._bot_trigger_loop(), name="bot-trigger"))
            tasks.append(asyncio.create_task(self._completion_notice_loop(), name="completion-notice"))
            if not self._allowed_user_ids:
                self._logger.warning(
                    kv_event(
                        "bot_trigger_allowlist_empty",
                        detail="telegram.bot.allowed_user_ids is empty, all trigger messages will be rejected",
                    )
                )
        else:
            self._logger.info(kv_event("bot_trigger_disabled", reason="TELEGRAM_BOT_TOKEN not set"))

        self._logger.info(
            kv_event(
                "worker_started",
                db_path=str(self._db.db_path),
                requests_poll_seconds=self._cfg.workers.request_poll_interval_seconds,
                completion_notify_seconds=self._cfg.workers.completion_notify_interval_seconds,
                download_min_free_bytes=self._cfg.telegram.download_min_free_bytes,
                bot_enabled=self._bot_enabled,
            )
        )

        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._bot_session is not None:
                await asyncio.to_thread(self._bot_session.close)
            await asyncio.to_thread(self._admin_sync.close)

    async def _request_dispatch_loop(self) -> None:
        interval_seconds = self._cfg.workers.request_poll_interval_seconds
        while True:
            try:
                requests_to_process = self._db.get_new_requests(self._cfg.workers.request_batch_size)
                for request_row in requests_to_process:
                    await self._process_request(request_row)
            except Exception as exc:  # noqa: BLE001
                self._logger.exception("request_dispatch_error %s", str(exc))
            await asyncio.sleep(interval_seconds)

    async def _process_request(self, request_row: dict[str, Any]) -> None:
        request_id = int(request_row["id"])
        channel_identifier = str(request_row["channel_identifier"])
        message_id = int(request_row["message_id"])
        title_raw = request_row.get("title")
        title = str(title_raw).strip() if title_raw else None

        if not is_channel_allowed(channel_identifier, self._cfg.telegram.allowed_channels):
            error = f"Channel {channel_identifier} is not in telegram.allowed_channels"
            self._db.mark_request_failed(request_id, error=error)
            self._logger.warning(
                kv_event(
                    "request_refused_channel_not_allowed",
                    request_id=request_id,
                    channel=channel_identifier,
                    message_id=message_id,
                )
            )
            return

        try:
            media = await self._source.resolve_media(
                channel_identifier=channel_identifier,
                message_id=message_id,
                title=title,
            )
            job_id, created = self._db.insert_media_job(media)
            if title:
                existing_job = self._db.get_job(job_id)
                if existing_job and not existing_job.get("title"):
                    self._db.update_job(job_id, {"title": title})

            self._db.mark_request_done(request_id, pipeline_job_id=job_id)
            self._logger.info(
                kv_event(
                    "request_done",
                    request_id=request_id,
                    job_id=job_id,
                    created=created,
                    channel=channel_identifier,
                    message_id=message_id,
                    requested_by=request_row.get("requested_by"),
                )
            )
        except Exception as exc:  # noqa: BLE001
            error = f"{type(exc).__name__}: {str(exc)}"
            self._db.mark_request_failed(request_id, error=error)
            self._logger.error(
                kv_event(
                    "request_failed",
                    request_id=request_id,
                    channel=channel_identifier,
                    message_id=message_id,
                    error=error,
                )
            )

    async def _bot_trigger_loop(self) -> None:
        while True:
            try:
                updates = await asyncio.to_thread(self._poll_bot_updates_sync)
                for update in updates:
                    await self._handle_bot_update(update)
            except Exception as exc:  # noqa: BLE001
                self._logger.exception("bot_trigger_error %s", str(exc))
                await asyncio.sleep(max(1, self._cfg.telegram.polling_interval_seconds))

    def _poll_bot_updates_sync(self) -> list[dict[str, Any]]:
        offset = int(self._db.get_state("trigger_bot_last_update_id", "0") or 0)
        updates = self._bot_api_request(
            "getUpdates",
            {
                "offset": offset + 1,
                "limit": 100,
                "timeout": 20,
                "allowed_updates": json.dumps(["message", "edited_message"]),
            },
            timeout_seconds=30,
        )
        max_seen = offset
        for update in updates:
            update_id = int(update.get("update_id", 0))
            if update_id > max_seen:
                max_seen = update_id
        if max_seen > offset:
            self._db.set_state("trigger_bot_last_update_id", str(max_seen))
        return updates

    async def _handle_bot_update(self, update: dict[str, Any]) -> None:
        message = update.get("message") or update.get("edited_message")
        if not isinstance(message, dict):
            return

        chat = message.get("chat") or {}
        chat_type = str(chat.get("type", "")).lower()
        if chat_type and chat_type != "private":
            return

        user = message.get("from") or {}
        user_id_raw = user.get("id")
        if user_id_raw is None:
            return
        user_id = int(user_id_raw)

        chat_id_raw = chat.get("id")
        message_id_raw = message.get("message_id")
        if chat_id_raw is None or message_id_raw is None:
            return
        chat_id = int(chat_id_raw)
        message_id = int(message_id_raw)

        if user_id not in self._allowed_user_ids:
            await self._send_bot_message(
                chat_id=chat_id,
                text=f"Unauthorized. Your user_id={user_id} is not allowlisted.",
                reply_to_message_id=message_id,
            )
            self._logger.warning(kv_event("trigger_rejected_user", user_id=user_id, chat_id=chat_id))
            return

        text = self._extract_message_text(message)
        if await self._handle_sync_command(
            user_id=user_id,
            chat_id=chat_id,
            message_id=message_id,
            text=text,
        ):
            return

        try:
            parsed = self._parse_trigger_from_message(message, text)
        except TriggerParseError:
            await self._send_bot_message(chat_id=chat_id, text=TRIGGER_USAGE, reply_to_message_id=message_id)
            return

        if not is_channel_allowed(parsed.channel_identifier, self._cfg.telegram.allowed_channels):
            await self._send_bot_message(
                chat_id=chat_id,
                text=f"Refused: channel {parsed.channel_identifier} is not in telegram.allowed_channels.",
                reply_to_message_id=message_id,
            )
            self._logger.warning(
                kv_event(
                    "trigger_rejected_channel",
                    user_id=user_id,
                    channel=parsed.channel_identifier,
                    message_id=parsed.message_id,
                )
            )
            return

        request_id = self._db.insert_request(
            channel_identifier=parsed.channel_identifier,
            message_id=parsed.message_id,
            title=parsed.title,
            requested_by=str(user_id),
            request_chat_id=chat_id,
            request_message_id=message_id,
        )
        self._logger.info(
            kv_event(
                "trigger_queued",
                request_id=request_id,
                user_id=user_id,
                channel=parsed.channel_identifier,
                message_id=parsed.message_id,
            )
        )

        request_state = await self._wait_for_request_processing(request_id=request_id, timeout_seconds=8.0)
        if request_state and request_state.get("status") == "DONE" and request_state.get("pipeline_job_id"):
            title_text = parsed.title or ""
            await self._send_bot_message(
                chat_id=chat_id,
                text=(
                    f"Queued ✅ job_id={request_state['pipeline_job_id']}, "
                    f"channel={parsed.channel_identifier}, message_id={parsed.message_id}, title={title_text}"
                ),
                reply_to_message_id=message_id,
            )
            return

        if request_state and request_state.get("status") == "FAILED":
            await self._send_bot_message(
                chat_id=chat_id,
                text=f"Failed ❌ error={request_state.get('error') or 'unknown'}",
                reply_to_message_id=message_id,
            )
            return

        await self._send_bot_message(
            chat_id=chat_id,
            text=(
                f"Queued ✅ request_id={request_id}, "
                f"channel={parsed.channel_identifier}, message_id={parsed.message_id}"
            ),
            reply_to_message_id=message_id,
        )

    async def _handle_sync_command(
        self,
        *,
        user_id: int,
        chat_id: int,
        message_id: int,
        text: str | None,
    ) -> bool:
        token_or_empty = parse_sync_command_token(text)
        if token_or_empty is None:
            return False

        dedupe_key = f"trigger_bot_last_sync_message_id:{chat_id}"
        last_handled = int(self._db.get_state(dedupe_key, "0") or 0)
        if message_id <= last_handled:
            return True

        token_override = token_or_empty or None
        try:
            triggered = await asyncio.to_thread(
                self._admin_sync.trigger,
                source="trigger-bot",
                message_id=message_id,
                token_override=token_override,
            )
        except Exception as exc:  # noqa: BLE001
            self._logger.exception(
                kv_event(
                    "admin_sync_error",
                    source="trigger-bot",
                    user_id=user_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    error=str(exc),
                )
            )
            await self._send_bot_message(
                chat_id=chat_id,
                text=f"Sync failed: {type(exc).__name__}: {str(exc)}",
                reply_to_message_id=message_id,
            )
            return True

        if triggered:
            self._db.set_state(dedupe_key, str(message_id))
            self._logger.info(
                kv_event(
                    "admin_sync_triggered",
                    source="trigger-bot",
                    user_id=user_id,
                    chat_id=chat_id,
                    message_id=message_id,
                    token_override=bool(token_override),
                )
            )
            await self._send_bot_message(
                chat_id=chat_id,
                text="Sync triggered.",
                reply_to_message_id=message_id,
            )
            return True

        await self._send_bot_message(
            chat_id=chat_id,
            text="Sync skipped: ADMIN_SYNC_URL or token is not configured.",
            reply_to_message_id=message_id,
        )
        return True

    def _parse_trigger_from_message(self, message: dict[str, Any], text: str | None) -> ParsedTrigger:
        forward_chat = message.get("forward_from_chat") or {}
        forwarded = parse_forwarded_trigger(
            forward_chat_id=forward_chat.get("id"),
            forward_chat_username=forward_chat.get("username"),
            forward_message_id=message.get("forward_from_message_id"),
            title=extract_optional_title(text),
        )
        if forwarded is not None:
            return forwarded

        if not text:
            raise TriggerParseError("Missing trigger text")
        return parse_trigger_text(text, default_channel=self._cfg.telegram.channel)

    @staticmethod
    def _extract_message_text(message: dict[str, Any]) -> str | None:
        text = message.get("text")
        if text is None:
            text = message.get("caption")
        if text is None:
            return None
        return str(text)

    async def _wait_for_request_processing(self, *, request_id: int, timeout_seconds: float) -> dict[str, Any] | None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.5, timeout_seconds)
        while loop.time() < deadline:
            request_row = self._db.get_request(request_id)
            if request_row and request_row.get("status") in {"DONE", "FAILED"}:
                return request_row
            await asyncio.sleep(0.4)
        return self._db.get_request(request_id)

    async def _completion_notice_loop(self) -> None:
        while True:
            try:
                pending = self._db.get_requests_pending_completion_notice(limit=50)
                for request_row in pending:
                    await self._maybe_send_completion_notice(request_row)
            except Exception as exc:  # noqa: BLE001
                self._logger.exception("completion_notice_error %s", str(exc))
            await asyncio.sleep(self._cfg.workers.completion_notify_interval_seconds)

    async def _maybe_send_completion_notice(self, request_row: dict[str, Any]) -> None:
        request_id = int(request_row["id"])
        job_id = int(request_row["pipeline_job_id"])
        job = self._db.get_job(job_id)
        if not job:
            self._db.mark_request_completion_notified(request_id)
            return

        job_status = str(job.get("status"))
        if job_status == JobStatus.UPLOADED.value:
            text = (
                f"Uploaded ✅ cdn_key={job.get('cdn_object_key') or ''} "
                f"playback_url={job.get('cdn_url') or ''}"
            )
        elif job_status == JobStatus.FAILED.value:
            text = f"Failed ❌ job_id={job_id} error={job.get('last_error') or 'unknown'}"
        else:
            return

        await self._send_bot_message(
            chat_id=int(request_row["request_chat_id"]),
            text=text,
            reply_to_message_id=int(request_row["request_message_id"]),
        )
        self._db.mark_request_completion_notified(request_id)

    def _bot_api_request(self, method: str, data: dict[str, Any], *, timeout_seconds: int) -> list[dict[str, Any]]:
        if self._bot_session is None:
            return []
        response = self._bot_session.post(f"{self._bot_base_api}/{method}", data=data, timeout=timeout_seconds)
        response.raise_for_status()
        payload = response.json()
        if not payload.get("ok"):
            raise RuntimeError(f"Bot API {method} failed: {payload}")
        result = payload.get("result")
        if isinstance(result, list):
            return result
        return []

    async def _send_bot_message(self, *, chat_id: int, text: str, reply_to_message_id: int | None = None) -> None:
        if self._bot_session is None:
            return
        payload: dict[str, Any] = {"chat_id": chat_id, "text": text}
        if reply_to_message_id:
            payload["reply_to_message_id"] = reply_to_message_id
        await asyncio.to_thread(self._bot_send_message_sync, payload)

    def _bot_send_message_sync(self, payload: dict[str, Any]) -> None:
        if self._bot_session is None:
            return
        response = self._bot_session.post(
            f"{self._bot_base_api}/sendMessage",
            data=payload,
            timeout=30,
        )
        if response.status_code >= 400:
            self._logger.warning(
                kv_event(
                    "bot_send_message_failed",
                    status_code=response.status_code,
                    response=response.text[:500],
                )
            )
