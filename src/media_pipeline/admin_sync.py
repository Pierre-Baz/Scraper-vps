from __future__ import annotations

import os
from typing import Any

import requests

from .logging_utils import kv_event


class AdminSyncClient:
    def __init__(self, logger: Any) -> None:
        self._logger = logger
        self._url = (os.getenv("ADMIN_SYNC_URL", "") or "").strip()
        self._token = (os.getenv("ADMIN_SYNC_TOKEN", "") or "").strip()
        self._header_name = (os.getenv("ADMIN_SYNC_HEADER", "x-admin-token") or "x-admin-token").strip()
        timeout_raw = (os.getenv("ADMIN_SYNC_TIMEOUT_SECONDS", "30") or "30").strip()
        try:
            self._timeout_seconds = max(1, int(timeout_raw))
        except ValueError:
            self._timeout_seconds = 30
        self._session = requests.Session()

    def is_configured(self, *, token_override: str | None = None) -> bool:
        token = (token_override or "").strip() or self._token
        return bool(self._url and token)

    def trigger(self, *, source: str, message_id: int, token_override: str | None = None) -> bool:
        token = (token_override or "").strip() or self._token
        if not self._url or not token:
            self._logger.warning(
                kv_event(
                    "admin_sync_skipped_not_configured",
                    source=source,
                    message_id=message_id,
                    url_configured=bool(self._url),
                    token_configured=bool(token),
                )
            )
            return False

        response = self._session.post(
            self._url,
            headers={self._header_name: token},
            timeout=self._timeout_seconds,
        )
        response.raise_for_status()
        self._logger.info(
            kv_event(
                "admin_sync_triggered",
                source=source,
                message_id=message_id,
                status_code=response.status_code,
            )
        )
        return True

    def close(self) -> None:
        self._session.close()
