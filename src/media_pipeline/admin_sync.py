from __future__ import annotations

import os
import time
from typing import Any

import requests

from .logging_utils import kv_event


class AdminSyncClient:
    def __init__(self, logger: Any) -> None:
        self._logger = logger
        self._url = (os.getenv("ADMIN_SYNC_URL", "") or "").strip()
        self._token = (os.getenv("ADMIN_SYNC_TOKEN", "") or "").strip()
        self._header_name = (os.getenv("ADMIN_SYNC_HEADER", "x-admin-token") or "x-admin-token").strip()
        timeout_raw = (os.getenv("ADMIN_SYNC_TIMEOUT_SECONDS", "300") or "300").strip()
        connect_timeout_raw = (os.getenv("ADMIN_SYNC_CONNECT_TIMEOUT_SECONDS", "10") or "10").strip()
        retries_raw = (os.getenv("ADMIN_SYNC_RETRIES", "2") or "2").strip()
        retry_backoff_raw = (os.getenv("ADMIN_SYNC_RETRY_BACKOFF_SECONDS", "2") or "2").strip()
        configured_timeout_seconds: int | None = None
        try:
            configured_timeout_seconds = int(timeout_raw)
            self._timeout_seconds = max(300, configured_timeout_seconds)
        except ValueError:
            self._timeout_seconds = 300
        try:
            self._connect_timeout_seconds = max(1, int(connect_timeout_raw))
        except ValueError:
            self._connect_timeout_seconds = 10
        try:
            self._retries = max(0, int(retries_raw))
        except ValueError:
            self._retries = 2
        try:
            self._retry_backoff_seconds = max(0.0, float(retry_backoff_raw))
        except ValueError:
            self._retry_backoff_seconds = 2.0
        if configured_timeout_seconds is not None and configured_timeout_seconds < self._timeout_seconds:
            self._logger.warning(
                kv_event(
                    "admin_sync_timeout_adjusted",
                    configured_seconds=configured_timeout_seconds,
                    effective_seconds=self._timeout_seconds,
                )
            )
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

        max_attempts = self._retries + 1
        for attempt in range(1, max_attempts + 1):
            try:
                response = self._session.post(
                    self._url,
                    headers={self._header_name: token},
                    timeout=(self._connect_timeout_seconds, self._timeout_seconds),
                )
                response.raise_for_status()
                self._logger.info(
                    kv_event(
                        "admin_sync_triggered",
                        source=source,
                        message_id=message_id,
                        status_code=response.status_code,
                        attempt=attempt,
                        max_attempts=max_attempts,
                    )
                )
                return True
            except requests.RequestException as exc:
                if attempt >= max_attempts or not self._should_retry(exc):
                    raise
                self._logger.warning(
                    kv_event(
                        "admin_sync_retrying",
                        source=source,
                        message_id=message_id,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        error=f"{type(exc).__name__}: {str(exc)}",
                    )
                )
                if self._retry_backoff_seconds > 0:
                    time.sleep(self._retry_backoff_seconds * attempt)
        return False

    @staticmethod
    def _should_retry(exc: requests.RequestException) -> bool:
        if isinstance(exc, (requests.Timeout, requests.ConnectionError)):
            return True
        if isinstance(exc, requests.HTTPError):
            status_code = getattr(exc.response, "status_code", None)
            return bool(status_code and (status_code >= 500 or status_code == 429))
        return False

    def close(self) -> None:
        self._session.close()
