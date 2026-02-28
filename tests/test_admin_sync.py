from __future__ import annotations

import logging
from typing import Any

import pytest
import requests

from media_pipeline.admin_sync import AdminSyncClient


class _Response:
    def __init__(self, status_code: int = 204) -> None:
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}", response=self)
        return None


class _SessionStub:
    def __init__(self, responses: list[object] | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self._responses = list(responses or [_Response()])

    def post(self, url: str, headers: dict[str, str], timeout: tuple[int, int]) -> _Response:
        self.calls.append({"url": url, "headers": headers, "timeout": timeout})
        if not self._responses:
            return _Response()
        next_item = self._responses.pop(0)
        if isinstance(next_item, Exception):
            raise next_item
        return next_item  # type: ignore[return-value]

    def close(self) -> None:
        return None


def _logger() -> logging.Logger:
    logger = logging.getLogger("admin_sync_test")
    logger.handlers.clear()
    logger.addHandler(logging.NullHandler())
    return logger


def test_trigger_uses_default_env_token(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.setenv("ADMIN_SYNC_TOKEN", "env-token")

    client = AdminSyncClient(_logger())
    session = _SessionStub()
    client._session = session  # noqa: SLF001 - intentional test seam

    assert client.trigger(source="bot", message_id=101) is True
    assert session.calls[0]["headers"]["x-admin-token"] == "env-token"
    assert session.calls[0]["timeout"] == (10, 300)


def test_trigger_enforces_minimum_timeout(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.setenv("ADMIN_SYNC_TOKEN", "env-token")
    monkeypatch.setenv("ADMIN_SYNC_TIMEOUT_SECONDS", "30")

    client = AdminSyncClient(_logger())
    session = _SessionStub()
    client._session = session  # noqa: SLF001 - intentional test seam

    assert client.trigger(source="bot", message_id=150) is True
    assert session.calls[0]["timeout"] == (10, 300)


def test_trigger_allows_token_override(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.delenv("ADMIN_SYNC_TOKEN", raising=False)

    client = AdminSyncClient(_logger())
    session = _SessionStub()
    client._session = session  # noqa: SLF001 - intentional test seam

    assert client.trigger(source="bot", message_id=102, token_override="override-token") is True
    assert session.calls[0]["headers"]["x-admin-token"] == "override-token"


def test_trigger_retries_on_timeout(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.setenv("ADMIN_SYNC_TOKEN", "env-token")
    monkeypatch.setenv("ADMIN_SYNC_RETRIES", "1")
    monkeypatch.setenv("ADMIN_SYNC_RETRY_BACKOFF_SECONDS", "0")

    client = AdminSyncClient(_logger())
    session = _SessionStub(
        responses=[
            requests.ReadTimeout("slow backend"),
            _Response(),
        ]
    )
    client._session = session  # noqa: SLF001 - intentional test seam

    assert client.trigger(source="bot", message_id=103) is True
    assert len(session.calls) == 2


def test_trigger_does_not_retry_on_unauthorized(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.setenv("ADMIN_SYNC_TOKEN", "env-token")
    monkeypatch.setenv("ADMIN_SYNC_RETRIES", "5")
    monkeypatch.setenv("ADMIN_SYNC_RETRY_BACKOFF_SECONDS", "0")

    client = AdminSyncClient(_logger())
    session = _SessionStub(responses=[_Response(status_code=401)])
    client._session = session  # noqa: SLF001 - intentional test seam

    with pytest.raises(requests.HTTPError):
        client.trigger(source="bot", message_id=104)
    assert len(session.calls) == 1
