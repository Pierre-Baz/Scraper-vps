from __future__ import annotations

import logging
from typing import Any

from media_pipeline.admin_sync import AdminSyncClient


class _Response:
    def __init__(self, status_code: int = 204) -> None:
        self.status_code = status_code

    def raise_for_status(self) -> None:
        return None


class _SessionStub:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, headers: dict[str, str], timeout: int) -> _Response:
        self.calls.append({"url": url, "headers": headers, "timeout": timeout})
        return _Response()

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


def test_trigger_allows_token_override(monkeypatch) -> None:
    monkeypatch.setenv("ADMIN_SYNC_URL", "https://example.test/sync")
    monkeypatch.delenv("ADMIN_SYNC_TOKEN", raising=False)

    client = AdminSyncClient(_logger())
    session = _SessionStub()
    client._session = session  # noqa: SLF001 - intentional test seam

    assert client.trigger(source="bot", message_id=102, token_override="override-token") is True
    assert session.calls[0]["headers"]["x-admin-token"] == "override-token"

