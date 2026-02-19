from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from ..types import TelegramMedia


class TelegramSource(ABC):
    @abstractmethod
    async def poll_new_media(self, limit: int | None = None) -> list[TelegramMedia]:
        raise NotImplementedError

    @abstractmethod
    async def backfill(self, limit: int) -> list[TelegramMedia]:
        raise NotImplementedError

    @abstractmethod
    async def download_media(self, job: dict[str, Any], destination_dir: Path) -> Path:
        raise NotImplementedError

    @abstractmethod
    async def close(self) -> None:
        raise NotImplementedError

