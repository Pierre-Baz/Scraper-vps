from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

from ..types import UploadResult


class CdnAdapter(ABC):
    @abstractmethod
    def upload_file(self, local_path: Path, remote_key: str, metadata: dict[str, Any]) -> UploadResult:
        raise NotImplementedError

    def close(self) -> None:
        return None
