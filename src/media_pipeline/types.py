from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Optional


class JobStatus(StrEnum):
    NEW = "NEW"
    DOWNLOADED = "DOWNLOADED"
    PROCESSING = "PROCESSING"
    READY = "READY"
    UPLOADING = "UPLOADING"
    UPLOADED = "UPLOADED"
    FAILED = "FAILED"


@dataclass(slots=True)
class TelegramMedia:
    message_id: int
    chat_id: str
    file_id: Optional[str]
    file_unique_id: Optional[str]
    title: Optional[str]
    filename: Optional[str]
    file_size: Optional[int]
    duration: Optional[float]
    width: Optional[int]
    height: Optional[int]
    mime_type: Optional[str]
    posted_at: Optional[str]


@dataclass(slots=True)
class ProcessResult:
    output_path: Path
    bundle_dir: Optional[Path]
    sha256: Optional[str]
    file_size: int
    duration: Optional[float]
    width: Optional[int]
    height: Optional[int]
    thumbnail_path: Optional[Path]


@dataclass(slots=True)
class UploadResult:
    public_url: str
    cdn_id: str
