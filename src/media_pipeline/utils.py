from __future__ import annotations

import hashlib
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

_INVALID_FILENAME = re.compile(r"[^A-Za-z0-9._-]+")
_MULTI_UNDERSCORE = re.compile(r"_+")
_TITLE_COMMAND = re.compile(r"^\s*-t(?:\s+(.+))?$", flags=re.IGNORECASE)
_SYNC_COMMAND = re.compile(r"^\s*-s\s+sync\s*$", flags=re.IGNORECASE)
_SYNC_COMMAND_WITH_TOKEN = re.compile(
    r"^\s*-s\s+sync(?:\s+(?P<token>\"[^\"]*\"|'[^']*'|\S+))?\s*$",
    flags=re.IGNORECASE,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sanitize_filename(raw_name: str | None, fallback: str = "file.bin", max_length: int = 180) -> str:
    if not raw_name:
        return fallback

    name = Path(raw_name).name.strip()
    if not name:
        return fallback

    stem = Path(name).stem
    suffix = Path(name).suffix
    stem = _INVALID_FILENAME.sub("_", stem)
    stem = _MULTI_UNDERSCORE.sub("_", stem).strip("._")
    suffix = _INVALID_FILENAME.sub("", suffix)

    if not stem:
        stem = Path(fallback).stem
    if suffix and not suffix.startswith("."):
        suffix = f".{suffix}"

    max_stem_len = max(1, max_length - len(suffix))
    if len(stem) > max_stem_len:
        stem = stem[:max_stem_len]

    cleaned = f"{stem}{suffix}"
    return cleaned or fallback


def ensure_path_within(base_dir: Path, target_path: Path) -> Path:
    base_resolved = base_dir.resolve()
    target_resolved = target_path.resolve()
    if target_resolved == base_resolved or base_resolved in target_resolved.parents:
        return target_resolved
    raise ValueError(f"Path escapes base directory: {target_path}")


def safe_join(base_dir: Path, filename: str) -> Path:
    candidate = (base_dir / filename).resolve()
    return ensure_path_within(base_dir, candidate)


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def is_video_candidate(mime_type: str | None, filename: str | None) -> bool:
    if mime_type and mime_type.lower().startswith("video/"):
        return True
    if not filename:
        return False
    suffix = Path(filename).suffix.lower()
    return suffix in {
        ".mp4",
        ".mov",
        ".mkv",
        ".webm",
        ".avi",
        ".m4v",
        ".ts",
        ".flv",
        ".wmv",
    }


def backoff_seconds(retry_number: int, base_seconds: int, max_seconds: int) -> int:
    if retry_number <= 0:
        return base_seconds
    calculated = base_seconds * (2 ** (retry_number - 1))
    return min(calculated, max_seconds)


def next_attempt_iso(retry_number: int, base_seconds: int, max_seconds: int) -> str:
    seconds = backoff_seconds(retry_number=retry_number, base_seconds=base_seconds, max_seconds=max_seconds)
    next_ts = datetime.now(timezone.utc) + timedelta(seconds=seconds)
    return next_ts.isoformat(timespec="seconds")


def build_remote_key(prefix: str, message_id: int, filename: str) -> str:
    trimmed_prefix = prefix.strip("/")
    safe_name = sanitize_filename(filename, fallback=f"{message_id}.bin")
    if trimmed_prefix:
        return f"{trimmed_prefix}/{message_id}/{safe_name}"
    return f"{message_id}/{safe_name}"


def parse_title_command(text: str | None) -> str | None:
    if not text:
        return None
    match = _TITLE_COMMAND.match(text.strip())
    if not match:
        return None
    title = (match.group(1) or "").strip()
    return title or None


def parse_sync_command_token(text: str | None) -> str | None:
    if not text:
        return None
    match = _SYNC_COMMAND_WITH_TOKEN.match(text.strip())
    if not match:
        return None

    raw_token = match.group("token")
    if raw_token is None:
        return ""

    token = raw_token.strip()
    if len(token) >= 2 and (
        (token[0] == '"' and token[-1] == '"') or (token[0] == "'" and token[-1] == "'")
    ):
        token = token[1:-1].strip()
    return token


def is_sync_command(text: str | None) -> bool:
    if not text:
        return False
    return _SYNC_COMMAND.match(text.strip()) is not None
