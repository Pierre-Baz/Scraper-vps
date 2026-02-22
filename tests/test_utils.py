from __future__ import annotations

from pathlib import Path

import pytest

from media_pipeline.utils import (
    is_sync_command,
    is_video_candidate,
    parse_sync_command_token,
    parse_title_command,
    sanitize_filename,
    safe_join,
)


def test_sanitize_filename_removes_path_and_bad_chars() -> None:
    original = r"..\unsafe/name??.mp4"
    sanitized = sanitize_filename(original)
    assert ".." not in sanitized
    assert "/" not in sanitized
    assert "\\" not in sanitized
    assert sanitized.endswith(".mp4")


def test_safe_join_blocks_path_escape(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        safe_join(tmp_path, "../escape.txt")


def test_video_detection_supports_mime_and_extension() -> None:
    assert is_video_candidate("video/mp4", "file.bin") is True
    assert is_video_candidate(None, "clip.mkv") is True
    assert is_video_candidate("application/pdf", "doc.pdf") is False


def test_parse_title_command() -> None:
    assert parse_title_command("-t My Custom Title") == "My Custom Title"
    assert parse_title_command("   -t    Trim Me   ") == "Trim Me"
    assert parse_title_command("plain text") is None
    assert parse_title_command("-t") is None


def test_is_sync_command() -> None:
    assert is_sync_command("-s sync") is True
    assert is_sync_command("   -s    sync   ") is True
    assert is_sync_command("-S SYNC") is True
    assert is_sync_command("-s sync now") is False
    assert is_sync_command("sync") is False


def test_parse_sync_command_token() -> None:
    assert parse_sync_command_token("-s sync") == ""
    assert parse_sync_command_token(" -s   sync   ") == ""
    assert parse_sync_command_token('-s sync "abc123"') == "abc123"
    assert parse_sync_command_token("-s sync 'abc123'") == "abc123"
    assert parse_sync_command_token("-s sync abc123") == "abc123"
    assert parse_sync_command_token("-s sync now please") is None
    assert parse_sync_command_token("sync") is None
