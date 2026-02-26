from __future__ import annotations

from pathlib import Path

import pytest

from media_pipeline.utils import (
    is_sync_command,
    is_video_candidate,
    normalize_bunny_title_metadata,
    normalize_legacy_bunny_title_metadata,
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


def test_normalize_legacy_bunny_title_metadata_converts_legacy_boolean_fields() -> None:
    legacy = "A title,Some description,alice,anal;solo,anal;solo,true,false"
    normalized, changed = normalize_legacy_bunny_title_metadata(legacy)
    assert changed is True
    assert normalized == "A title,Some description,alice,anal;solo,anal;solo"


def test_normalize_legacy_bunny_title_metadata_keeps_non_legacy_rows() -> None:
    modern = "A title,Some description,alice,anal;solo,anal;solo"
    normalized_modern, changed_modern = normalize_legacy_bunny_title_metadata(modern)
    assert changed_modern is False
    assert normalized_modern == modern

    plain_title = "Just a normal title with no csv metadata"
    normalized_plain, changed_plain = normalize_legacy_bunny_title_metadata(plain_title)
    assert changed_plain is False
    assert normalized_plain == plain_title


def test_normalize_bunny_title_metadata_detects_csv5_passthrough() -> None:
    modern = "A title,Some description,alice,anal;solo,anal;solo"
    normalized, source = normalize_bunny_title_metadata(modern)
    assert source == "csv5"
    assert normalized == modern


def test_normalize_bunny_title_metadata_converts_legacy_csv7() -> None:
    legacy = "A title,Some description,alice,anal;solo,anal;solo,true,false"
    normalized, source = normalize_bunny_title_metadata(legacy)
    assert source == "csv7_legacy"
    assert normalized == "A title,Some description,alice,anal;solo,anal;solo"


def test_normalize_bunny_title_metadata_converts_kv_to_csv5() -> None:
    kv = (
        'title="A Nice Video" description="Short desc" creatorSlug=alice '
        'categories="Sports,Live Music" categorySlugs=sports,music'
    )
    normalized, source = normalize_bunny_title_metadata(kv)
    assert source == "kv"
    assert normalized == "A Nice Video,Short desc,alice,Sports;Live Music,sports;music"


def test_normalize_bunny_title_metadata_keeps_plain_title() -> None:
    plain = "Just a normal title with no csv metadata"
    normalized, source = normalize_bunny_title_metadata(plain)
    assert source == "plain"
    assert normalized == plain
