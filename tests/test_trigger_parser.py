from __future__ import annotations

import pytest

from media_pipeline.trigger_parser import (
    ParsedTrigger,
    TriggerParseError,
    is_channel_allowed,
    normalize_channel_identifier,
    parse_forwarded_trigger,
    parse_trigger_text,
)


def test_normalize_channel_identifier_supported_forms() -> None:
    assert normalize_channel_identifier("-1001854785121") == "-1001854785121"
    assert normalize_channel_identifier("1854785121") == "-1001854785121"
    assert normalize_channel_identifier("@MyChannel_123") == "@mychannel_123"
    assert normalize_channel_identifier("https://t.me/c/1854785121/44") == "-1001854785121"
    assert normalize_channel_identifier("https://t.me/MyChannel_123/77") == "@mychannel_123"


def test_parse_t_me_internal_link() -> None:
    parsed = parse_trigger_text("https://t.me/c/1854785121/44")
    assert parsed == ParsedTrigger(channel_identifier="-1001854785121", message_id=44, title=None)


def test_parse_t_me_username_link() -> None:
    parsed = parse_trigger_text("https://t.me/MyChannel_123/77")
    assert parsed == ParsedTrigger(channel_identifier="@mychannel_123", message_id=77, title=None)


def test_parse_raw_channel_and_message() -> None:
    parsed = parse_trigger_text("-1003831205768/123")
    assert parsed == ParsedTrigger(channel_identifier="-1003831205768", message_id=123, title=None)


def test_parse_key_value_with_inline_title() -> None:
    parsed = parse_trigger_text("channel=-1001854785121 msg_id=44 title=My Title")
    assert parsed == ParsedTrigger(channel_identifier="-1001854785121", message_id=44, title="My Title")


def test_parse_message_only_uses_default_channel() -> None:
    parsed = parse_trigger_text("msg_id=99", default_channel="-100100200300")
    assert parsed == ParsedTrigger(channel_identifier="-100100200300", message_id=99, title=None)


def test_parse_supports_colon_separator() -> None:
    parsed = parse_trigger_text("-1001854785121:44")
    assert parsed == ParsedTrigger(channel_identifier="-1001854785121", message_id=44, title=None)


def test_parse_title_on_separate_line() -> None:
    parsed = parse_trigger_text("https://t.me/c/1854785121/44\ntitle=My Nice Video")
    assert parsed == ParsedTrigger(channel_identifier="-1001854785121", message_id=44, title="My Nice Video")


def test_parse_csv_title_on_separate_line() -> None:
    parsed = parse_trigger_text(
        "https://t.me/c/1854785121/44\ntitle=My Nice Video,Short description,creator,sports,music"
    )
    assert parsed == ParsedTrigger(
        channel_identifier="-1001854785121",
        message_id=44,
        title="My Nice Video,Short description,creator,sports,music",
    )


def test_parse_forwarded_trigger() -> None:
    parsed = parse_forwarded_trigger(
        forward_chat_id=-1001854785121,
        forward_chat_username=None,
        forward_message_id=44,
        title="From Forward",
    )
    assert parsed == ParsedTrigger(channel_identifier="-1001854785121", message_id=44, title="From Forward")


def test_parse_invalid_text_raises() -> None:
    with pytest.raises(TriggerParseError):
        parse_trigger_text("hello world")


def test_allowlist_enforced() -> None:
    assert is_channel_allowed("-1001854785121", ["-1001854785121"]) is True
    assert is_channel_allowed("@channel_name", ["@channel_name"]) is True
    assert is_channel_allowed("@channel_name", ["channel_name"]) is True
    assert is_channel_allowed("-1001854785121", ["1854785121"]) is True
    assert is_channel_allowed("-100999", ["-1001854785121"]) is False
