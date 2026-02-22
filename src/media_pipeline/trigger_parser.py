from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Sequence

TRIGGER_USAGE = (
    "Usage:\n"
    "- https://t.me/c/<internal_channel_id>/<message_id>\n"
    "- https://t.me/<public_username>/<message_id>\n"
    "- <channel>:<message_id> or <channel>/<message_id>\n"
    "- channel=<channel> msg_id=<message_id>\n"
    "- msg_id=<message_id> (uses configured telegram.channel)\n"
    "Optional title: title=My Nice Video"
)

_TME_C_LINK_RE = re.compile(r"https?://t\.me/c/(?P<channel>\d+)/(?P<message_id>\d+)", flags=re.IGNORECASE)
_TME_PUBLIC_LINK_RE = re.compile(
    r"https?://t\.me/(?P<channel>[A-Za-z0-9_]{4,})/(?P<message_id>\d+)",
    flags=re.IGNORECASE,
)
_KV_CHANNEL_RE = re.compile(r"(?i)\bchannel\s*=\s*(?P<channel>[^\s]+)")
_KV_MESSAGE_RE = re.compile(r"(?i)\bmsg(?:_id)?\s*=\s*(?P<message_id>\d+)")
_RAW_CHANNEL_MESSAGE_RE = re.compile(
    r"(?P<channel>(?:-100\d{5,}|-?\d{5,}|@[A-Za-z0-9_]{4,}|[A-Za-z][A-Za-z0-9_]{3,}))"
    r"(?P<sep>[:/])"
    r"(?P<message_id>\d+)"
)
_TITLE_LINE_RE = re.compile(r"(?im)^\s*title\s*=\s*(?P<title>.+?)\s*$")
_TITLE_INLINE_RE = re.compile(r"(?i)\btitle\s*=\s*(?P<title>.+)$")


@dataclass(slots=True)
class ParsedTrigger:
    channel_identifier: str
    message_id: int
    title: str | None


class TriggerParseError(ValueError):
    pass


def canonicalize_channel_identifier(raw: str, *, from_internal_link: bool = False) -> str:
    token = _trim_token(raw)
    if not token:
        raise TriggerParseError(f"Missing channel identifier.\n{TRIGGER_USAGE}")

    if token.startswith("@"):
        username = token[1:].strip().lower()
        if not username:
            raise TriggerParseError(f"Invalid channel username.\n{TRIGGER_USAGE}")
        return f"@{username}"

    if re.fullmatch(r"-?\d+", token):
        digits = token.lstrip("-")
        if from_internal_link:
            return f"-100{digits}"
        if token.startswith("-"):
            return token
        return token

    return f"@{token.lower()}"


def is_channel_allowed(channel_identifier: str, allowed_channels: Sequence[str]) -> bool:
    normalized_allowed = {canonicalize_channel_identifier(item) for item in allowed_channels if str(item).strip()}
    if not normalized_allowed:
        return True

    normalized_channel = canonicalize_channel_identifier(channel_identifier)
    if normalized_channel in normalized_allowed:
        return True
    if normalized_channel.startswith("@") and normalized_channel[1:] in normalized_allowed:
        return True
    if normalized_channel.startswith("-100") and normalized_channel[4:] in normalized_allowed:
        return True
    return False


def parse_trigger_text(text: str, *, default_channel: str | None = None) -> ParsedTrigger:
    cleaned_text = (text or "").strip()
    if not cleaned_text:
        raise TriggerParseError(f"Empty message.\n{TRIGGER_USAGE}")

    title, text_without_title = _extract_title(cleaned_text)

    kv_message = _KV_MESSAGE_RE.search(text_without_title)
    if kv_message:
        message_id = int(kv_message.group("message_id"))
        kv_channel = _KV_CHANNEL_RE.search(text_without_title)
        channel_raw = kv_channel.group("channel") if kv_channel else default_channel
        if not channel_raw:
            raise TriggerParseError(f"Missing channel for msg_id.\n{TRIGGER_USAGE}")
        return ParsedTrigger(
            channel_identifier=canonicalize_channel_identifier(channel_raw),
            message_id=message_id,
            title=title,
        )

    c_link = _TME_C_LINK_RE.search(text_without_title)
    if c_link:
        return ParsedTrigger(
            channel_identifier=canonicalize_channel_identifier(c_link.group("channel"), from_internal_link=True),
            message_id=int(c_link.group("message_id")),
            title=title,
        )

    public_link = _TME_PUBLIC_LINK_RE.search(text_without_title)
    if public_link and public_link.group("channel").lower() != "c":
        return ParsedTrigger(
            channel_identifier=canonicalize_channel_identifier(public_link.group("channel")),
            message_id=int(public_link.group("message_id")),
            title=title,
        )

    raw_match = _RAW_CHANNEL_MESSAGE_RE.search(text_without_title)
    if raw_match:
        return ParsedTrigger(
            channel_identifier=canonicalize_channel_identifier(raw_match.group("channel")),
            message_id=int(raw_match.group("message_id")),
            title=title,
        )

    raise TriggerParseError(f"Could not parse trigger text.\n{TRIGGER_USAGE}")


def parse_forwarded_trigger(
    *,
    forward_chat_id: int | str | None,
    forward_chat_username: str | None,
    forward_message_id: int | None,
    title: str | None = None,
) -> ParsedTrigger | None:
    if not forward_message_id:
        return None

    if forward_chat_username:
        channel = canonicalize_channel_identifier(f"@{forward_chat_username}")
    elif forward_chat_id is not None:
        channel = canonicalize_channel_identifier(str(forward_chat_id))
    else:
        return None

    normalized_title = title.strip() if title and title.strip() else None
    return ParsedTrigger(
        channel_identifier=channel,
        message_id=int(forward_message_id),
        title=normalized_title,
    )


def extract_optional_title(text: str | None) -> str | None:
    if not text:
        return None
    title, _ = _extract_title(text)
    return title


def _extract_title(text: str) -> tuple[str | None, str]:
    title: str | None = None
    remaining_lines: list[str] = []
    for line in text.splitlines():
        matched = _TITLE_LINE_RE.match(line)
        if matched and title is None:
            value = matched.group("title").strip()
            title = value or None
            continue
        remaining_lines.append(line)

    without_line_title = "\n".join(remaining_lines).strip()
    if title is not None:
        return title, without_line_title

    inline = _TITLE_INLINE_RE.search(without_line_title)
    if not inline:
        return None, without_line_title

    value = inline.group("title").strip()
    pruned = f"{without_line_title[:inline.start()]}{without_line_title[inline.end():]}".strip()
    return (value or None), pruned


def _trim_token(value: str) -> str:
    return str(value).strip().rstrip(").,;]")
