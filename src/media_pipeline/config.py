from __future__ import annotations

from dataclasses import dataclass
from os import getenv
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from .trigger_parser import normalize_channel_identifier


@dataclass(slots=True)
class LegalConfig:
    require_explicit_permission: bool
    permission_acknowledged: bool


@dataclass(slots=True)
class PathsConfig:
    incoming: Path
    processing: Path
    ready: Path
    failed: Path


@dataclass(slots=True)
class TelegramBotConfig:
    allowed_updates: list[str]
    allowed_user_ids: list[int]


@dataclass(slots=True)
class TelegramUserConfig:
    session_name: str


@dataclass(slots=True)
class TelegramConfig:
    mode: str
    channel: str
    allowed_channels: list[str]
    include_documents: bool
    download_min_free_bytes: int
    polling_interval_seconds: int
    poll_batch_size: int
    bot: TelegramBotConfig
    user: TelegramUserConfig


@dataclass(slots=True)
class TranscodeConfig:
    enabled: bool
    format: str
    max_parallel: int


@dataclass(slots=True)
class ProcessingConfig:
    extract_metadata: bool
    generate_thumbnail: bool
    thumbnail_second: int
    transcode: TranscodeConfig


@dataclass(slots=True)
class WorkersConfig:
    max_concurrent_downloads: int
    max_concurrent_uploads: int
    max_retries: int
    retry_base_seconds: int
    retry_max_seconds: int
    scheduler_interval_seconds: int
    request_poll_interval_seconds: int
    request_batch_size: int
    completion_notify_interval_seconds: int
    dedupe_by_sha256: bool


@dataclass(slots=True)
class LoggingConfig:
    level: str
    health_interval_minutes: int
    file: Path


@dataclass(slots=True)
class DatabaseConfig:
    url: str
    name: str | None


@dataclass(slots=True)
class S3Config:
    bucket: str
    region: str
    endpoint_url: str | None
    public_base_url: str | None
    access_key_id: str
    secret_access_key: str


@dataclass(slots=True)
class BunnyStreamConfig:
    api_key: str
    media_library_id: int
    media_collection_id: str | None
    shorts_library_id: int
    shorts_collection_id: str | None
    short_video_max_duration_seconds: int
    playback_base_url: str
    media_api_key: str = ""
    shorts_api_key: str = ""


@dataclass(slots=True)
class CdnConfig:
    adapter: str
    key_prefix: str
    s3: S3Config | None
    bunny_stream: BunnyStreamConfig | None


@dataclass(slots=True)
class TelegramSecrets:
    bot_token: str | None
    api_id: int | None
    api_hash: str | None
    session_override: str | None
    session_string: str | None


@dataclass(slots=True)
class AppConfig:
    project_root: Path
    env_file: Path
    env_loaded: bool
    legal: LegalConfig
    paths: PathsConfig
    database: DatabaseConfig
    telegram: TelegramConfig
    processing: ProcessingConfig
    workers: WorkersConfig
    logging: LoggingConfig
    cdn: CdnConfig
    telegram_secrets: TelegramSecrets


DEFAULT_CONFIG: dict[str, Any] = {
    "legal": {
        "require_explicit_permission": True,
        "permission_acknowledged": False,
    },
    "paths": {
        "incoming": "incoming",
        "processing": "processing",
        "ready": "ready",
        "failed": "failed",
    },
    "telegram": {
        "mode": "bot",
        "channel": "",
        "allowed_channels": [],
        "include_documents": True,
        "download_min_free_bytes": 0,
        "polling_interval_seconds": 10,
        "poll_batch_size": 100,
        "bot": {
            "allowed_updates": ["channel_post"],
            "allowed_user_ids": [],
        },
        "user": {"session_name": "media_pipeline"},
    },
    "processing": {
        "extract_metadata": True,
        "generate_thumbnail": True,
        "thumbnail_second": 2,
        "transcode": {
            "enabled": False,
            "format": "mp4",
            "max_parallel": 1,
        },
    },
    "workers": {
        "max_concurrent_downloads": 2,
        "max_concurrent_uploads": 2,
        "max_retries": 5,
        "retry_base_seconds": 5,
        "retry_max_seconds": 1800,
        "scheduler_interval_seconds": 2,
        "request_poll_interval_seconds": 2,
        "request_batch_size": 20,
        "completion_notify_interval_seconds": 5,
        "dedupe_by_sha256": False,
    },
    "logging": {
        "level": "INFO",
        "health_interval_minutes": 5,
        "file": "pipeline.log",
    },
    "database": {
        "path": "pipeline.db",
        "name": "media_pipeline",
    },
    "cdn": {
        "adapter": "bunny_stream",
        "key_prefix": "media",
    },
}


def _merge_dicts(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
            merged[key] = _merge_dicts(merged[key], value)
        else:
            merged[key] = value
    return merged


def _require_env(name: str, optional: bool = False) -> str | None:
    value = getenv(name)
    if value:
        return value
    if optional:
        return None
    raise ValueError(f"Missing required environment variable: {name}")


def _as_positive_int(value: Any, field_name: str) -> int:
    int_value = int(value)
    if int_value <= 0:
        raise ValueError(f"{field_name} must be > 0")
    return int_value


def _is_absolute_path_like(path_raw: str) -> bool:
    # Treat POSIX-style absolute paths as absolute even on Windows hosts.
    if path_raw.startswith("/"):
        return True
    return Path(path_raw).expanduser().is_absolute()


def load_app_config(
    config_path: Path,
    env_path: Path | None = None,
    *,
    enforce_legal_gate: bool = True,
    require_runtime_secrets: bool = True,
) -> AppConfig:
    config_path = config_path.resolve()
    project_root = config_path.parent
    raw_from_file: dict[str, Any] = {}
    if config_path.exists():
        loaded = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
        if not isinstance(loaded, dict):
            raise ValueError("config.yaml must contain a YAML object at top level")
        raw_from_file = loaded

    merged = _merge_dicts(DEFAULT_CONFIG, raw_from_file)

    effective_env_path = (env_path or (project_root / ".env")).resolve()
    env_loaded = False
    if effective_env_path.exists():
        load_dotenv(effective_env_path, override=False)
        env_loaded = True

    legal_data = merged["legal"]
    legal = LegalConfig(
        require_explicit_permission=bool(legal_data.get("require_explicit_permission", True)),
        permission_acknowledged=bool(legal_data.get("permission_acknowledged", False)),
    )
    if enforce_legal_gate and legal.require_explicit_permission and not legal.permission_acknowledged:
        raise ValueError(
            "Legal gate is not acknowledged. Set legal.permission_acknowledged=true in config.yaml "
            "only if you own/admin the channel or have explicit redistribution permission."
        )

    path_data = merged["paths"]
    paths = PathsConfig(
        incoming=(project_root / path_data["incoming"]).resolve(),
        processing=(project_root / path_data["processing"]).resolve(),
        ready=(project_root / path_data["ready"]).resolve(),
        failed=(project_root / path_data["failed"]).resolve(),
    )

    database_data = merged.get("database", {})
    database_name = str(
        getenv("MEDIA_PIPELINE_DATABASE_NAME", database_data.get("name", "media_pipeline"))
    ).strip() or "media_pipeline"
    database_url_env = str(getenv("DATABASE_URL", "")).strip()
    if database_url_env:
        database = DatabaseConfig(url=database_url_env, name=database_name)
    else:
        database_path_cfg = str(database_data.get("path", "pipeline.db")).strip()
        database_path_env_raw = getenv("MEDIA_PIPELINE_DB_PATH")
        database_path_env = (
            str(database_path_env_raw).strip() if database_path_env_raw is not None else ""
        )
        database_path_raw = database_path_cfg
        if database_path_env:
            # Ignore relative env overrides when config path is absolute (e.g. Railway /data mount).
            if _is_absolute_path_like(database_path_cfg) and not _is_absolute_path_like(database_path_env):
                database_path_raw = database_path_cfg
            else:
                database_path_raw = database_path_env
        if not database_path_raw:
            raise ValueError("database.path is required when DATABASE_URL is not set")
        database_path = Path(database_path_raw).expanduser()
        if not database_path.is_absolute():
            database_path = (project_root / database_path).resolve()
        else:
            database_path = database_path.resolve()
        database = DatabaseConfig(url=f"mongomock://{database_path}", name=database_name)

    telegram_data = merged["telegram"]
    mode = str(getenv("TELEGRAM_MODE", telegram_data.get("mode", "bot"))).lower().strip()
    if mode not in {"bot", "user"}:
        raise ValueError("telegram.mode must be 'bot' or 'user'")
    channel = str(getenv("TELEGRAM_CHANNEL", telegram_data.get("channel", ""))).strip()
    if not channel:
        raise ValueError("telegram.channel is required")
    channel = normalize_channel_identifier(channel)
    allowed_channels_raw = telegram_data.get("allowed_channels", [])
    if not isinstance(allowed_channels_raw, list):
        raise ValueError("telegram.allowed_channels must be a YAML list")
    allowed_channels = [normalize_channel_identifier(str(item).strip()) for item in allowed_channels_raw if str(item).strip()]
    bot_data = telegram_data.get("bot", {})
    allowed_user_ids_raw = bot_data.get("allowed_user_ids", [])
    if not isinstance(allowed_user_ids_raw, list):
        raise ValueError("telegram.bot.allowed_user_ids must be a YAML list")
    allowed_user_ids: list[int] = []
    for raw in allowed_user_ids_raw:
        try:
            allowed_user_ids.append(int(raw))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid telegram.bot.allowed_user_ids value: {raw}") from exc
    download_min_free_bytes_raw = getenv("TELEGRAM_DOWNLOAD_MIN_FREE_BYTES")
    if download_min_free_bytes_raw is None:
        download_min_free_bytes_raw = telegram_data.get("download_min_free_bytes", 0)
    download_min_free_bytes = max(0, int(download_min_free_bytes_raw or 0))
    telegram = TelegramConfig(
        mode=mode,
        channel=channel,
        allowed_channels=allowed_channels,
        include_documents=bool(telegram_data.get("include_documents", True)),
        download_min_free_bytes=download_min_free_bytes,
        polling_interval_seconds=_as_positive_int(
            telegram_data.get("polling_interval_seconds", 10), "telegram.polling_interval_seconds"
        ),
        poll_batch_size=_as_positive_int(telegram_data.get("poll_batch_size", 100), "telegram.poll_batch_size"),
        bot=TelegramBotConfig(
            allowed_updates=list(bot_data.get("allowed_updates", ["channel_post"])),
            allowed_user_ids=allowed_user_ids,
        ),
        user=TelegramUserConfig(session_name=str(telegram_data.get("user", {}).get("session_name", "media_pipeline"))),
    )

    transcode_data = merged["processing"]["transcode"]
    transcode = TranscodeConfig(
        enabled=bool(transcode_data.get("enabled", False)),
        format=str(transcode_data.get("format", "mp4")).lower(),
        max_parallel=_as_positive_int(transcode_data.get("max_parallel", 1), "processing.transcode.max_parallel"),
    )
    if transcode.format not in {"mp4", "hls"}:
        raise ValueError("processing.transcode.format must be 'mp4' or 'hls'")
    processing = ProcessingConfig(
        extract_metadata=bool(merged["processing"].get("extract_metadata", True)),
        generate_thumbnail=bool(merged["processing"].get("generate_thumbnail", True)),
        thumbnail_second=int(merged["processing"].get("thumbnail_second", 2)),
        transcode=transcode,
    )

    worker_data = merged["workers"]
    workers = WorkersConfig(
        max_concurrent_downloads=_as_positive_int(worker_data.get("max_concurrent_downloads", 2), "workers.max_concurrent_downloads"),
        max_concurrent_uploads=_as_positive_int(worker_data.get("max_concurrent_uploads", 2), "workers.max_concurrent_uploads"),
        max_retries=int(worker_data.get("max_retries", 5)),
        retry_base_seconds=_as_positive_int(worker_data.get("retry_base_seconds", 5), "workers.retry_base_seconds"),
        retry_max_seconds=_as_positive_int(worker_data.get("retry_max_seconds", 1800), "workers.retry_max_seconds"),
        scheduler_interval_seconds=_as_positive_int(
            worker_data.get("scheduler_interval_seconds", 2), "workers.scheduler_interval_seconds"
        ),
        request_poll_interval_seconds=_as_positive_int(
            worker_data.get("request_poll_interval_seconds", 2),
            "workers.request_poll_interval_seconds",
        ),
        request_batch_size=_as_positive_int(worker_data.get("request_batch_size", 20), "workers.request_batch_size"),
        completion_notify_interval_seconds=_as_positive_int(
            worker_data.get("completion_notify_interval_seconds", 5),
            "workers.completion_notify_interval_seconds",
        ),
        dedupe_by_sha256=bool(worker_data.get("dedupe_by_sha256", False)),
    )

    logging_cfg = LoggingConfig(
        level=str(merged["logging"].get("level", "INFO")).upper(),
        health_interval_minutes=_as_positive_int(
            merged["logging"].get("health_interval_minutes", 5), "logging.health_interval_minutes"
        ),
        file=(project_root / str(merged["logging"].get("file", "pipeline.log"))).resolve(),
    )

    cdn_data = merged["cdn"]
    cdn_adapter = str(cdn_data.get("adapter", "bunny_stream")).lower()
    s3_cfg: S3Config | None = None
    bunny_cfg: BunnyStreamConfig | None = None
    if cdn_adapter == "s3":
        bucket = _require_env("CDN_S3_BUCKET") if require_runtime_secrets else getenv("CDN_S3_BUCKET", "")
        access_key = (
            _require_env("CDN_S3_ACCESS_KEY_ID")
            if require_runtime_secrets
            else getenv("CDN_S3_ACCESS_KEY_ID", "")
        )
        secret_key = (
            _require_env("CDN_S3_SECRET_ACCESS_KEY")
            if require_runtime_secrets
            else getenv("CDN_S3_SECRET_ACCESS_KEY", "")
        )
        s3_cfg = S3Config(
            bucket=bucket,
            region=getenv("CDN_S3_REGION", "us-east-1"),
            endpoint_url=_require_env("CDN_S3_ENDPOINT_URL", optional=True),
            public_base_url=_require_env("CDN_S3_PUBLIC_BASE_URL", optional=True),
            access_key_id=access_key,
            secret_access_key=secret_key,
        )
    elif cdn_adapter == "bunny_stream":
        shared_api_key = (
            _require_env("BUNNY_API_KEY", optional=True)
            if require_runtime_secrets
            else getenv("BUNNY_API_KEY", "")
        ) or ""
        media_api_key = str(getenv("BUNNY_MEDIA_API_KEY", "")).strip() or shared_api_key
        shorts_api_key = str(getenv("BUNNY_SHORTS_API_KEY", "")).strip() or shared_api_key or media_api_key
        if require_runtime_secrets and not media_api_key:
            raise ValueError("BUNNY_MEDIA_API_KEY is required (or set BUNNY_API_KEY fallback)")
        if require_runtime_secrets and not shorts_api_key:
            raise ValueError("BUNNY_SHORTS_API_KEY is required (or set BUNNY_API_KEY fallback)")
        media_library_raw = getenv("BUNNY_MEDIA_LIBRARY_ID") or getenv("BUNNY_STREAM_LIBRARY_ID") or "0"
        shorts_library_raw = getenv("BUNNY_SHORTS_LIBRARY_ID") or media_library_raw
        if require_runtime_secrets:
            media_library_id = _as_positive_int(media_library_raw, "BUNNY_MEDIA_LIBRARY_ID")
            shorts_library_id = _as_positive_int(shorts_library_raw, "BUNNY_SHORTS_LIBRARY_ID")
        else:
            media_library_id = int(media_library_raw or 0)
            shorts_library_id = int(shorts_library_raw or 0)
        bunny_cfg = BunnyStreamConfig(
            api_key=shared_api_key or media_api_key or shorts_api_key,
            media_api_key=media_api_key,
            shorts_api_key=shorts_api_key,
            media_library_id=media_library_id,
            media_collection_id=(
                getenv("BUNNY_MEDIA_COLLECTION_ID")
                or _require_env("BUNNY_STREAM_COLLECTION_ID", optional=True)
            ),
            shorts_library_id=shorts_library_id,
            shorts_collection_id=(
                getenv("BUNNY_SHORTS_COLLECTION_ID")
                or _require_env("BUNNY_STREAM_SHORT_COLLECTION_ID", optional=True)
            ),
            short_video_max_duration_seconds=_as_positive_int(
                getenv("SHORT_VIDEO_MAX_DURATION_SECONDS", "120"),
                "SHORT_VIDEO_MAX_DURATION_SECONDS",
            ),
            playback_base_url=getenv("BUNNY_STREAM_PLAYBACK_BASE_URL", "https://iframe.mediadelivery.net/embed"),
        )
        if processing.transcode.enabled and processing.transcode.format == "hls":
            raise ValueError(
                "Bunny Stream adapter does not accept local HLS bundle uploads. "
                "Disable HLS transcode or use MP4/no-transcode output."
            )
    else:
        raise ValueError("cdn.adapter must be 'bunny_stream' or 's3'")

    cdn = CdnConfig(
        adapter=cdn_adapter,
        key_prefix=str(cdn_data.get("key_prefix", "media")),
        s3=s3_cfg,
        bunny_stream=bunny_cfg,
    )

    bot_token = _require_env("TELEGRAM_BOT_TOKEN", optional=True) if require_runtime_secrets else getenv("TELEGRAM_BOT_TOKEN")
    api_id_raw = _require_env("TELETHON_API_ID", optional=True) if require_runtime_secrets else getenv("TELETHON_API_ID")
    api_id: int | None = None
    if api_id_raw:
        api_id = int(api_id_raw)
    api_hash = _require_env("TELETHON_API_HASH", optional=True) if require_runtime_secrets else getenv("TELETHON_API_HASH")
    session_override = _require_env("TELETHON_SESSION", optional=True) if require_runtime_secrets else getenv("TELETHON_SESSION")
    session_string_raw = (
        _require_env("TELETHON_SESSION_STRING", optional=True)
        if require_runtime_secrets
        else getenv("TELETHON_SESSION_STRING")
    )
    session_string = str(session_string_raw).strip() if session_string_raw else None
    telegram_secrets = TelegramSecrets(
        bot_token=bot_token,
        api_id=api_id,
        api_hash=api_hash,
        session_override=session_override,
        session_string=session_string,
    )
    if require_runtime_secrets and mode == "bot" and not telegram_secrets.bot_token:
        raise ValueError("TELEGRAM_BOT_TOKEN is required in bot mode")
    if require_runtime_secrets and mode == "user" and (not telegram_secrets.api_id or not telegram_secrets.api_hash):
        raise ValueError("TELETHON_API_ID and TELETHON_API_HASH are required in user mode")

    return AppConfig(
        project_root=project_root,
        env_file=effective_env_path,
        env_loaded=env_loaded,
        legal=legal,
        paths=paths,
        database=database,
        telegram=telegram,
        processing=processing,
        workers=workers,
        logging=logging_cfg,
        cdn=cdn,
        telegram_secrets=telegram_secrets,
    )


def runtime_missing_env_vars(cfg: AppConfig) -> list[str]:
    missing: list[str] = []
    if cfg.database.url.startswith("mongomock://"):
        missing.append("DATABASE_URL")
    if cfg.telegram.mode == "user":
        if not cfg.telegram_secrets.api_id:
            missing.append("TELETHON_API_ID")
        if not cfg.telegram_secrets.api_hash:
            missing.append("TELETHON_API_HASH")
    if cfg.telegram.mode == "bot" and not cfg.telegram_secrets.bot_token:
        missing.append("TELEGRAM_BOT_TOKEN")

    if cfg.cdn.adapter == "bunny_stream":
        if not cfg.cdn.bunny_stream or cfg.cdn.bunny_stream.media_library_id <= 0:
            missing.append("BUNNY_MEDIA_LIBRARY_ID")
        if not cfg.cdn.bunny_stream or cfg.cdn.bunny_stream.shorts_library_id <= 0:
            missing.append("BUNNY_SHORTS_LIBRARY_ID")
        if not cfg.cdn.bunny_stream or not cfg.cdn.bunny_stream.media_api_key:
            missing.append("BUNNY_MEDIA_API_KEY (or BUNNY_API_KEY)")
        if not cfg.cdn.bunny_stream or not cfg.cdn.bunny_stream.shorts_api_key:
            missing.append("BUNNY_SHORTS_API_KEY (or BUNNY_API_KEY)")
        if not cfg.cdn.bunny_stream or not cfg.cdn.bunny_stream.media_collection_id:
            missing.append("BUNNY_MEDIA_COLLECTION_ID")
        if not cfg.cdn.bunny_stream or not cfg.cdn.bunny_stream.shorts_collection_id:
            missing.append("BUNNY_SHORTS_COLLECTION_ID")
    return sorted(set(missing))


def ensure_directories(cfg: AppConfig) -> None:
    for folder in [cfg.paths.incoming, cfg.paths.processing, cfg.paths.ready, cfg.paths.failed]:
        folder.mkdir(parents=True, exist_ok=True)
    cfg.logging.file.parent.mkdir(parents=True, exist_ok=True)
