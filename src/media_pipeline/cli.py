from __future__ import annotations

import argparse
import asyncio
import logging
from pathlib import Path
from typing import Sequence

from .cdn import BunnyStreamAdapter, S3CdnAdapter
from .config import AppConfig, ensure_directories, load_app_config
from .db import PipelineDB
from .logging_utils import kv_event, setup_logging
from .pipeline import PipelineRunner
from .processing import MediaProcessor
from .telegram import BotApiSource, TelethonSource, TelegramSource
from .types import JobStatus
from .worker import WorkerService


def _build_source(cfg: AppConfig, db: PipelineDB, logger: logging.Logger) -> TelegramSource:
    if cfg.telegram.mode == "bot":
        if not cfg.telegram_secrets.bot_token:
            raise ValueError("TELEGRAM_BOT_TOKEN is required for bot mode")
        return BotApiSource(
            bot_token=cfg.telegram_secrets.bot_token,
            channel_identifier=cfg.telegram.channel,
            include_documents=cfg.telegram.include_documents,
            allowed_updates=cfg.telegram.bot.allowed_updates,
            db=db,
            logger=logger,
        )
    session_name = cfg.telegram_secrets.session_override or cfg.telegram.user.session_name
    if not cfg.telegram_secrets.api_id or not cfg.telegram_secrets.api_hash:
        raise ValueError("TELETHON_API_ID and TELETHON_API_HASH are required for user mode")
    return TelethonSource(
        api_id=cfg.telegram_secrets.api_id,
        api_hash=cfg.telegram_secrets.api_hash,
        session_name=session_name,
        channel_identifier=cfg.telegram.channel,
        include_documents=cfg.telegram.include_documents,
        db=db,
        logger=logger,
    )


def _build_telethon_source(cfg: AppConfig, db: PipelineDB, logger: logging.Logger) -> TelethonSource:
    session_name = cfg.telegram_secrets.session_override or cfg.telegram.user.session_name
    if not cfg.telegram_secrets.api_id or not cfg.telegram_secrets.api_hash:
        raise ValueError("TELETHON_API_ID and TELETHON_API_HASH are required for worker mode")
    return TelethonSource(
        api_id=cfg.telegram_secrets.api_id,
        api_hash=cfg.telegram_secrets.api_hash,
        session_name=session_name,
        channel_identifier=cfg.telegram.channel,
        include_documents=cfg.telegram.include_documents,
        db=db,
        logger=logger,
    )


def _validate_worker_runtime(cfg: AppConfig) -> None:
    if not cfg.telegram_secrets.api_id or not cfg.telegram_secrets.api_hash:
        raise ValueError("worker mode requires TELETHON_API_ID and TELETHON_API_HASH")

    if cfg.cdn.adapter == "bunny_stream":
        if not cfg.cdn.bunny_stream:
            raise ValueError("Bunny Stream configuration is missing")
        if cfg.cdn.bunny_stream.library_id <= 0 or not cfg.cdn.bunny_stream.api_key:
            raise ValueError("worker mode requires BUNNY_STREAM_LIBRARY_ID and BUNNY_STREAM_API_KEY")
    elif cfg.cdn.adapter == "s3":
        if not cfg.cdn.s3:
            raise ValueError("S3 configuration is missing")
        if not cfg.cdn.s3.bucket or not cfg.cdn.s3.access_key_id or not cfg.cdn.s3.secret_access_key:
            raise ValueError("worker mode requires CDN_S3_BUCKET, CDN_S3_ACCESS_KEY_ID, and CDN_S3_SECRET_ACCESS_KEY")


def _build_cdn_adapter(cfg: AppConfig) -> BunnyStreamAdapter | S3CdnAdapter:
    if cfg.cdn.adapter == "bunny_stream":
        if not cfg.cdn.bunny_stream:
            raise ValueError("Bunny Stream configuration is missing")
        return BunnyStreamAdapter(cfg.cdn.bunny_stream)
    if cfg.cdn.adapter == "s3":
        if not cfg.cdn.s3:
            raise ValueError("S3 configuration is missing")
        return S3CdnAdapter(cfg.cdn.s3)
    raise ValueError(f"Unsupported CDN adapter: {cfg.cdn.adapter}")


def _load_runtime(
    config_path: Path,
    env_path: Path | None,
    *,
    enforce_legal_gate: bool,
    require_runtime_secrets: bool,
) -> tuple[AppConfig, PipelineDB, logging.Logger]:
    cfg = load_app_config(
        config_path=config_path,
        env_path=env_path,
        enforce_legal_gate=enforce_legal_gate,
        require_runtime_secrets=require_runtime_secrets,
    )
    ensure_directories(cfg)
    db = PipelineDB(cfg.database.path)
    db.init_schema()
    logger = setup_logging(cfg.logging.level, cfg.logging.file)
    return cfg, db, logger


def cmd_init(args: argparse.Namespace) -> int:
    cfg, db, logger = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )
    try:
        ensure_directories(cfg)
        db.init_schema()
        logger.info(
            kv_event(
                "init_complete",
                incoming=str(cfg.paths.incoming),
                processing=str(cfg.paths.processing),
                ready=str(cfg.paths.ready),
                failed=str(cfg.paths.failed),
            )
        )
    finally:
        db.close()
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    cfg, db, _ = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )
    try:
        counts = db.counts_by_status()
        request_counts = db.request_counts_by_status()
        print("Status counts:")
        for status in [s.value for s in JobStatus]:
            print(f"  {status:10} {counts.get(status, 0)}")
        print("")
        print("Request counts:")
        for status in ["NEW", "DONE", "FAILED"]:
            print(f"  {status:10} {request_counts.get(status, 0)}")
        print("")
        print("State offsets:")
        print(f"  bot_last_update_id: {db.get_state('bot_last_update_id', '0')}")
        print(f"  trigger_bot_last_update_id: {db.get_state('trigger_bot_last_update_id', '0')}")
        print(f"  user_last_message_id: {db.get_state('user_last_message_id', '0')}")
    finally:
        db.close()
    return 0


def cmd_retry_failed(args: argparse.Namespace) -> int:
    cfg, db, logger = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )
    try:
        target = JobStatus.NEW if args.to.upper() == JobStatus.NEW.value else JobStatus.READY
        count = db.requeue_failed(target)
        logger.info(kv_event("retry_failed_complete", moved=count, to_status=target.value))
        print(f"Moved {count} FAILED jobs to {target.value}")
    finally:
        db.close()
    return 0


async def _run_pipeline(cfg: AppConfig, db: PipelineDB, logger: logging.Logger) -> None:
    source = _build_source(cfg, db, logger)
    processor = MediaProcessor(cfg, logger)
    cdn_adapter = _build_cdn_adapter(cfg)
    runner = PipelineRunner(
        cfg=cfg,
        db=db,
        source=source,
        processor=processor,
        cdn_adapter=cdn_adapter,
        logger=logger,
    )
    recovery = db.recover_inflight_jobs()
    logger.info(kv_event("recovery", to_new=recovery["to_new"], to_ready=recovery["to_ready"]))
    await runner.run_forever()


def cmd_run(args: argparse.Namespace) -> int:
    cfg, db, logger = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=True,
        require_runtime_secrets=True,
    )
    try:
        try:
            asyncio.run(_run_pipeline(cfg, db, logger))
        except KeyboardInterrupt:
            logger.info("run_stopped reason=keyboard_interrupt")
            return 0
    finally:
        db.close()
    return 0


async def _run_worker(cfg: AppConfig, db: PipelineDB, logger: logging.Logger) -> None:
    source = _build_telethon_source(cfg, db, logger)
    processor = MediaProcessor(cfg, logger)
    cdn_adapter = _build_cdn_adapter(cfg)
    runner = PipelineRunner(
        cfg=cfg,
        db=db,
        source=source,
        processor=processor,
        cdn_adapter=cdn_adapter,
        logger=logger,
    )
    worker = WorkerService(cfg=cfg, db=db, runner=runner, source=source, logger=logger)
    recovery = db.recover_inflight_jobs()
    logger.info(kv_event("recovery", to_new=recovery["to_new"], to_ready=recovery["to_ready"]))
    await worker.run_forever()


def cmd_worker(args: argparse.Namespace) -> int:
    cfg, db, logger = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=True,
        require_runtime_secrets=False,
    )
    try:
        _validate_worker_runtime(cfg)
        try:
            asyncio.run(_run_worker(cfg, db, logger))
        except KeyboardInterrupt:
            logger.info("worker_stopped reason=keyboard_interrupt")
            return 0
    finally:
        db.close()
    return 0


async def _run_backfill(cfg: AppConfig, db: PipelineDB, logger: logging.Logger, limit: int) -> int:
    source = _build_source(cfg, db, logger)
    processor = MediaProcessor(cfg, logger)
    cdn_adapter = _build_cdn_adapter(cfg)
    runner = PipelineRunner(
        cfg=cfg,
        db=db,
        source=source,
        processor=processor,
        cdn_adapter=cdn_adapter,
        logger=logger,
    )
    try:
        return await runner.backfill_once(limit=limit)
    finally:
        await source.close()
        cdn_adapter.close()


def cmd_backfill(args: argparse.Namespace) -> int:
    cfg, db, logger = _load_runtime(
        Path(args.config),
        Path(args.env) if args.env else None,
        enforce_legal_gate=True,
        require_runtime_secrets=True,
    )
    try:
        inserted = asyncio.run(_run_backfill(cfg, db, logger, args.limit))
        print(f"Backfill inserted {inserted} jobs")
    finally:
        db.close()
    return 0


def cmd_api(args: argparse.Namespace) -> int:
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover - environment-specific dependency
        raise ValueError("uvicorn is required for the api command. Install requirements.txt first.") from exc

    from .api_server import create_app

    app = create_app(config_path=str(args.config), env_path=str(args.env) if args.env else ".env")
    uvicorn.run(
        app,
        host=str(args.host),
        port=int(args.port),
        log_level=str(args.log_level).lower(),
    )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Telegram -> local processing -> CDN media pipeline")
    parser.add_argument("--config", default="config.yaml", help="Path to config YAML")
    parser.add_argument("--env", default=".env", help="Path to .env file")

    subparsers = parser.add_subparsers(dest="command", required=True)

    init_cmd = subparsers.add_parser("init", help="Create folders and initialize runtime state")
    init_cmd.set_defaults(handler=cmd_init)

    run_cmd = subparsers.add_parser("run", help="Start watcher + workers")
    run_cmd.set_defaults(handler=cmd_run)

    worker_cmd = subparsers.add_parser("worker", help="Run request-triggered worker service")
    worker_cmd.set_defaults(handler=cmd_worker)

    status_cmd = subparsers.add_parser("status", help="Print status counts by job state")
    status_cmd.set_defaults(handler=cmd_status)

    retry_cmd = subparsers.add_parser("retry-failed", help="Move FAILED jobs back for retry")
    retry_cmd.add_argument("--to", choices=["NEW", "READY"], default="NEW", help="Retry target status")
    retry_cmd.set_defaults(handler=cmd_retry_failed)

    backfill_cmd = subparsers.add_parser("backfill", help="Enqueue recent N messages from channel")
    backfill_cmd.add_argument("--limit", type=int, default=100, help="Number of recent messages to inspect")
    backfill_cmd.set_defaults(handler=cmd_backfill)

    api_cmd = subparsers.add_parser("api", help="Run optional HTTP enqueue API server")
    api_cmd.add_argument("--host", default="0.0.0.0", help="Bind host")
    api_cmd.add_argument("--port", type=int, default=8000, help="Bind port")
    api_cmd.add_argument("--log-level", default="info", choices=["critical", "error", "warning", "info", "debug"])
    api_cmd.set_defaults(handler=cmd_api)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    raise SystemExit(main())
