from __future__ import annotations

import os
from pathlib import Path
import secrets
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from .config import ensure_directories, load_app_config, runtime_missing_env_vars
from .db import PipelineDB
from .trigger_parser import is_channel_allowed, normalize_channel_identifier


class EnqueuePayload(BaseModel):
    channel: str | None = None
    message_id: int = Field(gt=0)
    title: str | None = None


def create_app(config_path: str = "config.yaml", env_path: str = ".env") -> FastAPI:
    env_file = Path(env_path) if env_path else None
    cfg = load_app_config(
        config_path=Path(config_path),
        env_path=env_file,
        enforce_legal_gate=True,
        require_runtime_secrets=False,
    )
    ensure_directories(cfg)
    missing = runtime_missing_env_vars(cfg)
    if missing:
        raise ValueError(
            "API startup validation failed. Missing required environment variables: "
            + ", ".join(missing)
        )

    if not cfg.database.mongo_uri:
        raise ValueError("MEDIA_PIPELINE_MONGO_URI or MONGODB_URI is required")
    db = PipelineDB(cfg.database.mongo_uri, cfg.database.name)
    db.init_schema()

    admin_token = (os.getenv("ADMIN_TOKEN", "") or "").strip()
    if not admin_token:
        raise ValueError("ADMIN_TOKEN must be set for /enqueue API")

    def verify_admin_token(x_admin_token: str | None = Header(default=None, alias="X-Admin-Token")) -> None:
        if not x_admin_token or not secrets.compare_digest(x_admin_token, admin_token):
            raise HTTPException(status_code=401, detail="Unauthorized")

    app = FastAPI(title="Media Pipeline Enqueue API", version="1.0.0")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/enqueue")
    def enqueue(payload: EnqueuePayload, _: Any = Depends(verify_admin_token)) -> dict[str, Any]:
        channel_raw = payload.channel or cfg.telegram.channel
        channel_identifier = normalize_channel_identifier(channel_raw)
        if not is_channel_allowed(channel_identifier, cfg.telegram.allowed_channels):
            raise HTTPException(status_code=403, detail="Channel is not allowlisted")

        title = payload.title.strip() if payload.title else None
        request_id = db.insert_request(
            channel_identifier=channel_identifier,
            message_id=payload.message_id,
            title=title,
            requested_by="api",
        )
        return {
            "status": "queued",
            "request_id": request_id,
            "channel": channel_identifier,
            "message_id": payload.message_id,
            "title": title,
        }

    @app.on_event("shutdown")
    def close_db() -> None:
        db.close()

    return app


def create_app_from_env() -> FastAPI:
    return create_app(
        config_path=os.getenv("MEDIA_PIPELINE_CONFIG", "config.yaml"),
        env_path=os.getenv("MEDIA_PIPELINE_ENV", ".env"),
    )
