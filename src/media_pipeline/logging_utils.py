from __future__ import annotations

import json
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


def setup_logging(log_file: Path, level: str) -> logging.Logger:
    logger = logging.getLogger("media_pipeline")
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False

    log_file.parent.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    logger.addHandler(console)

    rotating = RotatingFileHandler(log_file, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    rotating.setFormatter(formatter)
    logger.addHandler(rotating)
    return logger


def kv_event(event: str, **fields: Any) -> str:
    items: list[str] = [event]
    for key, value in fields.items():
        if value is None:
            continue
        rendered = json.dumps(value, ensure_ascii=True, separators=(",", ":"))
        items.append(f"{key}={rendered}")
    return " ".join(items)

