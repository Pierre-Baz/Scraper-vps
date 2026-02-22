from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any


def setup_logging(level: str, log_file: Path | None = None) -> logging.Logger:
    logger = logging.getLogger("media_pipeline")
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False
    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    logger.addHandler(console)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    return logger


def kv_event(event: str, **fields: Any) -> str:
    items: list[str] = [event]
    for key, value in fields.items():
        if value is None:
            continue
        rendered = json.dumps(value, ensure_ascii=True, separators=(",", ":"))
        items.append(f"{key}={rendered}")
    return " ".join(items)
