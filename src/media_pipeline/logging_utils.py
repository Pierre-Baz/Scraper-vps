from __future__ import annotations

import json
import logging
from typing import Any


def setup_logging(level: str) -> logging.Logger:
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
    return logger


def kv_event(event: str, **fields: Any) -> str:
    items: list[str] = [event]
    for key, value in fields.items():
        if value is None:
            continue
        rendered = json.dumps(value, ensure_ascii=True, separators=(",", ":"))
        items.append(f"{key}={rendered}")
    return " ".join(items)
