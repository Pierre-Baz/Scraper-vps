from __future__ import annotations

import inspect
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from media_pipeline.telegram.base import TelegramSource  # noqa: E402
from media_pipeline.telegram.telethon_source import TelethonSource  # noqa: E402


REQUIRED_METHODS = ("poll_new_media", "backfill", "download_media", "close")


def main() -> int:
    module = inspect.getmodule(TelethonSource)
    print(f"FILE= {module.__file__ if module else '<unknown>'}")
    print(f"ABSTRACTS= {TelethonSource.__abstractmethods__}")

    existing = [name for name in REQUIRED_METHODS if hasattr(TelethonSource, name)]
    print(f"METHODS= {existing}")

    for name in REQUIRED_METHODS:
        method = getattr(TelethonSource, name, None)
        is_abstract = bool(getattr(method, "__isabstractmethod__", False))
        print(f"METHOD {name}: exists={method is not None} abstract={is_abstract}")

    is_subclass = issubclass(TelethonSource, TelegramSource)
    print(f"IS_SUBCLASS_TELEGRAM_SOURCE= {is_subclass}")

    if TelethonSource.__abstractmethods__:
        print("ERROR: TelethonSource is still abstract.")
        return 1

    print("OK: TelethonSource is concrete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

