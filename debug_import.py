import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import media_pipeline.telegram.telethon_source as t  # noqa: E402

print("FILE=", t.__file__)
print("METHODS=", [m for m in ("poll_new_media", "backfill", "download_media", "close") if hasattr(t.TelethonSource, m)])
print("ABSTRACTS=", getattr(t.TelethonSource, "__abstractmethods__", None))