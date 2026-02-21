from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = "config.render.yaml"


def _run_command(args: list[str]) -> int:
    process = subprocess.run(args, cwd=str(ROOT), check=False)
    return int(process.returncode)


def main() -> int:
    config_path = os.getenv("PIPELINE_CONFIG_PATH", DEFAULT_CONFIG)
    python_exe = sys.executable

    init_cmd = [python_exe, "main.py", "--config", config_path, "init"]
    init_code = _run_command(init_cmd)
    if init_code != 0:
        print(f"[render-worker] init failed with code {init_code}", flush=True)
        return init_code

    run_cmd = [python_exe, "main.py", "--config", config_path, "run"]
    restart_delay = 3
    max_delay = 60

    while True:
        code = _run_command(run_cmd)
        if code == 0:
            print("[render-worker] run exited cleanly; restarting in 3s", flush=True)
            restart_delay = 3
        else:
            print(
                f"[render-worker] run exited with code {code}; restarting in {restart_delay}s",
                flush=True,
            )
            time.sleep(restart_delay)
            restart_delay = min(restart_delay * 2, max_delay)


if __name__ == "__main__":
    raise SystemExit(main())

