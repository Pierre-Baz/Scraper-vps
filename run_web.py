from __future__ import annotations

import os
import signal
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent


def _terminate_process(proc: subprocess.Popen[bytes | str] | None, *, timeout: float = 15.0) -> None:
    if proc is None or proc.poll() is not None:
        return

    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5.0)


def main() -> int:
    python_exe = sys.executable
    config_path = os.getenv("PIPELINE_CONFIG_PATH")
    if not config_path:
        config_path = "config.render.yaml" if (ROOT / "config.render.yaml").exists() else "config.yaml"
    env_path = os.getenv("PIPELINE_ENV_PATH")
    if not env_path and (ROOT / ".env").exists():
        env_path = ".env"

    pipeline_cmd: list[str] = [python_exe, "main.py"]
    if config_path:
        pipeline_cmd.extend(["--config", config_path])
    if env_path:
        pipeline_cmd.extend(["--env", env_path])
    pipeline_cmd.append("run")

    health_cmd = [python_exe, "health_server.py"]
    print(f"[run_web] pipeline command: {' '.join(pipeline_cmd)}", flush=True)
    print(f"[run_web] health command: {' '.join(health_cmd)}", flush=True)

    health_proc: subprocess.Popen[str] | None = None
    pipeline_proc: subprocess.Popen[str] | None = None

    def _handle_signal(signum: int, _frame: object) -> None:
        print(f"[run_web] received signal {signum}, shutting down...", flush=True)
        _terminate_process(pipeline_proc)
        _terminate_process(health_proc)
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        health_proc = subprocess.Popen(health_cmd, cwd=str(ROOT))
        pipeline_proc = subprocess.Popen(pipeline_cmd, cwd=str(ROOT))
        pipeline_exit_code = pipeline_proc.wait()
        return int(pipeline_exit_code)
    finally:
        _terminate_process(health_proc)
        _terminate_process(pipeline_proc)


if __name__ == "__main__":
    raise SystemExit(main())
