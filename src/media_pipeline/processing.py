from __future__ import annotations

import asyncio
import json
import logging
import shutil
import subprocess
from pathlib import Path
from typing import Any

from .config import AppConfig
from .types import ProcessResult
from .utils import sanitize_filename, safe_join, sha256_file


class MediaProcessor:
    def __init__(self, cfg: AppConfig, logger: logging.Logger) -> None:
        self._cfg = cfg
        self._logger = logger
        self._ffmpeg_path = shutil.which("ffmpeg")
        self._ffprobe_path = shutil.which("ffprobe")
        self._transcode_limiter = asyncio.Semaphore(cfg.processing.transcode.max_parallel)
        self._warned_no_ffmpeg = False
        self._warned_no_ffprobe = False

    async def process_file(self, input_path: Path, job: dict[str, Any]) -> ProcessResult:
        message_id = int(job["telegram_message_id"])
        preferred_name = sanitize_filename(
            job.get("original_filename"),
            fallback=f"{message_id}{input_path.suffix or '.bin'}",
        )
        processing_name = f"{message_id}_{preferred_name}"
        processing_path = safe_join(self._cfg.paths.processing, processing_name)

        if input_path.resolve() != processing_path:
            processing_path.parent.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(shutil.move, str(input_path), str(processing_path))

        metadata = await self._extract_metadata(processing_path)
        sha = await asyncio.to_thread(sha256_file, processing_path)

        output_path: Path
        bundle_dir: Path | None = None
        if self._cfg.processing.transcode.enabled:
            if self._cfg.processing.transcode.format == "hls":
                output_path, bundle_dir = await self._transcode_hls(processing_path)
            else:
                output_path = await self._transcode_mp4(processing_path)
            if processing_path.exists() and processing_path != output_path:
                await asyncio.to_thread(processing_path.unlink)
        else:
            output_path = safe_join(self._cfg.paths.ready, processing_path.name)
            output_path.parent.mkdir(parents=True, exist_ok=True)
            if processing_path.resolve() != output_path:
                await asyncio.to_thread(shutil.move, str(processing_path), str(output_path))

        thumbnail_path = await self._maybe_thumbnail(source_file=output_path if output_path.is_file() else None, job_id=message_id)
        file_size = self._calculate_output_size(output_path=output_path, bundle_dir=bundle_dir)
        return ProcessResult(
            output_path=output_path,
            bundle_dir=bundle_dir,
            sha256=sha,
            file_size=file_size,
            duration=metadata.get("duration"),
            width=metadata.get("width"),
            height=metadata.get("height"),
            thumbnail_path=thumbnail_path,
        )

    async def _extract_metadata(self, path: Path) -> dict[str, Any]:
        if not self._cfg.processing.extract_metadata:
            return {}
        if not self._ffprobe_path:
            if not self._warned_no_ffprobe:
                self._warned_no_ffprobe = True
                self._logger.warning("ffprobe not found; metadata extraction is disabled.")
            return {}

        def run_probe() -> dict[str, Any]:
            command = [
                self._ffprobe_path or "ffprobe",
                "-v",
                "quiet",
                "-print_format",
                "json",
                "-show_format",
                "-show_streams",
                str(path),
            ]
            process = subprocess.run(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                check=False,
            )
            if process.returncode != 0:
                raise RuntimeError(f"ffprobe failed: {process.stderr.strip()}")
            payload = json.loads(process.stdout or "{}")
            streams = payload.get("streams", [])
            video_stream = next((s for s in streams if s.get("codec_type") == "video"), {})
            fmt = payload.get("format", {})
            duration_raw = video_stream.get("duration") or fmt.get("duration")
            duration = float(duration_raw) if duration_raw not in (None, "") else None
            width = int(video_stream["width"]) if video_stream.get("width") not in (None, "") else None
            height = int(video_stream["height"]) if video_stream.get("height") not in (None, "") else None
            return {"duration": duration, "width": width, "height": height}

        try:
            return await asyncio.to_thread(run_probe)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("Metadata extraction failed for %s: %s", path, str(exc))
            return {}

    async def _maybe_thumbnail(self, source_file: Path | None, job_id: int) -> Path | None:
        if not self._cfg.processing.generate_thumbnail:
            return None
        if not source_file or not source_file.exists():
            return None
        if not self._ffmpeg_path:
            if not self._warned_no_ffmpeg:
                self._warned_no_ffmpeg = True
                self._logger.warning("ffmpeg not found; thumbnail and transcode features are disabled.")
            return None

        thumbnail_name = sanitize_filename(f"{job_id}_{source_file.stem}_thumb.jpg", fallback=f"{job_id}_thumb.jpg")
        thumbnail_path = safe_join(self._cfg.paths.ready, thumbnail_name)
        thumbnail_path.parent.mkdir(parents=True, exist_ok=True)
        command = [
            self._ffmpeg_path,
            "-y",
            "-ss",
            str(self._cfg.processing.thumbnail_second),
            "-i",
            str(source_file),
            "-frames:v",
            "1",
            "-q:v",
            "2",
            str(thumbnail_path),
        ]
        try:
            await self._run_command(command)
        except Exception as exc:  # noqa: BLE001
            self._logger.warning("Thumbnail generation failed for %s: %s", source_file, str(exc))
            return None
        return thumbnail_path

    async def _transcode_mp4(self, input_path: Path) -> Path:
        if not self._ffmpeg_path:
            if not self._warned_no_ffmpeg:
                self._warned_no_ffmpeg = True
                self._logger.warning("ffmpeg not found; skipping transcode.")
            output = safe_join(self._cfg.paths.ready, input_path.name)
            output.parent.mkdir(parents=True, exist_ok=True)
            await asyncio.to_thread(shutil.move, str(input_path), str(output))
            return output

        output_name = sanitize_filename(f"{input_path.stem}.mp4", fallback=f"{input_path.stem}.mp4")
        output_path = safe_join(self._cfg.paths.ready, output_name)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        command = [
            self._ffmpeg_path,
            "-y",
            "-i",
            str(input_path),
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "23",
            "-c:a",
            "aac",
            "-movflags",
            "+faststart",
            str(output_path),
        ]
        async with self._transcode_limiter:
            await self._run_command(command)
        return output_path

    async def _transcode_hls(self, input_path: Path) -> tuple[Path, Path]:
        if not self._ffmpeg_path:
            raise RuntimeError("ffmpeg is required for HLS transcoding but was not found")

        base_name = sanitize_filename(f"{input_path.stem}_hls", fallback=f"{input_path.stem}_hls")
        bundle_dir = safe_join(self._cfg.paths.ready, base_name)
        bundle_dir.mkdir(parents=True, exist_ok=True)
        playlist_path = bundle_dir / "index.m3u8"
        segment_pattern = bundle_dir / "segment_%03d.ts"
        command = [
            self._ffmpeg_path,
            "-y",
            "-i",
            str(input_path),
            "-c:v",
            "libx264",
            "-preset",
            "veryfast",
            "-crf",
            "23",
            "-c:a",
            "aac",
            "-f",
            "hls",
            "-hls_time",
            "6",
            "-hls_playlist_type",
            "vod",
            "-hls_segment_filename",
            str(segment_pattern),
            str(playlist_path),
        ]
        async with self._transcode_limiter:
            await self._run_command(command)
        return playlist_path, bundle_dir

    async def _run_command(self, command: list[str]) -> None:
        def run() -> None:
            process = subprocess.run(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                check=False,
            )
            if process.returncode != 0:
                err_tail = (process.stderr or "").strip().splitlines()[-5:]
                raise RuntimeError(" | ".join(err_tail))

        await asyncio.to_thread(run)

    def _calculate_output_size(self, output_path: Path, bundle_dir: Path | None) -> int:
        if bundle_dir and bundle_dir.exists():
            return sum(file.stat().st_size for file in bundle_dir.rglob("*") if file.is_file())
        if output_path.exists() and output_path.is_file():
            return int(output_path.stat().st_size)
        return 0

