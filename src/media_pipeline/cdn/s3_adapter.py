from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import quote

import boto3

from ..config import S3Config
from ..types import UploadResult
from .base import CdnAdapter


class S3CdnAdapter(CdnAdapter):
    def __init__(self, cfg: S3Config) -> None:
        self._cfg = cfg
        self._client = boto3.client(
            "s3",
            region_name=cfg.region,
            endpoint_url=cfg.endpoint_url or None,
            aws_access_key_id=cfg.access_key_id,
            aws_secret_access_key=cfg.secret_access_key,
        )

    def _build_public_url(self, key: str) -> str:
        escaped_key = quote(key)
        if self._cfg.public_base_url:
            return f"{self._cfg.public_base_url.rstrip('/')}/{escaped_key}"
        if self._cfg.endpoint_url:
            return f"{self._cfg.endpoint_url.rstrip('/')}/{self._cfg.bucket}/{escaped_key}"
        return f"https://{self._cfg.bucket}.s3.{self._cfg.region}.amazonaws.com/{escaped_key}"

    def upload_file(self, local_path: Path, remote_key: str, metadata: dict[str, Any]) -> UploadResult:
        clean_meta = {str(k): str(v) for k, v in metadata.items() if v is not None}
        extra_args: dict[str, Any] = {"Metadata": clean_meta}
        with local_path.open("rb") as handle:
            self._client.upload_fileobj(
                handle,
                self._cfg.bucket,
                remote_key,
                ExtraArgs=extra_args,
            )
        return UploadResult(public_url=self._build_public_url(remote_key), cdn_id=remote_key)

    def close(self) -> None:
        return None
