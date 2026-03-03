from __future__ import annotations

from pathlib import Path
from typing import Any

import requests

from ..config import BunnyStreamConfig
from ..types import UploadResult
from .base import CdnAdapter


class BunnyStreamAdapter(CdnAdapter):
    def __init__(self, cfg: BunnyStreamConfig) -> None:
        self._cfg = cfg
        self._session = requests.Session()
        self._base_url = "https://video.bunnycdn.com"

    def _headers(self) -> dict[str, str]:
        return {
            "AccessKey": self._cfg.api_key,
            "Accept": "application/json",
        }

    def upload_file(self, local_path: Path, remote_key: str, metadata: dict[str, Any]) -> UploadResult:
        title = str(metadata.get("title") or Path(remote_key).stem or local_path.stem)
        title = title[:180]

        create_payload: dict[str, Any] = {"title": title}
        has_collection_override = "collection_id_override" in metadata
        if has_collection_override:
            override_value = str(metadata.get("collection_id_override") or "").strip()
            if override_value:
                create_payload["collectionId"] = override_value
        elif self._cfg.collection_id:
            create_payload["collectionId"] = self._cfg.collection_id

        create_url = f"{self._base_url}/library/{self._cfg.library_id}/videos"
        create_response = self._session.post(
            create_url,
            headers={**self._headers(), "Content-Type": "application/json"},
            json=create_payload,
            timeout=60,
        )
        create_response.raise_for_status()
        created = create_response.json()
        video_id = created.get("guid")
        if not video_id:
            raise RuntimeError(f"Bunny Stream create-video response missing guid: {created}")

        upload_url = f"{self._base_url}/library/{self._cfg.library_id}/videos/{video_id}"
        with local_path.open("rb") as handle:
            upload_response = self._session.put(
                upload_url,
                headers={**self._headers(), "Content-Type": "application/octet-stream"},
                data=handle,
                timeout=1800,
            )
        upload_response.raise_for_status()
        upload_json = upload_response.json() if upload_response.content else {}
        if isinstance(upload_json, dict) and upload_json.get("success") is False:
            raise RuntimeError(f"Bunny Stream upload failed: {upload_json}")

        public_url = f"{self._cfg.playback_base_url.rstrip('/')}/{self._cfg.library_id}/{video_id}"
        return UploadResult(public_url=public_url, cdn_id=video_id)

    def close(self) -> None:
        self._session.close()
