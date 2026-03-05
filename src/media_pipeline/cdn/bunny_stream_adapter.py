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

    def _access_key_for_library(self, library_id: int) -> str:
        if library_id == int(self._cfg.shorts_library_id):
            return self._cfg.shorts_api_key or self._cfg.media_api_key or self._cfg.api_key
        return self._cfg.media_api_key or self._cfg.shorts_api_key or self._cfg.api_key

    def _headers(self, *, library_id: int) -> dict[str, str]:
        access_key = self._access_key_for_library(library_id)
        if not access_key:
            raise RuntimeError(
                "Missing Bunny API key. Set BUNNY_MEDIA_API_KEY/BUNNY_SHORTS_API_KEY or BUNNY_API_KEY fallback."
            )
        return {
            "AccessKey": access_key,
            "Accept": "application/json",
        }

    def upload_file(self, local_path: Path, remote_key: str, metadata: dict[str, Any]) -> UploadResult:
        title = str(metadata.get("title") or Path(remote_key).stem or local_path.stem)
        title = title[:180]

        selected_library_id = int(
            metadata.get("library_id_override") or self._cfg.media_library_id
        )
        create_payload: dict[str, Any] = {"title": title}
        has_collection_override = "collection_id_override" in metadata
        if has_collection_override:
            override_value = str(metadata.get("collection_id_override") or "").strip()
            if override_value:
                create_payload["collectionId"] = override_value
        else:
            default_collection = self._cfg.media_collection_id
            if selected_library_id == self._cfg.shorts_library_id:
                default_collection = self._cfg.shorts_collection_id or default_collection
            if default_collection:
                create_payload["collectionId"] = default_collection

        create_url = f"{self._base_url}/library/{selected_library_id}/videos"
        create_response = self._session.post(
            create_url,
            headers={**self._headers(library_id=selected_library_id), "Content-Type": "application/json"},
            json=create_payload,
            timeout=60,
        )
        create_response.raise_for_status()
        created = create_response.json()
        video_id = created.get("guid")
        if not video_id:
            raise RuntimeError(f"Bunny Stream create-video response missing guid: {created}")

        upload_url = f"{self._base_url}/library/{selected_library_id}/videos/{video_id}"
        with local_path.open("rb") as handle:
            upload_response = self._session.put(
                upload_url,
                headers={**self._headers(library_id=selected_library_id), "Content-Type": "application/octet-stream"},
                data=handle,
                timeout=1800,
            )
        upload_response.raise_for_status()
        upload_json = upload_response.json() if upload_response.content else {}
        if isinstance(upload_json, dict) and upload_json.get("success") is False:
            raise RuntimeError(f"Bunny Stream upload failed: {upload_json}")

        public_url = f"{self._cfg.playback_base_url.rstrip('/')}/{selected_library_id}/{video_id}"
        return UploadResult(public_url=public_url, cdn_id=video_id)

    def close(self) -> None:
        self._session.close()
