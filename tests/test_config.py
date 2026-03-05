from __future__ import annotations

from pathlib import Path

from media_pipeline.config import load_app_config


def test_blank_media_pipeline_db_path_env_falls_back_to_mock_url(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MEDIA_PIPELINE_DB_PATH", raising=False)

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "\n".join(
            [
                "legal:",
                "  require_explicit_permission: true",
                "  permission_acknowledged: true",
                "database:",
                "  path: pipeline.db",
                "telegram:",
                "  mode: user",
                "  channel: \"-1001854785121\"",
                "  allowed_channels:",
                "    - \"-1001854785121\"",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    env_path = tmp_path / ".env"
    env_path.write_text("MEDIA_PIPELINE_DB_PATH=\n", encoding="utf-8")

    cfg = load_app_config(
        config_path=config_path,
        env_path=env_path,
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )

    assert cfg.database.url.startswith("mongomock://")
    assert cfg.database.url.endswith(str((tmp_path / "pipeline.db").resolve()))


def test_relative_db_env_does_not_override_absolute_config_path(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("MEDIA_PIPELINE_DB_PATH", "pipeline.db")

    config_path = tmp_path / "config.railway.yaml"
    config_path.write_text(
        "\n".join(
            [
                "legal:",
                "  require_explicit_permission: true",
                "  permission_acknowledged: true",
                "database:",
                "  path: /data/pipeline.db",
                "telegram:",
                "  mode: user",
                "  channel: \"-1001854785121\"",
                "  allowed_channels:",
                "    - \"-1001854785121\"",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = load_app_config(
        config_path=config_path,
        env_path=tmp_path / ".env",
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )

    assert cfg.database.url.startswith("mongomock://")
    assert cfg.database.url.replace("\\", "/").endswith("/data/pipeline.db")
    assert cfg.database.name == "media_pipeline"


def test_telethon_session_string_loaded_from_env(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("TELETHON_SESSION_STRING", "  abc123  ")

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "\n".join(
            [
                "legal:",
                "  require_explicit_permission: true",
                "  permission_acknowledged: true",
                "database:",
                "  path: pipeline.db",
                "telegram:",
                "  mode: user",
                "  channel: \"-1001854785121\"",
                "  allowed_channels:",
                "    - \"-1001854785121\"",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = load_app_config(
        config_path=config_path,
        env_path=tmp_path / ".env",
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )

    assert cfg.telegram_secrets.session_string == "abc123"


def test_telegram_download_min_free_bytes_env_override(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("TELEGRAM_DOWNLOAD_MIN_FREE_BYTES", "0")

    config_path = tmp_path / "config.railway.yaml"
    config_path.write_text(
        "\n".join(
            [
                "legal:",
                "  require_explicit_permission: true",
                "  permission_acknowledged: true",
                "database:",
                "  path: /data/pipeline.db",
                "telegram:",
                "  mode: user",
                "  channel: \"-1001854785121\"",
                "  allowed_channels:",
                "    - \"-1001854785121\"",
                "  download_min_free_bytes: 1073741824",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = load_app_config(
        config_path=config_path,
        env_path=tmp_path / ".env",
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )

    assert cfg.telegram.download_min_free_bytes == 0


def test_bunny_short_collection_env_settings_are_loaded(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("BUNNY_API_KEY", "secret")
    monkeypatch.setenv("BUNNY_MEDIA_LIBRARY_ID", "595425")
    monkeypatch.setenv("BUNNY_SHORTS_LIBRARY_ID", "595426")
    monkeypatch.setenv("BUNNY_MEDIA_COLLECTION_ID", "Videos")
    monkeypatch.setenv("BUNNY_SHORTS_COLLECTION_ID", "short-videos")
    monkeypatch.setenv("SHORT_VIDEO_MAX_DURATION_SECONDS", "150")

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "\n".join(
            [
                "legal:",
                "  require_explicit_permission: true",
                "  permission_acknowledged: true",
                "database:",
                "  path: pipeline.db",
                "telegram:",
                "  mode: user",
                "  channel: \"-1001854785121\"",
                "  allowed_channels:",
                "    - \"-1001854785121\"",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    cfg = load_app_config(
        config_path=config_path,
        env_path=tmp_path / ".env",
        enforce_legal_gate=False,
        require_runtime_secrets=False,
    )

    assert cfg.cdn.bunny_stream is not None
    assert cfg.cdn.bunny_stream.media_library_id == 595425
    assert cfg.cdn.bunny_stream.shorts_library_id == 595426
    assert cfg.cdn.bunny_stream.shorts_collection_id == "short-videos"
    assert cfg.cdn.bunny_stream.short_video_max_duration_seconds == 150
