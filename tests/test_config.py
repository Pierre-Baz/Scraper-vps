from __future__ import annotations

from pathlib import Path

from media_pipeline.config import load_app_config


def test_blank_media_pipeline_db_path_env_falls_back_to_config(tmp_path: Path, monkeypatch) -> None:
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

    assert cfg.database.path == (tmp_path / "pipeline.db").resolve()
