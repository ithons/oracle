from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
    build_settings_snapshot,
)


def test_llm_settings_fix_supported_model_and_thinking_level() -> None:
    settings = LLMSettings()

    assert settings.model == "gemini-3.6-flash"
    assert settings.thinking_level == "high"

    with pytest.raises(ValidationError):
        LLMSettings.model_validate({"model": "unsupported-model"})

    with pytest.raises(ValidationError):
        LLMSettings.model_validate({"thinking_level": "medium"})


def test_build_settings_snapshot_redacts_database_url_and_keeps_env_names(
    tmp_path: Path,
) -> None:
    settings = Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///data/oracle.sqlite3"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(cache_dir=tmp_path / "cache"),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://demo.kalshi.test/trade-api/v2",
        ),
        llm=LLMSettings(
            vertex_project_env="GOOGLE_VERTEX_PROJECT",
            vertex_location_env="GOOGLE_VERTEX_LOCATION",
        ),
        forecasting=ForecastingSettings(),
    )

    payload = build_settings_snapshot(settings)
    database_payload = payload["database"]
    llm_payload = payload["llm"]

    assert isinstance(database_payload, dict)
    assert isinstance(llm_payload, dict)
    assert database_payload["url"] == "<redacted>"
    assert llm_payload["vertex_project_env"] == "GOOGLE_VERTEX_PROJECT"
    assert llm_payload["vertex_location_env"] == "GOOGLE_VERTEX_LOCATION"
