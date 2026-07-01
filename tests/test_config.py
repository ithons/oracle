from __future__ import annotations

from pathlib import Path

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


def test_build_settings_snapshot_redacts_database_url_and_keeps_env_names(
    tmp_path: Path,
) -> None:
    settings = Settings(
        database=DatabaseSettings(url="postgresql://user:password@localhost/oracle"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(cache_dir=tmp_path / "cache"),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://demo.kalshi.test/trade-api/v2",
        ),
        llm=LLMSettings(api_key_env="GEMINI_API_KEY"),
        forecasting=ForecastingSettings(),
    )

    payload = build_settings_snapshot(settings)
    database_payload = payload["database"]
    llm_payload = payload["llm"]

    assert isinstance(database_payload, dict)
    assert isinstance(llm_payload, dict)
    assert database_payload["url"] == "<redacted>"
    assert llm_payload["api_key_env"] == "GEMINI_API_KEY"
