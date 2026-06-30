from __future__ import annotations

import tomllib
from pathlib import Path

from pydantic import Field

from oracle.core.types import NonNegativeFloat, OracleModel, PositiveFloat


class DatabaseSettings(OracleModel):
    url: str


class StorageSettings(OracleModel):
    blob_dir: Path = Path("data/blobs")


class ToolSettings(OracleModel):
    registry_path: Path = Path("config/tools.toml")
    cache_dir: Path = Path("data/tool-cache")
    bootstrap_enabled: bool = True


class KalshiSettings(OracleModel):
    base_url: str
    demo_base_url: str
    timeout_seconds: PositiveFloat = 20.0


class LLMSettings(OracleModel):
    provider: str = "gemini"
    model: str = "gemini-3.1-pro-preview"
    base_url: str = "https://generativelanguage.googleapis.com/v1beta"
    api_key_env: str = "GEMINI_API_KEY"
    timeout_seconds: PositiveFloat = 120.0
    reasoning_effort: str = "maximum"
    temperature: NonNegativeFloat = 0.2


class ForecastingSettings(OracleModel):
    min_recommendation_edge: float = Field(default=0.02, ge=0.0, le=1.0)
    uncertainty_buffer: float = Field(default=0.01, ge=0.0, le=1.0)
    max_parallel_research_tasks: int = Field(default=12, ge=1)


class Settings(OracleModel):
    database: DatabaseSettings
    storage: StorageSettings
    tools: ToolSettings = Field(default_factory=ToolSettings)
    kalshi: KalshiSettings
    llm: LLMSettings
    forecasting: ForecastingSettings


def load_settings(path: Path = Path("config/default.toml")) -> Settings:
    with path.open("rb") as file:
        raw = tomllib.load(file)
    return Settings.model_validate(raw)
