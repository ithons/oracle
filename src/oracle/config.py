from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Final, Literal, cast

from pydantic import Field

from oracle.core.types import JsonValue, NonNegativeFloat, OracleModel, PositiveFloat
from oracle.recommendation.fees import KalshiMemberType

GEMINI_MODEL: Final = "gemini-3.6-flash"
GEMINI_THINKING_LEVEL: Final = "high"


class DatabaseSettings(OracleModel):
    url: str


class StorageSettings(OracleModel):
    blob_dir: Path = Path("data/blobs")


class ToolSettings(OracleModel):
    registry_path: Path = Path("config/tools.toml")
    cache_dir: Path = Path("data/tool-cache")
    bootstrap_enabled: bool = True
    live_api_enabled: bool = False
    live_web_enabled: bool = False
    live_mcp_enabled: bool = False
    mcp_profiles_path: Path = Path("config/mcp.toml")
    web_search_endpoint: str | None = None
    web_search_api_key_env: str | None = None


class KalshiSettings(OracleModel):
    base_url: str
    demo_base_url: str
    timeout_seconds: PositiveFloat = 20.0


class LLMSettings(OracleModel):
    provider: str = "vertex"
    model: Literal["gemini-3.6-flash"] = GEMINI_MODEL
    thinking_level: Literal["high"] = GEMINI_THINKING_LEVEL
    vertex_project: str | None = None
    vertex_project_env: str = "GOOGLE_VERTEX_PROJECT"
    vertex_location: str = "global"
    vertex_location_env: str = "GOOGLE_VERTEX_LOCATION"
    vertex_quota_project: str | None = None
    vertex_quota_project_env: str = "GOOGLE_VERTEX_QUOTA_PROJECT"
    vertex_base_url: str | None = None
    timeout_seconds: PositiveFloat = 120.0
    max_retries: int = Field(default=2, ge=0)
    retry_base_delay_seconds: NonNegativeFloat = 0.5


class ForecastingSettings(OracleModel):
    min_recommendation_edge: float = Field(default=0.02, ge=0.0, le=1.0)
    uncertainty_buffer: float = Field(default=0.01, ge=0.0, le=1.0)
    order_quantity: PositiveFloat = 1.0
    max_quote_age_seconds: PositiveFloat = 60.0
    kalshi_member_type: KalshiMemberType = KalshiMemberType.NON_DIRECT
    agent_registry_path: Path = Path("config/agents.toml")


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


def build_settings_snapshot(settings: Settings) -> dict[str, JsonValue]:
    payload = cast(dict[str, JsonValue], settings.model_dump(mode="json"))
    return cast(dict[str, JsonValue], _redact_snapshot_value(payload, ()))


_REDACTED_CONFIG_PATHS = {
    ("database", "url"),
}
_SENSITIVE_KEY_PARTS = ("password", "secret", "token", "api_key", "credential")


def _redact_snapshot_value(value: JsonValue, path: tuple[str, ...]) -> JsonValue:
    if isinstance(value, dict):
        return {
            key: (
                "<redacted>"
                if _should_redact_config_key((*path, key))
                else _redact_snapshot_value(child, (*path, key))
            )
            for key, child in value.items()
        }
    if isinstance(value, list):
        return [_redact_snapshot_value(child, path) for child in value]
    return value


def _should_redact_config_key(path: tuple[str, ...]) -> bool:
    if path in _REDACTED_CONFIG_PATHS:
        return True
    key = path[-1].lower()
    if key.endswith("_env"):
        return False
    return any(part in key for part in _SENSITIVE_KEY_PARTS)
