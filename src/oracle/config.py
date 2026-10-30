from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Final, Literal, cast, get_args

from pydantic import Field

from oracle.core.types import JsonValue, NonNegativeFloat, OracleModel, PositiveFloat
from oracle.venue.kalshi.fees import KalshiMemberType
from oracle.workspace import (
    PackagedAssets,
    RuntimeLayout,
    canonical_workspace_root,
    default_config_source,
    explicit_config_source,
    resolve_input_source,
    resolve_sqlite_database,
    resolve_workspace_state_path,
    workspace_paths,
)

# gemini-3.6-flash retires on Vertex on 2026-11-19. New provider starts use the
# current model; journal rows keep validating against every model ever authorized.
GeminiModel = Literal["gemini-3.8-flash"]
HistoricalGeminiModel = Literal["gemini-3.6-flash", "gemini-3.8-flash"]
GeminiThinkingLevel = Literal["high"]
VertexLocation = Literal["global"]

GEMINI_MODEL: Final[GeminiModel] = "gemini-3.8-flash"
HISTORICAL_GEMINI_MODELS: Final[tuple[str, ...]] = get_args(HistoricalGeminiModel)
GEMINI_THINKING_LEVEL: Final[GeminiThinkingLevel] = "high"
VERTEX_LOCATION: Final[VertexLocation] = "global"


class DatabaseSettings(OracleModel):
    url: str


class StorageSettings(OracleModel):
    blob_dir: Path = Path("data/blobs")


class ToolSettings(OracleModel):
    registry_path: Path = Path("config/tools.toml")
    cache_dir: Path = Path("data/tool-cache")
    live_api_enabled: bool = False
    live_web_enabled: bool = False
    firecrawl_api_key_env: str = "FIRECRAWL_API_KEY"
    # Must outlast the 15s server-side scrape timeout sent with every request.
    firecrawl_timeout_seconds: PositiveFloat = Field(default=20.0, gt=15.0)


class KalshiSettings(OracleModel):
    base_url: str
    demo_base_url: str
    timeout_seconds: PositiveFloat = 20.0
    # Every public REST request this process makes, across all loops, shares this rate.
    requests_per_second: PositiveFloat = 2.0
    demo_api_key_id_env: str = "ORACLE_KALSHI_DEMO_API_KEY_ID"
    demo_credentials_path: Path = Path("~/.config/oracle/kalshi-demo.key")
    production_api_key_id_env: str = "ORACLE_KALSHI_PRODUCTION_API_KEY_ID"
    production_credentials_path: Path = Path("~/.config/oracle/kalshi-production.key")


class LLMSettings(OracleModel):
    provider: str = "vertex"
    model: GeminiModel = GEMINI_MODEL
    thinking_level: GeminiThinkingLevel = GEMINI_THINKING_LEVEL
    vertex_project: str | None = None
    vertex_project_env: str = "GOOGLE_VERTEX_PROJECT"
    vertex_location: VertexLocation = VERTEX_LOCATION
    vertex_location_env: str = "GOOGLE_VERTEX_LOCATION"
    vertex_quota_project: str | None = None
    vertex_quota_project_env: str = "GOOGLE_VERTEX_QUOTA_PROJECT"
    timeout_seconds: PositiveFloat = 120.0
    max_retries: int = Field(default=2, ge=0)
    retry_base_delay_seconds: NonNegativeFloat = 0.5
    max_input_bytes: int = Field(default=200_000, ge=1, le=200_000)
    # HIGH thinking left 3.6 calls at up to 6,624 of 8,192 output tokens; 3.8 may think longer.
    max_output_tokens: int = Field(default=32_768, ge=1, le=65_536)


class ForecastingSettings(OracleModel):
    min_recommendation_edge: float = Field(default=0.02, ge=0.0, le=1.0)
    uncertainty_buffer: float = Field(default=0.01, ge=0.0, le=1.0)
    order_quantity: PositiveFloat = 1.0
    max_quote_age_seconds: PositiveFloat = 60.0
    kalshi_member_type: KalshiMemberType = KalshiMemberType.NON_DIRECT
    agent_registry_path: Path = Path("config/agents.toml")
    prompt_dir: Path = Path("prompts")


class Settings(OracleModel):
    database: DatabaseSettings
    storage: StorageSettings
    tools: ToolSettings = Field(default_factory=ToolSettings)
    kalshi: KalshiSettings
    llm: LLMSettings
    forecasting: ForecastingSettings


def load_runtime_layout(
    path: Path | None = None,
    *,
    workspace: Path | None = None,
    create_workspace: bool = False,
) -> RuntimeLayout:
    workspace_root = canonical_workspace_root(workspace, create=create_workspace)
    assets = PackagedAssets.discover()
    config_source = (
        explicit_config_source(path, workspace_root)
        if path is not None
        else default_config_source(workspace_root, assets)
    )
    with config_source.path.open("rb") as file:
        raw = tomllib.load(file)
    settings = Settings.model_validate(raw)
    database_url, database_source = resolve_sqlite_database(
        settings.database.url,
        workspace_root,
    )
    blob_source = resolve_workspace_state_path(settings.storage.blob_dir, workspace_root)
    cache_source = resolve_workspace_state_path(settings.tools.cache_dir, workspace_root)
    tool_source = resolve_input_source(
        settings.tools.registry_path,
        workspace_root=workspace_root,
        assets_root=assets.root,
    )
    agent_source = resolve_input_source(
        settings.forecasting.agent_registry_path,
        workspace_root=workspace_root,
        assets_root=assets.root,
    )
    prompt_source = resolve_input_source(
        settings.forecasting.prompt_dir,
        workspace_root=workspace_root,
        assets_root=assets.root,
    )
    tools = settings.tools.model_copy(
        update={
            "registry_path": tool_source.path,
            "cache_dir": cache_source.path,
        }
    )
    forecasting = settings.forecasting.model_copy(
        update={
            "agent_registry_path": agent_source.path,
            "prompt_dir": prompt_source.path,
        }
    )
    resolved_settings = settings.model_copy(
        update={
            "database": settings.database.model_copy(update={"url": database_url}),
            "storage": settings.storage.model_copy(update={"blob_dir": blob_source.path}),
            "tools": tools,
            "forecasting": forecasting,
        }
    )
    return RuntimeLayout(
        settings=resolved_settings,
        assets=assets,
        workspace=workspace_paths(
            root=workspace_root,
            database=database_source,
            blob_store=blob_source,
            tool_cache=cache_source,
        ),
        settings_config=config_source,
        tool_registry=tool_source,
        agent_roster=agent_source,
        prompts=prompt_source,
    )


def load_settings(
    path: Path | None = None,
    *,
    workspace: Path | None = None,
    create_workspace: bool = False,
) -> Settings:
    return load_runtime_layout(
        path,
        workspace=workspace,
        create_workspace=create_workspace,
    ).settings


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
