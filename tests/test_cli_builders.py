from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from pytest import MonkeyPatch
from typer.testing import CliRunner

import oracle.cli.main as cli_main
from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
    load_settings,
)
from oracle.core.types import ForecastPhase
from oracle.evidence.schemas import EvidenceGraph
from oracle.market.schemas import ForecastQuestion
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.fees import KalshiMemberType
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.readiness import real_forecast_mode_blockers
from oracle.services.runtime import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    RuntimeConfigurationError,
    build_forecasting_engine,
    build_llm_client,
    build_recommendation_config,
    build_research_engine,
    build_research_tools,
    paid_runtime_input_blockers,
)
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolSpec
from oracle.tools.web import FirecrawlScrapeTool, FirecrawlSearchTool


async def test_build_research_engine_uses_configured_tool_cache(tmp_path: Path) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text(
        """
[[tools]]
id = "web_search"
domain = "general"
aliases = ["web"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    engine = build_research_engine(
        ResearchEngineChoice.DETERMINISTIC,
        settings,
        BlobStore(settings.storage.blob_dir),
    )
    plan = ResearchPlan(
        market_ticker="KXABC-26DEC31-T1",
        tasks=(
            ResearchTask(
                task_id="task_1",
                question="Find current evidence.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("web",),
                dedup_key="KXABC-26DEC31-T1:current",
            ),
        ),
    )

    first = await engine.gather(plan)
    second = await engine.gather(plan)

    assert first.fetches[0].metadata["tool_cache_hit"] is False
    assert second.fetches[0].metadata["tool_cache_hit"] is True
    assert any(settings.tools.cache_dir.iterdir())


async def test_build_forecasting_engine_uses_configured_agent_roster(tmp_path: Path) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    agents_path = tmp_path / "agents.toml"
    agents_path.write_text(
        """
[[agents]]
id = "custom_skeptic"
name = "Custom skeptic"
role = "skeptic"
weight = 0.7
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        agent_registry_path=agents_path,
    )
    engine = build_forecasting_engine(ForecastEngineChoice.DETERMINISTIC, settings)

    forecasts = await engine.blind_forecasts(
        ForecastQuestion(
            market_ticker="KXABC-26DEC31-T1",
            title="Will the event happen?",
            proposition="Will the event happen?",
            resolution_criteria="Resolves Yes if the event happens.",
            settlement_sources=("Official source",),
        ),
        EvidenceGraph(),
    )

    assert [forecast.agent_id for forecast in forecasts] == ["custom_skeptic"]
    assert forecasts[0].agent_weight == 0.7


def test_build_recommendation_config_carries_execution_settings(tmp_path: Path) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    settings = settings.model_copy(
        update={
            "forecasting": ForecastingSettings(
                min_recommendation_edge=0.03,
                uncertainty_buffer=0.015,
                order_quantity=25.0,
                max_quote_age_seconds=12.0,
                kalshi_member_type=KalshiMemberType.DIRECT,
            )
        }
    )

    recommendation_config = build_recommendation_config(settings)

    assert recommendation_config.min_edge == 0.03
    assert recommendation_config.uncertainty_buffer == 0.015
    assert recommendation_config.order_quantity == 25.0
    assert recommendation_config.max_quote_age_seconds == 12.0
    assert recommendation_config.kalshi_member_type is KalshiMemberType.DIRECT


def test_init_db_is_explicit_and_idempotent(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    database_path = tmp_path / "state" / "oracle.sqlite3"
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path).model_copy(
        update={
            "database": DatabaseSettings(
                url=f"sqlite+pysqlite:///{database_path}",
            )
        }
    )
    monkeypatch.setattr(cli_main, "load_settings", lambda: settings)

    first = CliRunner().invoke(cli_main.app, ["init-db"])
    second = CliRunner().invoke(cli_main.app, ["init-db"])

    assert first.exit_code == 0
    assert second.exit_code == 0
    assert "schema 13" in first.output
    assert database_path.is_file()


def test_live_forecast_cli_redirects_to_the_durable_workbench(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    monkeypatch.setattr(cli_main, "load_settings", lambda: settings)

    result = CliRunner().invoke(
        cli_main.app,
        ["forecast", "KXABC-26DEC31-T1"],
    )

    assert result.exit_code == 2
    assert "Live forecasts must use the durable browser workbench" in result.output
    assert "oracle gui" in result.output


def test_real_forecast_mode_blocks_smoke_test_components(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delenv("GOOGLE_VERTEX_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)

    blockers = real_forecast_mode_blockers(
        forecast_engine_choice=ForecastEngineChoice.DETERMINISTIC,
        research_engine_choice=ResearchEngineChoice.DETERMINISTIC,
        settings=settings,
    )

    assert blockers == (
        "forecasting engine is deterministic",
        "research engine is deterministic",
        "bootstrap research fallback is enabled",
        "no general research search tool is runnable",
        "missing Vertex project in llm.vertex_project, "
        "GOOGLE_VERTEX_PROJECT, or GOOGLE_CLOUD_PROJECT",
    )


def test_real_forecast_mode_rejects_enabled_but_unregistered_live_tools(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "test-project")
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        bootstrap_enabled=False,
        live_api_enabled=True,
    )

    blockers = real_forecast_mode_blockers(
        forecast_engine_choice=ForecastEngineChoice.LLM,
        research_engine_choice=ResearchEngineChoice.LLM,
        settings=settings,
    )

    assert blockers == ("no general research search tool is runnable",)


def test_real_forecast_mode_accepts_an_instantiated_live_tool(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "test-project")
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text(
        """
[[tools]]
id = "web_search"
domain = "general"
aliases = ["web", "search"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300

[[tools]]
id = "web_fetch"
domain = "retrieval"
aliases = ["fetch", "document"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        bootstrap_enabled=False,
        live_web_enabled=True,
    )

    blockers = real_forecast_mode_blockers(
        forecast_engine_choice=ForecastEngineChoice.LLM,
        research_engine_choice=ResearchEngineChoice.LLM,
        settings=settings,
    )

    assert blockers == ()


def test_real_forecast_mode_rejects_missing_firecrawl_key(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "test-project")
    monkeypatch.delenv("FIRECRAWL_API_KEY", raising=False)
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text(
        """
[[tools]]
id = "web_search"
domain = "general"
aliases = ["web", "search"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300
""".strip(),
        encoding="utf-8",
    )
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        bootstrap_enabled=False,
        live_web_enabled=True,
    )

    blockers = real_forecast_mode_blockers(
        forecast_engine_choice=ForecastEngineChoice.LLM,
        research_engine_choice=ResearchEngineChoice.LLM,
        settings=settings,
    )

    assert blockers == ("no general research search tool is runnable",)


def test_build_research_tools_uses_live_web_tools_when_enabled(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(
        tmp_path=tmp_path,
        registry_path=registry_path,
        live_api_enabled=True,
        live_web_enabled=True,
    )
    specs = (
        ToolSpec(
            tool_id="kalshi_market_metadata",
            domain="market",
            aliases=("kalshi",),
            blind_allowed=True,
            market_visible_allowed=True,
            cache_ttl_seconds=300,
        ),
        ToolSpec(
            tool_id="web_search",
            domain="general",
            aliases=("web",),
            blind_allowed=True,
            market_visible_allowed=True,
            cache_ttl_seconds=300,
        ),
        ToolSpec(
            tool_id="web_fetch",
            domain="general",
            aliases=("fetch",),
            blind_allowed=True,
            market_visible_allowed=True,
            cache_ttl_seconds=300,
        ),
    )

    tools = build_research_tools(settings, specs)

    assert [type(tool) for tool in tools] == [
        KalshiMarketMetadataTool,
        FirecrawlSearchTool,
        FirecrawlScrapeTool,
    ]


def test_default_paid_runtime_exposes_exact_blind_tool_set(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    settings = load_settings()
    runtime_inputs = capture_runtime_inputs(settings)

    tools = build_research_tools(
        settings,
        runtime_inputs.tool_registry.allowed_for_phase(ForecastPhase.BLIND),
        runtime_inputs=runtime_inputs,
    )

    assert {tool.spec.tool_id for tool in tools} == {
        "kalshi_market_metadata",
        "web_fetch",
        "web_search",
    }


def test_paid_runtime_rejects_regional_location_before_credential_provider(
    monkeypatch: MonkeyPatch,
) -> None:
    settings = load_settings()
    runtime_inputs = capture_runtime_inputs(settings)
    regional_inputs = replace(
        runtime_inputs,
        provider_routing=replace(
            runtime_inputs.provider_routing,
            vertex_project="test-project",
            vertex_location="us-central1",
        ),
    )
    provider_calls = 0

    def build_credential_provider(**kwargs: object) -> object:
        nonlocal provider_calls
        del kwargs
        provider_calls += 1
        return object()

    monkeypatch.setattr(
        "oracle.services.runtime.GCloudADCAccessTokenProvider",
        build_credential_provider,
    )

    blockers = paid_runtime_input_blockers(settings, regional_inputs)

    assert "captured runtime does not use Vertex location 'global'" in blockers
    with pytest.raises(
        RuntimeConfigurationError,
        match=r"gemini-3\.6-flash requires Vertex location 'global'",
    ):
        build_llm_client(settings, runtime_inputs=regional_inputs)
    assert provider_calls == 0


def test_paid_runtime_rejects_extra_configured_direct_tool(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    registry_path = tmp_path / "tools.toml"
    registry_path.write_bytes(
        Path("config/tools.toml").read_bytes()
        + b"""

[[tools]]
id = "wikipedia_summary"
domain = "general"
aliases = ["wikipedia"]
blind_allowed = true
market_visible_allowed = true
cache_ttl_seconds = 300
"""
    )
    settings = load_settings()
    settings = settings.model_copy(
        update={
            "tools": settings.tools.model_copy(update={"registry_path": registry_path})
        }
    )
    runtime_inputs = capture_runtime_inputs(settings)

    blockers = paid_runtime_input_blockers(settings, runtime_inputs)

    assert (
        "captured runtime has extra configured blind tools: wikipedia_summary"
        in blockers
    )
    assert not any("extra runnable blind tools" in blocker for blocker in blockers)


def _settings(
    *,
    tmp_path: Path,
    registry_path: Path,
    agent_registry_path: Path | None = None,
    bootstrap_enabled: bool = True,
    live_api_enabled: bool = False,
    live_web_enabled: bool = False,
) -> Settings:
    return Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            registry_path=registry_path,
            cache_dir=tmp_path / "tool-cache",
            bootstrap_enabled=bootstrap_enabled,
            live_api_enabled=live_api_enabled,
            live_web_enabled=live_web_enabled,
        ),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://kalshi-demo.test/trade-api/v2",
        ),
        llm=LLMSettings(),
        forecasting=ForecastingSettings(
            agent_registry_path=agent_registry_path or Path("config/agents.toml")
        ),
    )
