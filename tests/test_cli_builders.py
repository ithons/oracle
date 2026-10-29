from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import TypeVar, cast

import pytest
from pydantic import BaseModel
from pytest import MonkeyPatch
from typer.core import TyperGroup
from typer.main import get_command
from typer.testing import CliRunner

import oracle.cli.main as cli_main
import oracle.services.runtime as runtime_service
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
from oracle.core.types import ForecastPhase, JsonValue
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.drafts import ForecastDraft
from oracle.llm.gemini import ADCCredentialBinding
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import MIGRATIONS
from oracle.providers.runtime import ProviderAttemptJournal
from oracle.research.drafts import EvidenceGraphDraft
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.readiness import real_forecast_mode_blockers
from oracle.services.runtime import (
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
from oracle.venue.kalshi.fees import KalshiMemberType
from oracle.venue.kalshi.rest import KalshiClient
from oracle.venue.kalshi.schemas import ForecastQuestion
from tests.support.kalshi_fixtures import BASE_URL, RECORDED_AT, RecordedKalshi
from tests.support.research_tool import SyntheticResearchTool

T = TypeVar("T", bound=BaseModel)


async def test_build_research_engine_uses_configured_tool_cache(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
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
    runtime_inputs = capture_runtime_inputs(settings)
    spec = runtime_inputs.tool_registry.get("web_search")
    monkeypatch.setattr(
        runtime_service,
        "build_research_tools",
        lambda *args, **kwargs: (SyntheticResearchTool(spec),),
    )
    engine = build_research_engine(
        settings,
        BlobStore(settings.storage.blob_dir),
        llm_client=_BuilderLLMClient(),
        runtime_inputs=runtime_inputs,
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
    first_trace = engine.tool_results
    second = await engine.gather(plan)
    second_trace = engine.tool_results

    assert first.fetches[0].metadata["tool_cache_hit"] is False
    assert second.fetches[0].metadata["tool_cache_hit"] is True
    assert not first_trace[0].cached
    assert second_trace[0].cached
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
    runtime_inputs = capture_runtime_inputs(settings)
    engine = build_forecasting_engine(
        settings,
        llm_client=_BuilderLLMClient(),
        runtime_inputs=runtime_inputs,
    )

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


class _BuilderLLMClient:
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        del prompt_name, prompt_version, messages, metadata
        if response_model is ForecastDraft:
            return cast(
                T,
                ForecastDraft(
                    probability=0.5,
                    interval_lower=0.4,
                    interval_upper=0.6,
                    confidence=0.5,
                    reasoning_summary="Test-only structured forecast.",
                ),
            )
        if response_model is EvidenceGraphDraft:
            return cast(T, EvidenceGraphDraft())
        raise AssertionError(f"unexpected response model: {response_model}")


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
    monkeypatch.setattr(
        cli_main,
        "_load_cli_layout",
        lambda _workspace, *, create_workspace=False: SimpleNamespace(settings=settings),
    )

    first = CliRunner().invoke(cli_main.app, ["init-db"])
    second = CliRunner().invoke(cli_main.app, ["init-db"])

    assert first.exit_code == 0
    assert second.exit_code == 0
    assert f"schema {MIGRATIONS[-1].version}" in first.output
    assert database_path.is_file()


def test_campaign_scan_dry_run_ranks_recorded_markets_without_a_database(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    recorded = RecordedKalshi()
    monkeypatch.setattr(
        cli_main,
        "_load_cli_layout",
        lambda _workspace, *, create_workspace=False: SimpleNamespace(settings=settings),
    )
    monkeypatch.setattr(cli_main, "utc_now", lambda: RECORDED_AT)
    monkeypatch.setattr(
        cli_main,
        "KalshiClient",
        lambda *_args, **_kwargs: KalshiClient(BASE_URL, transport=recorded.transport),
    )

    refused = CliRunner().invoke(cli_main.app, ["campaign", "scan"])
    result = CliRunner().invoke(
        cli_main.app,
        ["campaign", "scan", "--dry-run", "--top", "2", "--exclude-series", "KXNFLGAME"],
    )

    assert refused.exit_code != 0
    assert result.exit_code == 0, result.output
    assert "eligible candidates: 4" in result.output
    assert " 1. KXNBAGAME-26OCT22" in result.output
    assert " 3. " not in result.output
    assert not (tmp_path / "state").exists()


def test_public_cli_contains_only_owner_runtime_commands() -> None:
    result = CliRunner().invoke(cli_main.app, ["--help"])
    command = cast(TyperGroup, get_command(cli_main.app))

    assert result.exit_code == 0
    assert set(command.commands) == {
        "campaign",
        "doctor",
        "gui",
        "init-db",
        "supervisor",
    }


def test_real_forecast_mode_reports_missing_runtime_requirements(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delenv("GOOGLE_VERTEX_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry_path)

    blockers = real_forecast_mode_blockers(settings=settings)

    assert blockers == (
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
        live_api_enabled=True,
    )

    blockers = real_forecast_mode_blockers(settings=settings)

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
        live_web_enabled=True,
    )

    blockers = real_forecast_mode_blockers(settings=settings)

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
        live_web_enabled=True,
    )

    blockers = real_forecast_mode_blockers(settings=settings)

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

    provider_journal = cast(ProviderAttemptJournal, object())
    tools = build_research_tools(
        settings,
        specs,
        provider_journal=provider_journal,
    )

    assert [type(tool) for tool in tools] == [
        KalshiMarketMetadataTool,
        FirecrawlSearchTool,
        FirecrawlScrapeTool,
    ]
    search = cast(FirecrawlSearchTool, tools[1])
    scrape = cast(FirecrawlScrapeTool, tools[2])
    assert search._provider_journal is provider_journal
    assert scrape._provider_journal is provider_journal


def test_build_llm_client_binds_provider_journal_and_token_limits(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    base_settings = _settings(tmp_path=tmp_path, registry_path=registry_path)
    settings = base_settings.model_copy(
        update={
            "llm": base_settings.llm.model_copy(
                update={"max_input_bytes": 12_345, "max_output_tokens": 16_384}
            )
        }
    )
    runtime_inputs = capture_runtime_inputs(settings)
    bound_inputs = replace(
        runtime_inputs,
        provider_routing=replace(
            runtime_inputs.provider_routing,
            vertex_project="test-project",
            vertex_adc_binding=cast(ADCCredentialBinding, object()),
        ),
    )
    provider_journal = cast(ProviderAttemptJournal, object())
    captured: dict[str, object] = {}
    client = object()

    def build_token_provider(**kwargs: object) -> object:
        del kwargs
        return object()

    def build_vertex_client(**kwargs: object) -> object:
        captured.update(kwargs)
        return client

    monkeypatch.setattr(
        runtime_service,
        "GCloudADCAccessTokenProvider",
        build_token_provider,
    )
    monkeypatch.setattr(
        runtime_service,
        "VertexGeminiStructuredClient",
        build_vertex_client,
    )

    built = build_llm_client(
        settings,
        runtime_inputs=bound_inputs,
        provider_journal=provider_journal,
    )

    assert built is client
    assert captured["provider_journal"] is provider_journal
    assert captured["max_input_bytes"] == 12_345
    assert captured["max_output_tokens"] == 16_384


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
        match=r"gemini-3\.8-flash requires Vertex location 'global'",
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
        update={"tools": settings.tools.model_copy(update={"registry_path": registry_path})}
    )
    runtime_inputs = capture_runtime_inputs(settings)

    blockers = paid_runtime_input_blockers(settings, runtime_inputs)

    assert "captured runtime has extra configured blind tools: wikipedia_summary" in blockers
    assert not any("extra runnable blind tools" in blocker for blocker in blockers)


def _settings(
    *,
    tmp_path: Path,
    registry_path: Path,
    agent_registry_path: Path | None = None,
    live_api_enabled: bool = False,
    live_web_enabled: bool = False,
) -> Settings:
    return Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            registry_path=registry_path,
            cache_dir=tmp_path / "tool-cache",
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
