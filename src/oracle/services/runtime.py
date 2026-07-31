from __future__ import annotations

import os
from enum import StrEnum
from pathlib import Path

from oracle.config import Settings
from oracle.core.types import ForecastPhase
from oracle.forecasting.llm_engine import StructuredLLMForecastingEngine
from oracle.forecasting.roster import load_agent_roster
from oracle.llm.gemini import VertexGeminiStructuredClient
from oracle.llm.prompts import PromptRegistry
from oracle.llm.provider import LLMTraceProvider, StructuredLLMClient
from oracle.market.kalshi_client import KalshiClient
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
)
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import RecommendationConfig
from oracle.research.llm import StructuredLLMResearchEngine
from oracle.research.source_cache import SourceCache
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.domain import (
    ArxivSearchTool,
    ESPNScoreboardTool,
    FederalRegisterSearchTool,
    GoogleNewsRssTool,
    OpenMeteoForecastTool,
    SECCompanyFactsTool,
    WikipediaSummaryTool,
)
from oracle.tools.executor import ResearchTool, ToolExecutor
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.mcp_profiles import MCPProfileRegistry
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.web import JsonWebSearchTool, WebFetchTool


class ForecastEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


class ResearchEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


class RuntimeConfigurationError(ValueError):
    """Raised when configured runtime components cannot be constructed."""


def build_forecasting_engine(
    choice: ForecastEngineChoice,
    settings: Settings,
    *,
    llm_client: StructuredLLMClient | None = None,
) -> DeterministicForecastingEngine | StructuredLLMForecastingEngine:
    agents = load_agent_roster(settings.forecasting.agent_registry_path)
    if choice == ForecastEngineChoice.DETERMINISTIC:
        return DeterministicForecastingEngine(agents=agents)
    if choice == ForecastEngineChoice.LLM:
        return StructuredLLMForecastingEngine(
            client=llm_client or build_llm_client(settings),
            prompts=PromptRegistry.from_dir(Path("prompts")),
            agents=agents,
        )
    raise RuntimeConfigurationError(f"unknown forecasting engine: {choice}")


def build_research_engine(
    choice: ResearchEngineChoice,
    settings: Settings,
    blob_store: BlobStore,
    *,
    llm_client: StructuredLLMClient | None = None,
) -> DeterministicResearchEngine | StructuredLLMResearchEngine:
    tool_executor = build_tool_executor(settings, blob_store)
    source_cache = SourceCache(blob_store)
    if choice == ResearchEngineChoice.DETERMINISTIC:
        return DeterministicResearchEngine(
            source_cache=source_cache,
            tool_executor=tool_executor,
            allow_bootstrap_fallback=True,
        )
    if choice == ResearchEngineChoice.LLM:
        return StructuredLLMResearchEngine(
            client=llm_client or build_llm_client(settings),
            prompts=PromptRegistry.from_dir(Path("prompts")),
            source_cache=source_cache,
            tool_executor=tool_executor,
            allow_bootstrap_fallback=settings.tools.bootstrap_enabled,
        )
    raise RuntimeConfigurationError(f"unknown research engine: {choice}")


def build_recommendation_config(settings: Settings) -> RecommendationConfig:
    return RecommendationConfig(
        min_edge=settings.forecasting.min_recommendation_edge,
        uncertainty_buffer=settings.forecasting.uncertainty_buffer,
        order_quantity=settings.forecasting.order_quantity,
        max_quote_age_seconds=settings.forecasting.max_quote_age_seconds,
        kalshi_member_type=settings.forecasting.kalshi_member_type,
    )


def build_llm_client(settings: Settings) -> StructuredLLMClient:
    llm_settings = settings.llm
    if llm_settings.provider == "vertex":
        return VertexGeminiStructuredClient.from_settings(llm_settings)
    raise RuntimeConfigurationError(
        f"unsupported LLM provider for this project: {llm_settings.provider}"
    )


def trace_provider(client: StructuredLLMClient | None) -> LLMTraceProvider | None:
    return client if isinstance(client, LLMTraceProvider) else None


def build_tool_executor(settings: Settings, blob_store: BlobStore) -> ToolExecutor:
    registry = ToolRegistry.from_toml(settings.tools.registry_path)
    tool_specs = registry.allowed_for_phase(ForecastPhase.BLIND)
    tools = build_research_tools(settings, tool_specs)
    return ToolExecutor(
        registry=registry,
        tools=tools,
        cache=LocalToolCache(
            root=settings.tools.cache_dir,
            blob_store=blob_store,
        ),
    )


def build_research_tools(
    settings: Settings,
    tool_specs: tuple[ToolSpec, ...],
) -> tuple[ResearchTool, ...]:
    tools: list[ResearchTool] = []
    mcp_profiles = (
        MCPProfileRegistry.from_toml(settings.tools.mcp_profiles_path)
        if settings.tools.live_mcp_enabled
        else None
    )
    for spec in tool_specs:
        live_tool = _build_live_tool(settings, spec)
        if live_tool is None and mcp_profiles is not None:
            live_tool = mcp_profiles.enabled_tool(spec)
        if live_tool is not None:
            tools.append(live_tool)
        elif settings.tools.bootstrap_enabled:
            tools.append(BootstrapResearchTool(spec))
    return tuple(tools)


def _build_live_tool(settings: Settings, spec: ToolSpec) -> ResearchTool | None:
    if settings.tools.live_api_enabled and spec.tool_id == "kalshi_market_metadata":
        return KalshiMarketMetadataTool(
            spec,
            client=KalshiClient(
                base_url=settings.kalshi.base_url,
                timeout_seconds=settings.kalshi.timeout_seconds,
            ),
        )
    if not settings.tools.live_web_enabled:
        return None
    if spec.tool_id == "web_fetch":
        return WebFetchTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "web_search" and settings.tools.web_search_endpoint:
        api_key = (
            os.getenv(settings.tools.web_search_api_key_env)
            if settings.tools.web_search_api_key_env
            else None
        )
        return JsonWebSearchTool(
            spec,
            endpoint=settings.tools.web_search_endpoint,
            api_key=api_key,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "wikipedia_summary":
        return WikipediaSummaryTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "google_news_rss":
        return GoogleNewsRssTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "open_meteo_weather":
        return OpenMeteoForecastTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "federal_register_search":
        return FederalRegisterSearchTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "arxiv_search":
        return ArxivSearchTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "sec_company_facts":
        return SECCompanyFactsTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "espn_scoreboard":
        return ESPNScoreboardTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    return None
