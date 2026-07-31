from __future__ import annotations

import os
from enum import StrEnum

from oracle.config import VERTEX_LOCATION, Settings
from oracle.core.types import ForecastPhase
from oracle.forecasting.llm_engine import StructuredLLMForecastingEngine
from oracle.llm.gemini import GCloudADCAccessTokenProvider, VertexGeminiStructuredClient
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
from oracle.runtime_inputs import RuntimeInputs, capture_runtime_inputs
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ResearchTool, ToolExecutor
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolSpec
from oracle.tools.web import FirecrawlScrapeTool, FirecrawlSearchTool


class ForecastEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


class ResearchEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


class RuntimeConfigurationError(ValueError):
    """Raised when configured runtime components cannot be constructed."""


_REQUIRED_PAID_PROMPTS = {
    "blind_forecast",
    "blind_revision",
    "critique",
    "evidence_extract",
    "market_aware_revision",
    "research_plan",
}
_REQUIRED_PAID_BLIND_TOOL_IDS = {
    "kalshi_market_metadata",
    "web_fetch",
    "web_search",
}


def paid_runtime_input_blockers(
    settings: Settings,
    runtime_inputs: RuntimeInputs,
) -> tuple[str, ...]:
    blockers: list[str] = []
    if settings.llm.provider != "vertex":
        blockers.append(f"unsupported LLM provider: {settings.llm.provider}")
    if runtime_inputs.provider_routing.vertex_location != VERTEX_LOCATION:
        blockers.append(
            f"captured runtime does not use Vertex location {VERTEX_LOCATION!r}"
        )
    if runtime_inputs.provider_routing.vertex_project is None:
        blockers.append("captured runtime has no Vertex project")
    if runtime_inputs.provider_routing.vertex_adc_binding is None:
        detail = runtime_inputs.provider_routing.vertex_adc_error
        blockers.append(
            "captured runtime has no verified Vertex credential binding"
            + (f": {detail}" if detail else "")
        )
    if settings.tools.bootstrap_enabled:
        blockers.append("captured runtime permits bootstrap research")
    if not settings.tools.live_web_enabled:
        blockers.append("captured runtime has live web research disabled")
    if runtime_inputs.provider_routing.firecrawl_api_key is None:
        blockers.append("captured runtime has no Firecrawl credential")
    prompt_names = set(runtime_inputs.prompts.names)
    missing_prompts = sorted(_REQUIRED_PAID_PROMPTS - prompt_names)
    extra_prompts = sorted(prompt_names - _REQUIRED_PAID_PROMPTS)
    if missing_prompts:
        blockers.append(f"captured runtime is missing prompts: {', '.join(missing_prompts)}")
    if extra_prompts:
        blockers.append(f"captured runtime has unused prompts: {', '.join(extra_prompts)}")
    configured_tool_ids = {
        spec.tool_id
        for spec in runtime_inputs.tool_registry.allowed_for_phase(ForecastPhase.BLIND)
    }
    missing_configured_tools = sorted(
        _REQUIRED_PAID_BLIND_TOOL_IDS - configured_tool_ids
    )
    extra_configured_tools = sorted(
        configured_tool_ids - _REQUIRED_PAID_BLIND_TOOL_IDS
    )
    if missing_configured_tools:
        blockers.append(
            "captured runtime is missing configured blind tools: "
            f"{', '.join(missing_configured_tools)}"
        )
    if extra_configured_tools:
        blockers.append(
            "captured runtime has extra configured blind tools: "
            f"{', '.join(extra_configured_tools)}"
        )
    runnable_tool_ids = {
        tool.spec.tool_id
        for tool in build_research_tools(
            settings,
            runtime_inputs.tool_registry.allowed_for_phase(ForecastPhase.BLIND),
            runtime_inputs=runtime_inputs,
        )
    }
    missing_runnable_tools = sorted(
        _REQUIRED_PAID_BLIND_TOOL_IDS - runnable_tool_ids
    )
    extra_runnable_tools = sorted(
        runnable_tool_ids - _REQUIRED_PAID_BLIND_TOOL_IDS
    )
    if missing_runnable_tools:
        blockers.append(
            "captured runtime is missing runnable blind tools: "
            f"{', '.join(missing_runnable_tools)}"
        )
    if extra_runnable_tools:
        blockers.append(
            "captured runtime has extra runnable blind tools: "
            f"{', '.join(extra_runnable_tools)}"
        )
    return tuple(blockers)


def build_forecasting_engine(
    choice: ForecastEngineChoice,
    settings: Settings,
    *,
    llm_client: StructuredLLMClient | None = None,
    runtime_inputs: RuntimeInputs | None = None,
) -> DeterministicForecastingEngine | StructuredLLMForecastingEngine:
    inputs = runtime_inputs or capture_runtime_inputs(settings)
    agents = inputs.agents
    if choice == ForecastEngineChoice.DETERMINISTIC:
        return DeterministicForecastingEngine(agents=agents)
    if choice == ForecastEngineChoice.LLM:
        return StructuredLLMForecastingEngine(
            client=llm_client or build_llm_client(settings, runtime_inputs=inputs),
            prompts=inputs.prompts,
            agents=agents,
        )
    raise RuntimeConfigurationError(f"unknown forecasting engine: {choice}")


def build_research_engine(
    choice: ResearchEngineChoice,
    settings: Settings,
    blob_store: BlobStore,
    *,
    llm_client: StructuredLLMClient | None = None,
    runtime_inputs: RuntimeInputs | None = None,
) -> DeterministicResearchEngine | StructuredLLMResearchEngine:
    inputs = runtime_inputs or capture_runtime_inputs(settings)
    tool_executor = build_tool_executor(
        settings,
        blob_store,
        runtime_inputs=inputs,
    )
    source_cache = SourceCache(blob_store)
    if choice == ResearchEngineChoice.DETERMINISTIC:
        return DeterministicResearchEngine(
            source_cache=source_cache,
            tool_executor=tool_executor,
            allow_bootstrap_fallback=True,
        )
    if choice == ResearchEngineChoice.LLM:
        return StructuredLLMResearchEngine(
            client=llm_client or build_llm_client(settings, runtime_inputs=inputs),
            prompts=inputs.prompts,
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


def build_llm_client(
    settings: Settings,
    *,
    runtime_inputs: RuntimeInputs | None = None,
) -> StructuredLLMClient:
    llm_settings = settings.llm
    if llm_settings.provider == "vertex":
        if runtime_inputs is not None:
            routing = runtime_inputs.provider_routing
            if routing.vertex_location != VERTEX_LOCATION:
                raise RuntimeConfigurationError(
                    f"{settings.llm.model} requires Vertex location {VERTEX_LOCATION!r}"
                )
            if routing.vertex_project is None:
                raise RuntimeConfigurationError("missing Vertex project")
            if routing.vertex_adc_binding is None:
                raise RuntimeConfigurationError(
                    "missing verified Vertex credential binding"
                )
            return VertexGeminiStructuredClient(
                project=routing.vertex_project,
                location=routing.vertex_location,
                quota_project=routing.vertex_quota_project,
                timeout_seconds=llm_settings.timeout_seconds,
                max_retries=llm_settings.max_retries,
                retry_base_delay_seconds=llm_settings.retry_base_delay_seconds,
                token_provider=GCloudADCAccessTokenProvider(
                    binding=routing.vertex_adc_binding,
                    timeout_seconds=llm_settings.timeout_seconds,
                ),
            )
        return VertexGeminiStructuredClient.from_settings(llm_settings)
    raise RuntimeConfigurationError(
        f"unsupported LLM provider for this project: {llm_settings.provider}"
    )


def trace_provider(client: StructuredLLMClient | None) -> LLMTraceProvider | None:
    return client if isinstance(client, LLMTraceProvider) else None


def build_tool_executor(
    settings: Settings,
    blob_store: BlobStore,
    *,
    runtime_inputs: RuntimeInputs | None = None,
) -> ToolExecutor:
    inputs = runtime_inputs or capture_runtime_inputs(settings)
    registry = inputs.tool_registry
    tool_specs = registry.allowed_for_phase(ForecastPhase.BLIND)
    tools = build_research_tools(
        settings,
        tool_specs,
        runtime_inputs=inputs,
    )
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
    *,
    runtime_inputs: RuntimeInputs | None = None,
) -> tuple[ResearchTool, ...]:
    firecrawl_api_key = (
        runtime_inputs.provider_routing.firecrawl_api_key
        if runtime_inputs is not None
        else os.getenv(settings.tools.firecrawl_api_key_env)
    )
    tools: list[ResearchTool] = []
    for spec in tool_specs:
        live_tool = _build_live_tool(
            settings,
            spec,
            firecrawl_api_key=firecrawl_api_key,
        )
        if live_tool is not None:
            tools.append(live_tool)
        elif settings.tools.bootstrap_enabled:
            tools.append(BootstrapResearchTool(spec))
    return tuple(tools)


def _build_live_tool(
    settings: Settings,
    spec: ToolSpec,
    *,
    firecrawl_api_key: str | None,
) -> ResearchTool | None:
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
    if not firecrawl_api_key:
        return None
    if spec.tool_id == "web_search":
        return FirecrawlSearchTool(
            spec,
            api_key=firecrawl_api_key,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "web_fetch":
        return FirecrawlScrapeTool(
            spec,
            api_key=firecrawl_api_key,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    return None
