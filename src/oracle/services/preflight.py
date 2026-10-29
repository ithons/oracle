from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol, cast

from pydantic import Field, model_validator

from oracle.config import (
    GEMINI_MODEL,
    GEMINI_THINKING_LEVEL,
    GeminiModel,
    GeminiThinkingLevel,
    Settings,
)
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, OracleModel
from oracle.forecasting.schemas import AgentSpec
from oracle.market.compiler import MarketCompiler
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.manifest import build_run_config_snapshot
from oracle.research.gathering import (
    MAX_SCRAPE_REQUESTS_PER_RUN,
    MAX_SEARCH_REQUESTS_PER_RUN,
)
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.readiness import ReadinessService
from oracle.services.runtime import paid_runtime_input_blockers
from oracle.tools.web import (
    FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
    FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
)
from oracle.venue.kalshi.liveness import MarketLivenessError, require_active_market
from oracle.venue.kalshi.rest import KalshiClient, parse_kalshi_market
from oracle.venue.kalshi.schemas import ForecastQuestion, SiblingMarket
from oracle.venue.kalshi.urls import parse_market_identifier

FIRECRAWL_CREDIT_CEILING = (
    MAX_SEARCH_REQUESTS_PER_RUN * FIRECRAWL_SEARCH_CREDIT_ESTIMATE
    + MAX_SCRAPE_REQUESTS_PER_RUN * FIRECRAWL_SCRAPE_CREDIT_ESTIMATE
)
LIVE_COST_CONFIRMATION_TEXT = (
    "Confirm the exact Gemini call and HTTP-attempt ceilings and Firecrawl "
    "request and credit ceilings shown in a fresh preflight."
)
RESEARCH_GEMINI_CALLS_PER_FORECAST = 2
GEMINI_CALLS_PER_AGENT_PER_FORECAST = 4
# Each of an agent's three forecast outputs may be re-asked once (llm_engine).
FORECAST_REASKS_PER_AGENT = 3


def forecast_gemini_call_floor(agent_count: int) -> int:
    """Logical Gemini calls for one forecast when no output needs a re-ask."""
    if agent_count < 1:
        raise ValueError("a forecast needs at least one agent")
    return RESEARCH_GEMINI_CALLS_PER_FORECAST + GEMINI_CALLS_PER_AGENT_PER_FORECAST * agent_count


def forecast_gemini_call_ceiling(agent_count: int) -> int:
    """Worst-case logical Gemini calls for one forecast with the given roster."""
    if agent_count < 0:
        raise ValueError("agent count cannot be negative")
    if agent_count == 0:
        return 0
    per_agent = GEMINI_CALLS_PER_AGENT_PER_FORECAST + FORECAST_REASKS_PER_AGENT
    return RESEARCH_GEMINI_CALLS_PER_FORECAST + per_agent * agent_count


class MarketMetadataClient(Protocol):
    # Enriched like ingestion's fetch, so the authorized question equals the executed one.
    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError


class ForecastPreflight(OracleModel):
    requested_market: str
    market_ticker: str
    event_ticker: str | None
    title: str
    proposition: str
    resolution_criteria: str
    settlement_sources: tuple[str, ...]
    close_time: datetime | None
    expected_expiration_time: datetime | None
    category: str | None
    domain_tags: tuple[str, ...]
    sibling_markets: tuple[SiblingMarket, ...]
    ambiguity_notes: tuple[str, ...]
    execution_mode: Literal["live"] = "live"
    config_fingerprint: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    authorization_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    provider: str
    model: GeminiModel = GEMINI_MODEL
    thinking_level: GeminiThinkingLevel = GEMINI_THINKING_LEVEL
    agent_count: int = Field(ge=0)
    agent_roster_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    max_retries: int = Field(ge=0)
    gemini_call_ceiling: int = Field(ge=0)
    gemini_provider_request_ceiling: int = Field(ge=0)
    ready: bool
    blockers: tuple[str, ...]
    firecrawl_search_request_ceiling: int = MAX_SEARCH_REQUESTS_PER_RUN
    firecrawl_scrape_request_ceiling: int = MAX_SCRAPE_REQUESTS_PER_RUN
    firecrawl_credit_ceiling: int = FIRECRAWL_CREDIT_CEILING
    uses_live_gemini: bool = True
    uses_firecrawl: bool = True
    uses_network: bool = True
    confirmation_text: str

    @model_validator(mode="after")
    def validate_authorization_boundary(self) -> ForecastPreflight:
        if not self.ready:
            if self.authorization_fingerprint is not None:
                raise ValueError("blocked forecast preflight cannot authorize a provider envelope")
            return self
        expected_calls = forecast_gemini_call_ceiling(self.agent_count)
        if self.blockers:
            raise ValueError("ready forecast preflight cannot contain blockers")
        if (
            self.provider != "vertex"
            or self.config_fingerprint is None
            or self.authorization_fingerprint is None
            or self.agent_count < 1
            or self.agent_roster_fingerprint is None
            or self.gemini_call_ceiling != expected_calls
            or self.gemini_provider_request_ceiling != expected_calls * (self.max_retries + 1)
            or self.firecrawl_search_request_ceiling != MAX_SEARCH_REQUESTS_PER_RUN
            or self.firecrawl_scrape_request_ceiling != MAX_SCRAPE_REQUESTS_PER_RUN
            or self.firecrawl_credit_ceiling != FIRECRAWL_CREDIT_CEILING
            or not self.uses_live_gemini
            or not self.uses_firecrawl
            or not self.uses_network
        ):
            raise ValueError("ready forecast preflight has an invalid provider boundary")
        expected_authorization = forecast_authorization_fingerprint(self)
        if self.authorization_fingerprint != expected_authorization:
            raise ValueError("forecast preflight authorization fingerprint is invalid")
        return self


class ForecastPreflightService:
    def __init__(
        self,
        settings: Settings,
        *,
        market_client: MarketMetadataClient | None = None,
    ) -> None:
        self._settings = settings
        self._market_client = market_client or KalshiClient(
            base_url=settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
        self._compiler = MarketCompiler()

    def _runtime_assessment(self) -> _RuntimeAssessment:
        blockers = list(ReadinessService(self._settings).paid_forecast_blockers())
        try:
            runtime_inputs = capture_runtime_inputs(
                self._settings,
                bind_vertex_credentials=True,
            )
            blockers.extend(paid_runtime_input_blockers(self._settings, runtime_inputs))
            snapshot = build_run_config_snapshot(
                self._settings,
                execution_mode=RunExecutionMode.LIVE,
                runtime_inputs=runtime_inputs,
            )
        except (OSError, ValueError) as exc:
            blockers.append(f"forecast configuration: {exc}")
            return _RuntimeAssessment(tuple(blockers), None, None, ())
        return _RuntimeAssessment(
            blockers=tuple(blockers),
            config_fingerprint=sha256_json(snapshot),
            roster_fingerprint=_agent_roster_fingerprint(runtime_inputs.agents),
            agents=runtime_inputs.agents,
        )

    async def inspect(self, market_input: str) -> ForecastPreflight:
        identifier = parse_market_identifier(market_input)
        payload = await self._market_client.get_market_payload(identifier.ticker)
        raw_market = payload.get("market", payload)
        if not isinstance(raw_market, dict):
            raise ValueError("Kalshi market response does not contain a market object")
        market = parse_kalshi_market(cast(dict[str, Any], raw_market))
        if market.ticker != identifier.ticker:
            raise ValueError(
                f"Kalshi returned market {market.ticker} for requested {identifier.ticker}"
            )
        question = self._compiler.compile_question(market)
        blockers: list[str] = []
        try:
            require_active_market(market)
        except MarketLivenessError as exc:
            blockers.append(str(exc))
        # Readiness and credential binding hash files and run gcloud; keep them
        # off the event loop the API and campaign supervisor share.
        runtime = await asyncio.to_thread(self._runtime_assessment)
        blockers.extend(runtime.blockers)
        config_fingerprint = runtime.config_fingerprint
        roster_fingerprint = runtime.roster_fingerprint
        agents = runtime.agents
        blockers = list(dict.fromkeys(blockers))
        gemini_calls = forecast_gemini_call_ceiling(len(agents))
        provider_requests = gemini_calls * (self._settings.llm.max_retries + 1)
        confirmation_text = _confirmation_text(
            gemini_calls=gemini_calls,
            provider_requests=provider_requests,
        )
        preflight = ForecastPreflight(
            requested_market=market_input,
            market_ticker=question.market_ticker,
            event_ticker=question.event_ticker,
            title=question.title,
            proposition=question.proposition,
            resolution_criteria=question.resolution_criteria,
            settlement_sources=question.settlement_sources,
            close_time=question.close_time,
            expected_expiration_time=question.expected_expiration_time,
            category=question.category,
            domain_tags=question.domain_tags,
            sibling_markets=question.sibling_markets,
            ambiguity_notes=question.ambiguity_notes,
            config_fingerprint=config_fingerprint,
            provider=self._settings.llm.provider,
            agent_count=len(agents),
            agent_roster_fingerprint=roster_fingerprint,
            max_retries=self._settings.llm.max_retries,
            gemini_call_ceiling=gemini_calls,
            gemini_provider_request_ceiling=provider_requests,
            ready=False,
            blockers=tuple(blockers),
            confirmation_text=confirmation_text,
        )
        if blockers or config_fingerprint is None or roster_fingerprint is None:
            return preflight
        return ForecastPreflight.model_validate(
            {
                **preflight.model_dump(mode="python"),
                "ready": True,
                "authorization_fingerprint": forecast_authorization_fingerprint(preflight),
            }
        )


def forecast_authorization_fingerprint(preflight: ForecastPreflight) -> str:
    payload: dict[str, JsonValue] = {
        "requested_market": preflight.requested_market,
        "market_contract": {
            "market_ticker": preflight.market_ticker,
            "event_ticker": preflight.event_ticker,
            "title": preflight.title,
            "proposition": preflight.proposition,
            "resolution_criteria": preflight.resolution_criteria,
            "settlement_sources": list(preflight.settlement_sources),
            "close_time": (
                preflight.close_time.isoformat() if preflight.close_time is not None else None
            ),
            "expected_expiration_time": (
                preflight.expected_expiration_time.isoformat()
                if preflight.expected_expiration_time is not None
                else None
            ),
            "category": preflight.category,
            "domain_tags": list(preflight.domain_tags),
            "sibling_markets": [
                cast(dict[str, JsonValue], sibling.model_dump(mode="json"))
                for sibling in preflight.sibling_markets
            ],
            "ambiguity_notes": list(preflight.ambiguity_notes),
        },
        "execution_mode": preflight.execution_mode,
        "config_fingerprint": preflight.config_fingerprint,
        "provider": preflight.provider,
        "model": preflight.model,
        "thinking_level": preflight.thinking_level,
        "agent_count": preflight.agent_count,
        "agent_roster_fingerprint": preflight.agent_roster_fingerprint,
        "max_retries": preflight.max_retries,
        "gemini_call_ceiling": preflight.gemini_call_ceiling,
        "gemini_provider_request_ceiling": (preflight.gemini_provider_request_ceiling),
        "firecrawl_search_request_ceiling": (preflight.firecrawl_search_request_ceiling),
        "firecrawl_scrape_request_ceiling": (preflight.firecrawl_scrape_request_ceiling),
        "firecrawl_credit_ceiling": preflight.firecrawl_credit_ceiling,
        "uses_live_gemini": preflight.uses_live_gemini,
        "uses_firecrawl": preflight.uses_firecrawl,
        "uses_network": preflight.uses_network,
    }
    return sha256_json(payload)


def forecast_question_from_preflight(
    preflight: ForecastPreflight,
) -> ForecastQuestion:
    return ForecastQuestion(
        market_ticker=preflight.market_ticker,
        event_ticker=preflight.event_ticker,
        title=preflight.title,
        proposition=preflight.proposition,
        resolution_criteria=preflight.resolution_criteria,
        settlement_sources=preflight.settlement_sources,
        close_time=preflight.close_time,
        expected_expiration_time=preflight.expected_expiration_time,
        category=preflight.category,
        domain_tags=preflight.domain_tags,
        sibling_markets=preflight.sibling_markets,
        ambiguity_notes=preflight.ambiguity_notes,
    )


@dataclass(frozen=True, slots=True)
class _RuntimeAssessment:
    blockers: tuple[str, ...]
    config_fingerprint: str | None
    roster_fingerprint: str | None
    agents: tuple[AgentSpec, ...]


def _agent_roster_fingerprint(agents: tuple[AgentSpec, ...]) -> str:
    payload: JsonValue = [
        cast(dict[str, JsonValue], agent.model_dump(mode="json")) for agent in agents
    ]
    return sha256_json(payload)


def _confirmation_text(*, gemini_calls: int, provider_requests: int) -> str:
    return (
        f"This run can make {gemini_calls} Gemini logical generation calls "
        f"({provider_requests} provider HTTP attempts including retries), "
        f"{MAX_SEARCH_REQUESTS_PER_RUN} Firecrawl searches, and "
        f"{MAX_SCRAPE_REQUESTS_PER_RUN} Firecrawl scrapes, using at most "
        f"{FIRECRAWL_CREDIT_CEILING} Firecrawl credits before cache hits."
    )
