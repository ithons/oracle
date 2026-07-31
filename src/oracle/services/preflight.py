from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol, cast

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, Settings
from oracle.core.types import JsonValue, OracleModel
from oracle.market.compiler import MarketCompiler
from oracle.market.kalshi_client import KalshiClient, parse_kalshi_market
from oracle.market.urls import parse_market_identifier
from oracle.research.gathering import (
    MAX_SCRAPE_REQUESTS_PER_RUN,
    MAX_SEARCH_REQUESTS_PER_RUN,
)
from oracle.services.readiness import ReadinessService
from oracle.services.runtime import ForecastEngineChoice, ResearchEngineChoice
from oracle.tools.web import (
    FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
    FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
)

FIRECRAWL_CREDIT_CEILING = (
    MAX_SEARCH_REQUESTS_PER_RUN * FIRECRAWL_SEARCH_CREDIT_ESTIMATE
    + MAX_SCRAPE_REQUESTS_PER_RUN * FIRECRAWL_SCRAPE_CREDIT_ESTIMATE
)
LIVE_COST_CONFIRMATION_TEXT = (
    "This run calls live Gemini and may use up to "
    f"{FIRECRAWL_CREDIT_CEILING} Firecrawl credits before cache hits."
)


class MarketMetadataClient(Protocol):
    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError


class ForecastPreflight(OracleModel):
    requested_market: str
    market_ticker: str
    title: str
    proposition: str
    resolution_criteria: str
    settlement_sources: tuple[str, ...]
    close_time: datetime | None
    expected_expiration_time: datetime | None
    ambiguity_notes: tuple[str, ...]
    execution_mode: str = "live"
    model: str = GEMINI_MODEL
    thinking_level: str = GEMINI_THINKING_LEVEL
    ready: bool
    blockers: tuple[str, ...]
    firecrawl_search_request_ceiling: int = MAX_SEARCH_REQUESTS_PER_RUN
    firecrawl_scrape_request_ceiling: int = MAX_SCRAPE_REQUESTS_PER_RUN
    firecrawl_credit_ceiling: int = FIRECRAWL_CREDIT_CEILING
    confirmation_text: str = LIVE_COST_CONFIRMATION_TEXT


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

    async def inspect(self, market_input: str) -> ForecastPreflight:
        identifier = parse_market_identifier(market_input)
        payload = await self._market_client.get_live_market_payload(identifier.ticker)
        raw_market = payload.get("market", payload)
        if not isinstance(raw_market, dict):
            raise ValueError("Kalshi market response does not contain a market object")
        market = parse_kalshi_market(cast(dict[str, Any], raw_market))
        if market.ticker != identifier.ticker:
            raise ValueError(
                f"Kalshi returned market {market.ticker} for requested "
                f"{identifier.ticker}"
            )
        question = self._compiler.compile_question(market)
        blockers = ReadinessService(self._settings).real_forecast_blockers(
            forecast_engine=ForecastEngineChoice.LLM,
            research_engine=ResearchEngineChoice.LLM,
        )
        return ForecastPreflight(
            requested_market=market_input,
            market_ticker=question.market_ticker,
            title=question.title,
            proposition=question.proposition,
            resolution_criteria=question.resolution_criteria,
            settlement_sources=question.settlement_sources,
            close_time=question.close_time,
            expected_expiration_time=question.expected_expiration_time,
            ambiguity_notes=question.ambiguity_notes,
            ready=not blockers,
            blockers=blockers,
        )
