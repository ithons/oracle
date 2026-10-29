from __future__ import annotations

import json
from collections.abc import Callable
from datetime import datetime

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.market.compiler import strip_rules_boilerplate
from oracle.market.quarantine import assert_price_blind, redact_price_fields
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload
from oracle.venue.kalshi.liveness import require_active_market
from oracle.venue.kalshi.rest import KalshiClient, parse_kalshi_market
from oracle.venue.kalshi.urls import parse_market_identifier


class KalshiMarketMetadataTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: KalshiClient,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.spec = spec
        self._client = client
        self._clock = clock

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        ticker = _request_ticker(request)
        payload = await self._client.get_market_payload(ticker)
        market_payload = payload.get("market", payload)
        if not isinstance(market_payload, dict):
            raise ValueError("Kalshi market response does not contain a market object")
        require_active_market(parse_kalshi_market(market_payload), now=self._clock())
        redacted = redact_price_fields(
            {
                key: _blind_metadata_value(key, value)
                for key, value in market_payload.items()
                if key in _BLIND_METADATA_FIELDS
            }
        )
        assert_price_blind(redacted)
        title = _title(redacted, fallback=ticker)
        document = SourceDocument(
            uri=f"kalshi://markets/{ticker}",
            title=title,
            publisher="Kalshi",
            content=json.dumps(redacted, sort_keys=True),
            content_type="application/json",
            credibility=0.8,
            metadata={
                "tool_id": request.tool_id,
                "request_id": request.request_id,
                "market_ticker": ticker,
                "blind_safety_applied": True,
            },
        )
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "market_ticker": ticker,
                "redacted_payload": redacted,
            },
        )


def _blind_metadata_value(key: str, value: JsonValue) -> JsonValue:
    # Same disclaimer handling as the compiled question, so both blind views agree.
    if key in _RULES_FIELDS and isinstance(value, str):
        return strip_rules_boilerplate(value)
    return value


_RULES_FIELDS = frozenset({"rules_primary", "rules_secondary"})

_BLIND_METADATA_FIELDS = {
    "ticker",
    "event_ticker",
    "series_ticker",
    "title",
    "subtitle",
    "yes_sub_title",
    "no_sub_title",
    "category",
    "rules_primary",
    "rules_secondary",
    "settlement_sources",
    "early_close_condition",
    "close_time",
    "occurrence_datetime",
    "expected_expiration_time",
    "latest_expiration_time",
    "updated_time",
    "status",
}


def _request_ticker(request: ToolRequest) -> str:
    market_ticker = request.parameters.get("market_ticker")
    if isinstance(market_ticker, str) and market_ticker.strip():
        return parse_market_identifier(market_ticker).ticker
    return parse_market_identifier(request.query).ticker


def _title(payload: JsonValue, *, fallback: str) -> str:
    if isinstance(payload, dict):
        title = payload.get("title")
        if isinstance(title, str) and title.strip():
            return title
    return fallback
