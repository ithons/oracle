from __future__ import annotations

import json

from oracle.core.types import JsonValue
from oracle.market.kalshi_client import KalshiClient
from oracle.market.quarantine import assert_price_blind, redact_price_fields
from oracle.market.urls import parse_market_identifier
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class KalshiMarketMetadataTool:
    def __init__(self, spec: ToolSpec, *, client: KalshiClient) -> None:
        self.spec = spec
        self._client = client

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        ticker = _request_ticker(request)
        payload = await self._client.get_market_payload(ticker)
        market_payload = payload.get("market", payload)
        redacted = redact_price_fields(market_payload)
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
                "price_redacted": True,
            },
        )
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "market_ticker": ticker,
                "redacted_payload": redacted,
            },
        )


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
