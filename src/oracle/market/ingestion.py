from __future__ import annotations

from datetime import datetime
from typing import Any, Protocol, cast

from pydantic import Field

from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, VisibilityPhase
from oracle.market.compiler import MarketCompiler
from oracle.market.quarantine import assert_price_blind
from oracle.persistence.blob_store import BlobStore
from oracle.venue.kalshi.rest import parse_kalshi_market
from oracle.venue.kalshi.schemas import ForecastQuestion, KalshiMarket, PriceSnapshot


class RawKalshiClient(Protocol):
    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError

    async def get_orderbook_payload(
        self,
        ticker: str,
        *,
        depth: int | None = None,
    ) -> dict[str, JsonValue]:
        raise NotImplementedError


class MarketIngestionResult(OracleModel):
    market: KalshiMarket
    question: ForecastQuestion
    fetched_at: datetime
    raw_market_hash: str
    raw_orderbook_hash: str | None = None
    raw_market_payload: dict[str, JsonValue] = Field(default_factory=dict)
    raw_orderbook_payload: dict[str, JsonValue] | None = None
    visibility: VisibilityPhase = VisibilityPhase.PRIVATE

    @property
    def price_snapshot(self) -> PriceSnapshot | None:
        return self.market.price_snapshot


class MarketIngestionService:
    def __init__(
        self,
        *,
        blob_store: BlobStore,
        compiler: MarketCompiler | None = None,
    ) -> None:
        self._blob_store = blob_store
        self._compiler = compiler or MarketCompiler()

    async def ingest_live(
        self,
        *,
        ticker: str,
        client: RawKalshiClient,
        include_orderbook: bool = False,
        orderbook_depth: int | None = None,
    ) -> MarketIngestionResult:
        raw_market = await client.get_market_payload(ticker)
        raw_orderbook = None
        if include_orderbook:
            raw_orderbook = await client.get_orderbook_payload(ticker, depth=orderbook_depth)
        fetched_at = utc_now()
        return self.ingest_payload(
            raw_market=raw_market,
            raw_orderbook=raw_orderbook,
            fetched_at=fetched_at,
        )

    def ingest_payload(
        self,
        *,
        raw_market: dict[str, JsonValue],
        raw_orderbook: dict[str, JsonValue] | None = None,
        fetched_at: datetime | None = None,
    ) -> MarketIngestionResult:
        market_payload = _unwrap_market_payload(raw_market)
        raw_market_hash = self._blob_store.put_json(cast(JsonValue, raw_market))
        raw_orderbook_hash = None
        if raw_orderbook is not None:
            raw_orderbook_hash = self._blob_store.put_json(cast(JsonValue, raw_orderbook))
        market = parse_kalshi_market(market_payload)
        if raw_orderbook_hash is not None and market.price_snapshot is not None:
            market = market.model_copy(
                update={
                    "price_snapshot": market.price_snapshot.model_copy(
                        update={"raw_orderbook_hash": raw_orderbook_hash}
                    )
                }
            )
        question = self._compiler.compile_question(market)
        assert_price_blind(question)
        return MarketIngestionResult(
            market=market,
            question=question,
            fetched_at=fetched_at or utc_now(),
            raw_market_hash=raw_market_hash,
            raw_orderbook_hash=raw_orderbook_hash,
            raw_market_payload=raw_market,
            raw_orderbook_payload=raw_orderbook,
        )


def _unwrap_market_payload(raw_market: dict[str, JsonValue]) -> dict[str, Any]:
    market = raw_market.get("market")
    if isinstance(market, dict):
        return cast(dict[str, Any], market)
    return cast(dict[str, Any], raw_market)
