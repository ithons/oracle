from __future__ import annotations

from oracle.core.types import JsonValue, VisibilityPhase
from oracle.market.ingestion import MarketIngestionResult, MarketIngestionService, RawKalshiClient
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import MarketReveal


class LiveKalshiMarketClient:
    def __init__(
        self,
        *,
        client: RawKalshiClient,
        blob_store: BlobStore,
        include_orderbook_on_reveal: bool = True,
        reveal_orderbook_depth: int | None = None,
        ingestion_service: MarketIngestionService | None = None,
    ) -> None:
        self._client = client
        self._ingestion = ingestion_service or MarketIngestionService(blob_store=blob_store)
        self._include_orderbook_on_reveal = include_orderbook_on_reveal
        self._reveal_orderbook_depth = reveal_orderbook_depth
        self._ingestions: list[MarketIngestionResult] = []
        self._resolved_tickers: dict[str, str] = {}

    @property
    def ingestions(self) -> tuple[MarketIngestionResult, ...]:
        return tuple(self._ingestions)

    async def get_market(self, ticker: str) -> KalshiMarket:
        result = await self._ingestion.ingest_live(
            ticker=ticker,
            client=self._client,
            include_orderbook=False,
        )
        self._ingestions.append(result)
        self._resolved_tickers[ticker] = result.market.ticker
        return result.market

    async def reveal_market(self, ticker: str) -> MarketReveal:
        resolved_ticker = self._resolved_tickers.get(ticker, ticker)
        result = await self._ingestion.ingest_live(
            ticker=resolved_ticker,
            client=self._client,
            include_orderbook=self._include_orderbook_on_reveal,
            orderbook_depth=self._reveal_orderbook_depth,
        )
        result = result.model_copy(update={"visibility": VisibilityPhase.MARKET_VISIBLE})
        self._ingestions.append(result)
        return market_reveal_from_ingestion(result)


def market_reveal_from_ingestion(result: MarketIngestionResult) -> MarketReveal:
    snapshot = result.price_snapshot
    diagnostics = _diagnostics(result, snapshot)
    if snapshot is None:
        return MarketReveal(
            market_ticker=result.market.ticker,
            revealed_at=result.fetched_at,
            diagnostics=diagnostics,
        )

    return MarketReveal(
        market_ticker=result.market.ticker,
        revealed_at=result.fetched_at,
        yes_bid=snapshot.yes_bid,
        yes_ask=snapshot.yes_ask,
        no_bid=snapshot.no_bid,
        no_ask=snapshot.no_ask,
        spread=_spread(snapshot),
        depth=snapshot.liquidity,
        diagnostics=diagnostics,
    )


def _spread(snapshot: PriceSnapshot) -> float | None:
    if snapshot.yes_bid is None or snapshot.yes_ask is None:
        return None
    return max(0.0, snapshot.yes_ask - snapshot.yes_bid)


def _diagnostics(
    result: MarketIngestionResult,
    snapshot: PriceSnapshot | None,
) -> dict[str, JsonValue]:
    diagnostics: dict[str, JsonValue] = {
        "raw_market_hash": result.raw_market_hash,
        "raw_orderbook_hash": result.raw_orderbook_hash,
        "visibility": result.visibility.value,
    }
    if snapshot is not None:
        diagnostics.update(
            {
                "last_price": snapshot.last_price,
                "volume": snapshot.volume,
                "open_interest": snapshot.open_interest,
            }
        )
    return diagnostics
