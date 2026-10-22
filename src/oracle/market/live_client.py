from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Protocol, cast, runtime_checkable

from oracle.core.types import JsonValue, VisibilityPhase
from oracle.market.ingestion import MarketIngestionResult, MarketIngestionService, RawKalshiClient
from oracle.market.kalshi_client import KalshiClientError, parse_kalshi_orderbook
from oracle.market.schemas import KalshiMarket, OrderbookLevel, PriceSnapshot
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import MarketReveal


@runtime_checkable
class SeriesFeeMetadataClient(Protocol):
    async def get_event_payload(self, event_ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError

    async def get_series_payload(self, series_ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError


@runtime_checkable
class RecommendationMarketRefresher(Protocol):
    async def refresh_market_for_recommendation(self, ticker: str) -> MarketReveal:
        raise NotImplementedError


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
        self._series_by_event: dict[str, str | None] = {}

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
        fee_multiplier, fee_multiplier_source = await self._fee_multiplier(result.market)
        return market_reveal_from_ingestion(
            result,
            fee_multiplier=fee_multiplier,
            fee_multiplier_source=fee_multiplier_source,
        )

    async def refresh_market_for_recommendation(self, ticker: str) -> MarketReveal:
        return await self.reveal_market(ticker)

    async def _fee_multiplier(self, market: KalshiMarket) -> tuple[float, str]:
        if not isinstance(self._client, SeriesFeeMetadataClient):
            return 1.0, "general_schedule"
        metadata_client = cast(SeriesFeeMetadataClient, self._client)
        series_ticker = market.series_ticker
        if series_ticker is None and market.event_ticker is not None:
            series_ticker = await self._series_ticker(
                market.event_ticker,
                metadata_client,
            )
        if series_ticker is None:
            return 1.0, "general_schedule"
        payload = await metadata_client.get_series_payload(series_ticker)
        multiplier = _series_fee_multiplier(payload)
        return multiplier, f"series:{series_ticker}"

    async def _series_ticker(
        self,
        event_ticker: str,
        client: SeriesFeeMetadataClient,
    ) -> str | None:
        if event_ticker in self._series_by_event:
            return self._series_by_event[event_ticker]
        try:
            payload = await client.get_event_payload(event_ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
            self._series_by_event[event_ticker] = None
            return None
        event = payload.get("event")
        raw_series_ticker = event.get("series_ticker") if isinstance(event, dict) else None
        series_ticker = raw_series_ticker if isinstance(raw_series_ticker, str) else None
        self._series_by_event[event_ticker] = series_ticker
        return series_ticker


def market_reveal_from_ingestion(
    result: MarketIngestionResult,
    *,
    fee_multiplier: float = 1.0,
    fee_multiplier_source: str = "general_schedule",
) -> MarketReveal:
    snapshot = result.price_snapshot
    diagnostics = _diagnostics(
        result,
        snapshot,
        fee_multiplier_source=fee_multiplier_source,
    )
    orderbook = (
        parse_kalshi_orderbook(result.raw_orderbook_payload)
        if result.raw_orderbook_payload is not None
        else None
    )
    if snapshot is None and orderbook is None:
        return MarketReveal(
            market_ticker=result.market.ticker,
            revealed_at=result.fetched_at,
            quoted_at=result.fetched_at,
            market_status=result.market.status,
            fee_multiplier=fee_multiplier,
            diagnostics=diagnostics,
        )

    best_yes_bid = _best_level(orderbook.yes_bids) if orderbook is not None else None
    best_no_bid = _best_level(orderbook.no_bids) if orderbook is not None else None
    yes_bid = best_yes_bid.price if best_yes_bid is not None else None
    no_bid = best_no_bid.price if best_no_bid is not None else None
    yes_ask = _complement(best_no_bid.price) if best_no_bid is not None else None
    no_ask = _complement(best_yes_bid.price) if best_yes_bid is not None else None
    return MarketReveal(
        market_ticker=result.market.ticker,
        revealed_at=result.fetched_at,
        quoted_at=result.fetched_at,
        market_status=result.market.status,
        yes_bid=yes_bid,
        yes_ask=yes_ask,
        no_bid=no_bid,
        no_ask=no_ask,
        yes_bid_quantity=best_yes_bid.quantity if best_yes_bid is not None else None,
        yes_ask_quantity=best_no_bid.quantity if best_no_bid is not None else None,
        no_bid_quantity=best_no_bid.quantity if best_no_bid is not None else None,
        no_ask_quantity=best_yes_bid.quantity if best_yes_bid is not None else None,
        spread=_spread(yes_bid, yes_ask),
        depth=_two_sided_top_depth(best_yes_bid, best_no_bid) if orderbook is not None else None,
        fee_multiplier=fee_multiplier,
        diagnostics=diagnostics,
    )


def _two_sided_top_depth(
    best_yes_bid: OrderbookLevel | None,
    best_no_bid: OrderbookLevel | None,
) -> float:
    """Contracts executable at the touch on the thinner side of the book.

    A one-sided book has no two-sided depth, so it reports 0.0 rather than None:
    the orderbook was observed, it is simply empty on one side.
    """
    if best_yes_bid is None or best_no_bid is None:
        return 0.0
    return min(best_yes_bid.quantity, best_no_bid.quantity)


def _spread(bid: float | None, ask: float | None) -> float | None:
    if bid is None or ask is None:
        return None
    if ask < bid:
        raise KalshiClientError("Kalshi orderbook is crossed")
    return ask - bid


def _best_level(levels: tuple[OrderbookLevel, ...]) -> OrderbookLevel | None:
    return levels[-1] if levels else None


def _complement(price: float) -> float:
    return float(Decimal(1) - Decimal(str(price)))


def _diagnostics(
    result: MarketIngestionResult,
    snapshot: PriceSnapshot | None,
    *,
    fee_multiplier_source: str,
) -> dict[str, JsonValue]:
    diagnostics: dict[str, JsonValue] = {
        "raw_market_hash": result.raw_market_hash,
        "raw_orderbook_hash": result.raw_orderbook_hash,
        "visibility": result.visibility.value,
        "fee_multiplier_source": fee_multiplier_source,
        "market_status": result.market.status.value if result.market.status is not None else None,
        "market_updated_time": (
            result.market.updated_time.isoformat()
            if result.market.updated_time is not None
            else None
        ),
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


def _series_fee_multiplier(payload: dict[str, JsonValue]) -> float:
    series = payload.get("series", payload)
    value = series.get("fee_multiplier") if isinstance(series, dict) else None
    if value is None:
        return 1.0
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise KalshiClientError("Kalshi series fee_multiplier is not numeric")
    try:
        multiplier = Decimal(str(value))
    except InvalidOperation as exc:
        raise KalshiClientError("Kalshi series fee_multiplier is not numeric") from exc
    if not multiplier.is_finite() or multiplier < 0:
        raise KalshiClientError("Kalshi series fee_multiplier must be finite and non-negative")
    return float(multiplier)
