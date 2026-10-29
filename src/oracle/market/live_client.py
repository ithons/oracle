from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from decimal import Decimal
from typing import Protocol, cast, runtime_checkable

from oracle.core.types import JsonValue, VisibilityPhase
from oracle.market.ingestion import MarketIngestionResult, MarketIngestionService, RawKalshiClient
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import MarketReveal
from oracle.venue.kalshi.fees import (
    GENERAL_FEE_POLICY,
    FeePolicy,
    UnsupportedFeePolicyError,
    fee_policy_from_metadata,
)
from oracle.venue.kalshi.rest import KalshiClientError, parse_kalshi_orderbook
from oracle.venue.kalshi.schemas import KalshiMarket, OrderbookLevel, PriceSnapshot

logger = logging.getLogger(__name__)

UNSUPPORTED_FEE_TYPE = "unsupported"


@runtime_checkable
class FeeMetadataClient(Protocol):
    async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError

    async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]:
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
        policy = await self._fee_policy(result.market)
        if isinstance(policy, UnsupportedFeePolicyError):
            # The general table keeps manual forecasts working; campaign signals skip the market.
            return market_reveal_from_ingestion(
                result,
                fee_multiplier_source=f"unsupported: {policy}",
                fee_type=UNSUPPORTED_FEE_TYPE,
            )
        return market_reveal_from_ingestion(
            result,
            fee_multiplier=float(policy.multiplier),
            fee_multiplier_source=policy.source,
            fee_type=policy.fee_type.value,
        )

    async def refresh_market_for_recommendation(self, ticker: str) -> MarketReveal:
        return await self.reveal_market(ticker)

    async def _fee_policy(self, market: KalshiMarket) -> FeePolicy | UnsupportedFeePolicyError:
        """The event-override-aware policy that decisions, fills and valuation also resolve."""
        if not isinstance(self._client, FeeMetadataClient):
            return GENERAL_FEE_POLICY
        client = cast(FeeMetadataClient, self._client)
        event: dict[str, JsonValue] = {}
        if market.event_ticker is not None:
            event = await _metadata_or_empty(client.get_event_metadata, market.event_ticker)
        series_ticker = market.series_ticker or _text(event.get("series_ticker"))
        series = (
            await _metadata_or_empty(client.get_series_metadata, series_ticker)
            if series_ticker is not None
            else {}
        )
        try:
            return fee_policy_from_metadata(event, series or None)
        except UnsupportedFeePolicyError as exc:
            logger.warning("Kalshi fee policy for %s is not modeled: %s", market.ticker, exc)
            return exc


async def _metadata_or_empty(
    fetch: Callable[[str], Awaitable[dict[str, JsonValue]]],
    ticker: str,
) -> dict[str, JsonValue]:
    try:
        return await fetch(ticker)
    except KalshiClientError as exc:
        if exc.status_code != 404:
            raise
        logger.warning("Kalshi fee metadata %s is missing; using the general schedule", ticker)
        return {}


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def market_reveal_from_ingestion(
    result: MarketIngestionResult,
    *,
    fee_multiplier: float = 1.0,
    fee_multiplier_source: str = "general_schedule",
    fee_type: str = "quadratic",
) -> MarketReveal:
    snapshot = result.price_snapshot
    diagnostics = _diagnostics(
        result,
        snapshot,
        fee_multiplier_source=fee_multiplier_source,
    )
    diagnostics["fee_type"] = fee_type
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
