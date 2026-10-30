from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol, cast

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.core.units import parse_price_units, parse_quantity_units, principal_microdollars
from oracle.trading.risk import take_ladder
from oracle.trading.schemas import (
    BrokerId,
    Fill,
    OrderEvent,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    hash_model,
    two_sided_spread_allowed,
)
from oracle.trading.universe import build_contract_version, trade_cutoff
from oracle.venue.kalshi.fees import (
    incremental_taker_fees_microdollars,
    taker_order_cost_microdollars,
)
from oracle.venue.kalshi.orderbook import OrderbookDepth, parse_exact_orderbook
from oracle.venue.kalshi.rest import (
    KalshiClientError,
    exchange_trading_active,
    parse_kalshi_market,
)
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus


class PaperClock(Protocol):
    def now(self) -> datetime: ...

    async def advance(self, seconds: int) -> None: ...


class PaperMarketClient(Protocol):
    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        """Return {"market": ...} enriched exactly as the universe scan enriches it."""
        ...

    async def get_orderbook_payload(
        self,
        ticker: str,
        *,
        depth: int | None = None,
    ) -> dict[str, JsonValue]: ...


class ExchangeStatusClient(Protocol):
    async def get_exchange_status_payload(self) -> dict[str, JsonValue]: ...


@dataclass(frozen=True, slots=True)
class PaperExecutionResult:
    intent: OrderIntent
    events: tuple[OrderEvent, ...]
    fills: tuple[Fill, ...]
    cancelled_quantity_units: int
    orderbook_hash: str
    label: str = "simulated book-cross fills"


_Levels = tuple[tuple[int, int], ...]


class PaperOrderRejectedError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class EntryBand:
    """Inclusive offer-price range, in 1e-4 USD units, a mandate allows a buy to fill at."""

    min_price_units: int
    max_price_units: int
    # A taker entry also needs a two-sided YES book no wider than this; None skips the check.
    max_spread_units: int | None = None

    def __post_init__(self) -> None:
        if not 0 < self.min_price_units <= self.max_price_units < 10_000:
            raise ValueError("entry band must satisfy 0 < min <= max < 1")

    def allows(self, price_units: int) -> bool:
        return self.min_price_units <= price_units <= self.max_price_units

    def allows_book(self, yes_bids: _Levels, no_bids: _Levels) -> bool:
        if self.max_spread_units is None:
            return True
        best_yes_bid = max((price for price, quantity in yes_bids if quantity > 0), default=None)
        best_no_bid = max((price for price, quantity in no_bids if quantity > 0), default=None)
        yes_ask = None if best_no_bid is None else 10_000 - best_no_bid
        return two_sided_spread_allowed(best_yes_bid, yes_ask, self.max_spread_units)


class PaperBroker:
    def __init__(
        self,
        *,
        market_client: PaperMarketClient,
        clock: PaperClock,
        risk_is_approved: Callable[[], bool],
        dispatch_delay_seconds: int = 2,
        exchange_status: ExchangeStatusClient | None = None,
        self_trade_check: Callable[[OrderIntent], str | None] | None = None,
    ) -> None:
        if dispatch_delay_seconds < 0:
            raise ValueError("paper dispatch delay cannot be negative")
        self._market_client = market_client
        self._clock = clock
        self._risk_is_approved = risk_is_approved
        self._dispatch_delay_seconds = dispatch_delay_seconds
        self._exchange_status = exchange_status
        self._self_trade_check = self_trade_check

    async def execute(
        self,
        intent: OrderIntent,
        *,
        expected_contract_hash: str,
        fee_multiplier: Decimal = Decimal(1),
        max_cost_microdollars: int | None = None,
        entry_band: EntryBand | None = None,
    ) -> PaperExecutionResult:
        if intent.broker is not BrokerId.PAPER:
            raise PaperOrderRejectedError("paper broker accepts only paper order intents")
        if not self._risk_is_approved():
            raise PaperOrderRejectedError("risk approval is no longer active")
        created = order_event(intent.id, 1, OrderEventKind.CREATED, intent.created_at)
        await self._clock.advance(self._dispatch_delay_seconds)
        now = self._clock.now()
        market = await self._current_market(intent.ticker)
        _revalidate_market(market, expected_contract_hash=expected_contract_hash, now=now)
        if self._exchange_status is not None:
            status = await self._exchange_status.get_exchange_status_payload()
            exchange_index = market_exchange_index(market)
            if not exchange_trading_active(status, exchange_index):
                raise PaperOrderRejectedError(
                    f"Kalshi exchange index {exchange_index} is not trading"
                )
        if not self._risk_is_approved():
            raise PaperOrderRejectedError("risk approval changed during dispatch")
        # The account must never trade with itself: a cross of its own resting order is refused.
        conflict = self._self_trade_check(intent) if self._self_trade_check else None
        if conflict is not None:
            raise PaperOrderRejectedError(f"self-trade guard: {conflict}")
        payload = await self._market_client.get_orderbook_payload(intent.ticker, depth=None)
        orderbook_hash = sha256_json(cast(JsonValue, payload))
        crossed = cross_orderbook(intent, payload, entry_band=entry_band)
        if max_cost_microdollars is not None:
            crossed = fit_order_cost(
                crossed,
                max_cost_microdollars=max_cost_microdollars,
                fee_multiplier=fee_multiplier,
            )
        fees = incremental_taker_fees_microdollars(
            tuple((price, quantity) for price, quantity in crossed),
            fee_multiplier=fee_multiplier,
        )
        events: list[OrderEvent] = [created]
        fills: list[Fill] = []
        filled_quantity = sum(quantity for _, quantity in crossed)
        sequence = 2
        previous_hash = created.event_hash
        cumulative_quantity = 0
        for index, ((price_units, quantity_units), fee) in enumerate(
            zip(crossed, fees, strict=True),
            start=1,
        ):
            cumulative_quantity += quantity_units
            terminal_fill = cumulative_quantity == intent.quantity_units
            event = order_event(
                intent.id,
                sequence,
                OrderEventKind.FILLED if terminal_fill else OrderEventKind.PARTIALLY_FILLED,
                now,
                quantity_units=quantity_units,
                price_units=price_units,
                detail=f"simulated_book_cross orderbook_hash={orderbook_hash}",
                previous_hash=previous_hash,
            )
            events.append(event)
            fill_id = f"paper_fill_{sha256_json({'intent': intent.id, 'index': index})[:32]}"
            fills.append(
                Fill(
                    id=fill_id,
                    order_intent_id=intent.id,
                    order_event_sequence=sequence,
                    broker_fill_id=fill_id,
                    quantity_units=quantity_units,
                    price_units=price_units,
                    principal_microdollars=principal_microdollars(price_units, quantity_units),
                    fee_microdollars=fee,
                    filled_at=now,
                )
            )
            previous_hash = event.event_hash
            sequence += 1
        cancelled = intent.quantity_units - filled_quantity
        if cancelled:
            events.append(
                order_event(
                    intent.id,
                    sequence,
                    OrderEventKind.CANCELLED,
                    now,
                    quantity_units=cancelled,
                    previous_hash=previous_hash,
                    detail=(
                        "IOC remainder cancelled after simulated book crossing "
                        f"orderbook_hash={orderbook_hash}"
                    ),
                )
            )
        return PaperExecutionResult(
            intent=intent,
            events=tuple(events),
            fills=tuple(fills),
            cancelled_quantity_units=cancelled,
            orderbook_hash=orderbook_hash,
        )

    async def _current_market(self, ticker: str) -> KalshiMarket:
        payload = await self._market_client.get_market_payload(ticker)
        raw_market = payload.get("market", payload)
        if not isinstance(raw_market, dict):
            raise PaperOrderRejectedError("direct market payload is malformed")
        try:
            return parse_kalshi_market(raw_market)
        except (KalshiClientError, ValueError) as exc:
            raise PaperOrderRejectedError(f"market payload is invalid: {exc}") from exc


def cross_orderbook(
    intent: OrderIntent,
    payload: dict[str, JsonValue],
    *,
    entry_band: EntryBand | None = None,
) -> tuple[tuple[int, int], ...]:
    yes_bids, no_bids = exact_orderbook(payload)
    # A book that widened after the decision must not fill at all.
    if entry_band is not None and not entry_band.allows_book(yes_bids, no_bids):
        return ()
    opposing = no_bids if intent.side is OutcomeSide.YES else yes_bids
    levels = sorted(opposing, reverse=True)
    remaining = intent.quantity_units
    crossed: list[tuple[int, int]] = []
    for bid_price_units, available in levels:
        offer_price_units = 10_000 - bid_price_units
        if offer_price_units > intent.limit_price_units:
            continue
        # A book that fell after the decision must not fill under the mandate's floor.
        if entry_band is not None and not entry_band.allows(offer_price_units):
            continue
        quantity = min(remaining, available)
        if quantity <= 0:
            continue
        crossed.append((offer_price_units, quantity))
        remaining -= quantity
        if remaining == 0:
            break
    return tuple(crossed)


def market_exchange_index(market: KalshiMarket) -> int:
    value = market.raw.get("exchange_index")
    if value is None:
        return 0
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise PaperOrderRejectedError(f"market exchange_index is malformed: {value!r}")
    return value


def fit_order_cost(
    crossed: tuple[tuple[int, int], ...],
    *,
    max_cost_microdollars: int,
    fee_multiplier: Decimal,
) -> tuple[tuple[int, int], ...]:
    """Trim an IOC cross so principal plus fees stay within the approved reservation.

    The book can move between decision and dispatch; a capped fill is what a max-cost order
    would do, where rejecting after the simulated fill would bias the paper sample.
    """

    def cost(quantity: int) -> int:
        fills = take_ladder(crossed, quantity)
        return taker_order_cost_microdollars(fills, fee_multiplier=fee_multiplier) if fills else 0

    total = sum(quantity for _, quantity in crossed)
    if cost(total) <= max_cost_microdollars:
        return crossed
    low, high = 0, total
    while low < high:
        middle = (low + high + 1) // 2
        if cost(middle) <= max_cost_microdollars:
            low = middle
        else:
            high = middle - 1
    return take_ladder(crossed, low) or ()


def exact_orderbook(
    payload: dict[str, JsonValue],
) -> tuple[tuple[tuple[int, int], ...], tuple[tuple[int, int], ...]]:
    """Return (yes_bids, no_bids) as (price_units, quantity_units), dropping empty levels."""
    try:
        book = parse_exact_orderbook(payload)
        return _exact_levels(book.yes_bids), _exact_levels(book.no_bids)
    except ValueError as exc:
        raise PaperOrderRejectedError(f"order book is not exact: {exc}") from exc


def _exact_levels(levels: tuple[OrderbookDepth, ...]) -> tuple[tuple[int, int], ...]:
    exact: list[tuple[int, int]] = []
    for level in levels:
        price_units = parse_price_units(format(level.price, "f"))
        quantity_units = parse_quantity_units(format(level.quantity, "f"))
        if quantity_units:
            exact.append((price_units, quantity_units))
    return tuple(exact)


def _revalidate_market(
    market: KalshiMarket,
    *,
    expected_contract_hash: str,
    now: datetime,
) -> None:
    if market.status is not MarketStatus.ACTIVE:
        raise PaperOrderRejectedError("market is no longer active")
    if market.close_time is None or market.close_time <= now:
        raise PaperOrderRejectedError("market is closed or lacks a close time")
    cutoff = trade_cutoff(market)
    if cutoff is not None and cutoff <= now:
        raise PaperOrderRejectedError(
            f"event has started or its result is due (trade cutoff {cutoff.isoformat()})"
        )
    try:
        current = build_contract_version(market, observed_at=now)
    except ValueError as exc:
        raise PaperOrderRejectedError(f"contract metadata is incomplete: {exc}") from exc
    if current.content_hash != expected_contract_hash:
        raise PaperOrderRejectedError("material contract terms changed before dispatch")


def order_event(
    order_intent_id: str,
    sequence: int,
    kind: OrderEventKind,
    occurred_at: datetime,
    *,
    broker_order_id: str | None = None,
    quantity_units: int | None = None,
    price_units: int | None = None,
    detail: str | None = None,
    previous_hash: str | None = None,
) -> OrderEvent:
    draft = OrderEvent.model_construct(
        order_intent_id=order_intent_id,
        sequence=sequence,
        kind=kind,
        occurred_at=occurred_at,
        broker_order_id=broker_order_id,
        quantity_units=quantity_units,
        price_units=price_units,
        detail=detail,
        previous_hash=previous_hash,
        event_hash="0" * 64,
    )
    return OrderEvent.model_validate(
        {**draft.model_dump(), "event_hash": hash_model(draft, "event_hash")}
    )
