from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol, cast

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import parse_kalshi_market
from oracle.market.schemas import KalshiMarket, MarketStatus
from oracle.trading.fees import incremental_taker_fees_microdollars
from oracle.trading.schemas import (
    BrokerId,
    Fill,
    OrderEvent,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    hash_model,
)
from oracle.trading.types import parse_price_units, parse_quantity_units, principal_microdollars
from oracle.trading.universe import build_contract_version


class PaperClock(Protocol):
    def now(self) -> datetime: ...

    async def advance(self, seconds: int) -> None: ...


class PaperMarketClient(Protocol):
    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]: ...

    async def get_orderbook_payload(
        self,
        ticker: str,
        *,
        depth: int | None = None,
    ) -> dict[str, JsonValue]: ...


@dataclass(frozen=True, slots=True)
class PaperExecutionResult:
    intent: OrderIntent
    events: tuple[OrderEvent, ...]
    fills: tuple[Fill, ...]
    cancelled_quantity_units: int
    orderbook_hash: str
    label: str = "simulated book-cross fills"


class PaperOrderRejectedError(RuntimeError):
    pass


class PaperBroker:
    def __init__(
        self,
        *,
        market_client: PaperMarketClient,
        clock: PaperClock,
        risk_is_approved: Callable[[], bool],
        dispatch_delay_seconds: int = 2,
    ) -> None:
        if dispatch_delay_seconds < 0:
            raise ValueError("paper dispatch delay cannot be negative")
        self._market_client = market_client
        self._clock = clock
        self._risk_is_approved = risk_is_approved
        self._dispatch_delay_seconds = dispatch_delay_seconds

    async def execute(
        self,
        intent: OrderIntent,
        *,
        expected_contract_hash: str,
        fee_multiplier: Decimal = Decimal(1),
    ) -> PaperExecutionResult:
        if intent.broker is not BrokerId.PAPER:
            raise PaperOrderRejectedError("paper broker accepts only paper order intents")
        if not self._risk_is_approved():
            raise PaperOrderRejectedError("risk approval is no longer active")
        created = order_event(intent.id, 1, OrderEventKind.CREATED, intent.created_at)
        await self._clock.advance(self._dispatch_delay_seconds)
        now = self._clock.now()
        market_payload = await self._market_client.get_live_market_payload(intent.ticker)
        raw_market = market_payload.get("market", market_payload)
        if not isinstance(raw_market, dict):
            raise PaperOrderRejectedError("direct market payload is malformed")
        market = parse_kalshi_market(raw_market)
        _revalidate_market(market, expected_contract_hash=expected_contract_hash, now=now)
        if not self._risk_is_approved():
            raise PaperOrderRejectedError("risk approval changed during dispatch")
        payload = await self._market_client.get_orderbook_payload(intent.ticker, depth=None)
        orderbook_hash = sha256_json(cast(JsonValue, payload))
        crossed = cross_orderbook(intent, payload)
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


def cross_orderbook(
    intent: OrderIntent,
    payload: dict[str, JsonValue],
) -> tuple[tuple[int, int], ...]:
    yes_bids, no_bids = exact_orderbook(payload)
    opposing = no_bids if intent.side is OutcomeSide.YES else yes_bids
    levels = sorted(opposing, reverse=True)
    remaining = intent.quantity_units
    crossed: list[tuple[int, int]] = []
    for bid_price_units, available in levels:
        offer_price_units = 10_000 - bid_price_units
        if offer_price_units > intent.limit_price_units:
            continue
        quantity = min(remaining, available)
        if quantity <= 0:
            continue
        crossed.append((offer_price_units, quantity))
        remaining -= quantity
        if remaining == 0:
            break
    return tuple(crossed)


def exact_orderbook(
    payload: dict[str, JsonValue],
) -> tuple[tuple[tuple[int, int], ...], tuple[tuple[int, int], ...]]:
    fixed = payload.get("orderbook_fp")
    if isinstance(fixed, dict):
        return (
            _exact_levels(fixed.get("yes"), fixed_point=True),
            _exact_levels(fixed.get("no"), fixed_point=True),
        )
    legacy = payload.get("orderbook")
    if not isinstance(legacy, dict):
        raise PaperOrderRejectedError("order book payload has no supported depth")
    return (
        _exact_levels(legacy.get("yes"), fixed_point=False),
        _exact_levels(legacy.get("no"), fixed_point=False),
    )


def _exact_levels(value: object, *, fixed_point: bool) -> tuple[tuple[int, int], ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise PaperOrderRejectedError("order book side is not a list")
    levels: list[tuple[int, int]] = []
    for raw in value:
        if not isinstance(raw, list) or len(raw) < 2:
            raise PaperOrderRejectedError("order book level is malformed")
        try:
            if fixed_point:
                price_units = parse_price_units(_decimal_text(raw[0]))
            else:
                cents = Decimal(_decimal_text(raw[0]))
                if cents != cents.to_integral_value():
                    raise ValueError("legacy price is not integral cents")
                price_units = parse_price_units(str(cents / Decimal(100)))
            quantity_units = parse_quantity_units(_decimal_text(raw[1]))
        except ValueError as exc:
            raise PaperOrderRejectedError(f"order book level is not exact: {exc}") from exc
        if quantity_units == 0:
            continue
        levels.append((price_units, quantity_units))
    return tuple(levels)


def _decimal_text(value: object) -> str:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise ValueError("order book value is not numeric")
    decimal = Decimal(str(value))
    if not decimal.is_finite():
        raise ValueError("order book value is not finite")
    return format(decimal, "f")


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
    current = build_contract_version(market, observed_at=now)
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
