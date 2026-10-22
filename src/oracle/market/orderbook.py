from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from oracle.core.types import JsonValue

_PRICE_PLACES = 4
_QUANTITY_PLACES = 2
_LIVE_SIDES = ("yes_dollars", "no_dollars")


class OrderbookFormatError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class OrderbookDepth:
    """One resting bid level: price in dollars [0, 1], quantity in contracts."""

    price: Decimal
    quantity: Decimal


@dataclass(frozen=True, slots=True)
class ExactOrderbook:
    """Bids per side, ascending by price, so the best bid is last."""

    yes_bids: tuple[OrderbookDepth, ...]
    no_bids: tuple[OrderbookDepth, ...]


def parse_exact_orderbook(payload: dict[str, JsonValue]) -> ExactOrderbook:
    fixed_point = payload.get("orderbook_fp")
    if isinstance(fixed_point, dict):
        if not any(side in fixed_point for side in _LIVE_SIDES):
            raise OrderbookFormatError(
                "orderbook_fp carries neither yes_dollars nor no_dollars"
            )
        return ExactOrderbook(
            yes_bids=_levels(fixed_point.get("yes_dollars"), cents=False),
            no_bids=_levels(fixed_point.get("no_dollars"), cents=False),
        )
    legacy = payload.get("orderbook")
    if isinstance(legacy, dict):
        return ExactOrderbook(
            yes_bids=_levels(legacy.get("yes"), cents=True),
            no_bids=_levels(legacy.get("no"), cents=True),
        )
    raise OrderbookFormatError("orderbook payload has no supported depth")


def _levels(value: JsonValue | None, *, cents: bool) -> tuple[OrderbookDepth, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise OrderbookFormatError("orderbook side must be a list")
    levels: list[OrderbookDepth] = []
    for entry in value:
        if not isinstance(entry, list) or len(entry) < 2:
            raise OrderbookFormatError("orderbook level must contain price and quantity")
        price = _price(entry[0], cents=cents)
        quantity = _exact_decimal(entry[1], field="quantity", places=_QUANTITY_PLACES)
        if quantity < 0:
            raise OrderbookFormatError(f"orderbook quantity is negative: {quantity}")
        levels.append(OrderbookDepth(price=price, quantity=quantity))
    return tuple(sorted(levels, key=lambda level: level.price))


def _price(value: JsonValue, *, cents: bool) -> Decimal:
    if cents:
        raw = _exact_decimal(value, field="price", places=_PRICE_PLACES)
        if raw != raw.to_integral_value():
            raise OrderbookFormatError(
                f"legacy orderbook price must be integral cents: {value!r}"
            )
        price = raw / Decimal(100)
    else:
        price = _exact_decimal(value, field="price", places=_PRICE_PLACES)
    if not Decimal(0) <= price <= Decimal(1):
        raise OrderbookFormatError(f"orderbook price is outside [0, 1]: {price}")
    return price


def _exact_decimal(value: JsonValue, *, field: str, places: int) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise OrderbookFormatError(f"orderbook {field} is not numeric: {value!r}")
    text = str(value).strip()
    if "e" in text.lower():
        raise OrderbookFormatError(f"orderbook {field} uses exponent notation: {value!r}")
    try:
        number = Decimal(text)
    except InvalidOperation as exc:
        raise OrderbookFormatError(f"orderbook {field} is not numeric: {value!r}") from exc
    if not number.is_finite():
        raise OrderbookFormatError(f"orderbook {field} is not finite: {value!r}")
    exponent = number.normalize().as_tuple().exponent
    if not isinstance(exponent, int) or exponent < -places:
        raise OrderbookFormatError(
            f"orderbook {field} exceeds {places} decimal places: {value!r}"
        )
    return number
