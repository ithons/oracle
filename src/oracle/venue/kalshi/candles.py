"""Kalshi candlestick parsing and the market midpoint at a moment.

Price data: nothing here may reach a blind phase. Callers are the supervisor's markout step
and the post-forecast decision path.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

from oracle.core.types import JsonValue
from oracle.core.units import parse_price_units

# Beyond this YES spread the quote midpoint says little; the last trade stands in for it.
MID_FALLBACK_SPREAD_UNITS = 1_000


class MidSource(StrEnum):
    QUOTE = "quote_mid"
    LAST_TRADE = "last_trade"
    MISSING = "missing"


@dataclass(frozen=True, slots=True)
class Candle:
    end: datetime
    yes_bid_units: int | None
    yes_ask_units: int | None
    last_trade_units: int | None


@dataclass(frozen=True, slots=True)
class Mid:
    units: int | None
    source: MidSource


class CandlestickPayloadError(ValueError):
    pass


def parse_candles(payload: Mapping[str, JsonValue], ticker: str) -> tuple[Candle, ...]:
    """Candles of ``ticker`` from a batch candlestick response, oldest first."""
    markets = payload.get("markets")
    if not isinstance(markets, list):
        raise CandlestickPayloadError("candlestick response has no markets list")
    for market in markets:
        if isinstance(market, dict) and market.get("market_ticker") == ticker:
            raw = market.get("candlesticks")
            if not isinstance(raw, list):
                raise CandlestickPayloadError(f"{ticker} candlesticks are not a list")
            return tuple(sorted((_candle(item) for item in raw), key=lambda candle: candle.end))
    return ()


def candle_mid(candle: Candle, *, max_spread_units: int = MID_FALLBACK_SPREAD_UNITS) -> Mid:
    bid, ask = candle.yes_bid_units, candle.yes_ask_units
    if bid is not None and ask is not None and 0 < bid <= ask and ask - bid <= max_spread_units:
        return Mid((bid + ask) // 2, MidSource.QUOTE)
    if candle.last_trade_units is not None:
        return Mid(candle.last_trade_units, MidSource.LAST_TRADE)
    return Mid(None, MidSource.MISSING)


def mid_at(candles: tuple[Candle, ...], at: datetime) -> Mid:
    """The midpoint in force at ``at``: the latest candle that ended by then."""
    in_force = [candle for candle in candles if candle.end <= at]
    if not in_force:
        return Mid(None, MidSource.MISSING)
    return candle_mid(in_force[-1])


def _candle(raw: JsonValue) -> Candle:
    if not isinstance(raw, dict):
        raise CandlestickPayloadError("candlestick entry is not an object")
    end = raw.get("end_period_ts")
    if isinstance(end, bool) or not isinstance(end, int):
        raise CandlestickPayloadError("candlestick has no integer end_period_ts")
    price = raw.get("price")
    trade = None
    if isinstance(price, dict):
        # A period without trades carries only the previous trade price.
        trade = _units(price.get("close_dollars"))
        if trade is None:
            trade = _units(price.get("previous_dollars"))
    return Candle(
        end=datetime.fromtimestamp(end, tz=UTC),
        yes_bid_units=_close_units(raw.get("yes_bid")),
        yes_ask_units=_close_units(raw.get("yes_ask")),
        last_trade_units=trade,
    )


def _close_units(side: JsonValue) -> int | None:
    return _units(side.get("close_dollars")) if isinstance(side, dict) else None


def _units(value: JsonValue) -> int | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CandlestickPayloadError(f"candlestick price is not a dollar string: {value!r}")
    try:
        return parse_price_units(value)
    except ValueError as exc:
        raise CandlestickPayloadError(f"invalid candlestick price {value!r}") from exc
