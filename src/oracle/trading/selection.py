"""Scan-time ranking: expected trading PnL per forecast dollar.

Inputs are only what a market listing carries at scan time (top-of-book prices and sizes,
horizon), never anything a forecast produced. For one market, in 1e-4 USD per contract:

    s       = disagreement_sd * real_edge_share * h
              the SD of the real edge in (blind forecast - mid); h = 1 when the horizon is at
              least preferred_horizon_seconds, else short_horizon_edge_bps / 10,000
    c_side  = (ask - bid) / 2 + taker fee at that side's ask   (entry cost from the mid)
    g(c)    = E[max(d - c, 0)] for d ~ N(0, s) = s * phi(c / s) - c * (1 - Phi(c / s))
    Q_yes   = min(YES ask size, market cap / YES ask)          (depth-capped, not volume)
    Q_no    = min(YES bid size, market cap / NO ask)
    E[PnL]  = g(c_yes) * Q_yes + g(c_no) * Q_no
              (d > c_yes buys YES, d < -c_no buys NO; the two tails are disjoint)
    score   = E[PnL] / expected cost of one forecast

``score_bps`` stores the score in thousandths (1,000 is break-even), clamped to 0..10,000.
Eligibility cuts (mid band, spread, excluded series) are applied before scoring. Floats are
fine here: this only ranks markets and never prices money.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from decimal import Decimal

from oracle.trading.schemas import SelectorRules
from oracle.venue.kalshi.fees import taker_trade_fee_per_unit_microdollars
from oracle.venue.kalshi.schemas import KalshiMarket

SCORE_SCALE = 1_000
MAX_SCORE_BPS = 10_000


@dataclass(frozen=True, slots=True)
class SelectionContext:
    selector: SelectorRules
    market_cap_microdollars: int
    forecast_cost_microdollars: int

    def __post_init__(self) -> None:
        if self.market_cap_microdollars < 0 or self.forecast_cost_microdollars <= 0:
            raise ValueError("selection needs a nonnegative cap and a positive forecast cost")


@dataclass(frozen=True, slots=True)
class Quote:
    yes_bid_units: int
    yes_ask_units: int
    yes_bid_size: float
    yes_ask_size: float

    @property
    def mid_units(self) -> float:
        return (self.yes_bid_units + self.yes_ask_units) / 2


def series_excluded(series_ticker: str | None, selector: SelectorRules) -> bool:
    if not series_ticker:
        return False
    upper = series_ticker.upper()
    return any(re.search(pattern, upper) for pattern in selector.exclude_series_patterns)


def market_quote(market: KalshiMarket) -> Quote | None:
    """The two-sided top of book a listing carries, or None when either side is empty."""
    snapshot = market.price_snapshot
    if snapshot is None or snapshot.yes_bid is None or snapshot.yes_ask is None:
        return None
    bid = round(snapshot.yes_bid * 10_000)
    ask = round(snapshot.yes_ask * 10_000)
    if not 0 < bid <= ask < 10_000:
        return None
    return Quote(bid, ask, snapshot.yes_bid_size or 0.0, snapshot.yes_ask_size or 0.0)


def expected_pnl_per_forecast_dollar(
    quote: Quote,
    *,
    seconds_to_horizon: float,
    context: SelectionContext,
) -> float:
    selector = context.selector
    horizon_factor = (
        1.0
        if seconds_to_horizon >= selector.preferred_horizon_seconds
        else selector.short_horizon_edge_bps / 10_000
    )
    sigma = selector.disagreement_sd_units * selector.real_edge_share_bps / 10_000 * horizon_factor
    no_ask = 10_000 - quote.yes_bid_units
    yes_gain = _tail_gain(sigma, _entry_cost(quote, quote.yes_ask_units))
    no_gain = _tail_gain(sigma, _entry_cost(quote, no_ask))
    cap_dollars = context.market_cap_microdollars / 1_000_000
    yes_contracts = min(quote.yes_ask_size, cap_dollars / (quote.yes_ask_units / 10_000))
    no_contracts = min(quote.yes_bid_size, cap_dollars / (no_ask / 10_000))
    pnl_dollars = (yes_gain * yes_contracts + no_gain * no_contracts) / 10_000
    return pnl_dollars / (context.forecast_cost_microdollars / 1_000_000)


def score_bps(ratio: float) -> int:
    return max(0, min(MAX_SCORE_BPS, round(ratio * SCORE_SCALE)))


def _entry_cost(quote: Quote, entry_price_units: int) -> float:
    half_spread = (quote.yes_ask_units - quote.yes_bid_units) / 2
    fee = taker_trade_fee_per_unit_microdollars(entry_price_units, Decimal(1))
    # One 0.01-contract unit's fee in microdollars equals one contract's fee in 1e-4 USD.
    return half_spread + fee


def _tail_gain(sigma: float, cost: float) -> float:
    """E[max(d - cost, 0)] for d ~ N(0, sigma), in the units of sigma and cost."""
    if sigma <= 0:
        return 0.0
    z = cost / sigma
    density = math.exp(-z * z / 2) / math.sqrt(2 * math.pi)
    upper_tail = 0.5 * math.erfc(z / math.sqrt(2))
    return sigma * density - cost * upper_tail
