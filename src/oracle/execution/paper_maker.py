"""Paper fills for resting maker orders, from public trade prints only.

The rule, which is an UPPER BOUND on what a real resting order would earn:

1. Only a print strictly THROUGH our price fills us. A YES taker paying more than our YES ask
   (our NO bid's complement) swept our level first. A print at our own price never fills us:
   we assume we are last in the queue at our level, so every at-price print went to the queue
   ahead of us. Book changes without a print never fill us.
2. A print counts only after the post time plus one poll of latency, and only before the
   order's pre-event cutoff: a real order would already be cancelled by then.
3. A print fills at most its own size, and fills our price, never the print's.
4. Block trades are negotiated off the book and never fill a resting order.

What it cannot see, and why it is optimistic: our order is hypothetical, so the market never
reacts to it; a real order can be picked off by takers who see it, and a real cancel takes time
while this one is instant. Paper maker results need a demo soak before any live capital.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from oracle.core.units import PRICE_SCALE
from oracle.marketdata.tape import TradePrint
from oracle.trading.schemas import OutcomeSide

FILL_MODEL_LABEL = "paper maker upper bound: strictly-through prints, last in queue"


@dataclass(frozen=True, slots=True)
class MakerOrderView:
    ticker: str
    side: OutcomeSide
    limit_price_units: int
    remaining_units: int
    fillable_after: datetime
    fillable_until: datetime | None = None


@dataclass(frozen=True, slots=True)
class MakerFill:
    trade: TradePrint
    quantity_units: int


def trades_through(order: MakerOrderView, trade: TradePrint) -> bool:
    """Whether ``trade`` printed strictly through a resting bid of ``order``."""
    if trade.ticker != order.ticker or trade.is_block_trade:
        return False
    if trade.created_time <= order.fillable_after:
        return False
    if order.fillable_until is not None and trade.created_time >= order.fillable_until:
        return False
    if order.side is OutcomeSide.NO:
        # A NO bid at n is a YES ask at 1 - n; a YES taker above it swept it.
        return (
            trade.taker_outcome_side is OutcomeSide.YES
            and trade.yes_price_units > PRICE_SCALE - order.limit_price_units
        )
    return (
        trade.taker_outcome_side is OutcomeSide.NO
        and trade.no_price_units > PRICE_SCALE - order.limit_price_units
    )


def maker_fills(
    order: MakerOrderView,
    trades: Iterable[TradePrint],
    *,
    consumed: frozenset[str] = frozenset(),
) -> tuple[MakerFill, ...]:
    """Fills, oldest print first, up to what rests; a print already used fills nothing."""
    remaining = order.remaining_units
    fills: list[MakerFill] = []
    for trade in sorted(trades, key=lambda item: (item.created_time, item.trade_id)):
        if remaining <= 0:
            break
        if trade.trade_id in consumed or not trades_through(order, trade):
            continue
        quantity = min(remaining, trade.count_units)
        fills.append(MakerFill(trade, quantity))
        remaining -= quantity
    return tuple(fills)
