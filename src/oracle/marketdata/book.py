"""Two-sided views of a recorded Kalshi order book in exact units."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.core.units import PRICE_SCALE, parse_price_units
from oracle.trading.paper import exact_orderbook
from oracle.trading.schemas import OutcomeSide

DEFAULT_TICK_UNITS = 100


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    """Bids per side as (price_units, quantity_units), best first."""

    ticker: str
    yes_bids: tuple[tuple[int, int], ...]
    no_bids: tuple[tuple[int, int], ...]
    observed_at: datetime
    payload_hash: str

    @classmethod
    def from_payload(
        cls, ticker: str, payload: dict[str, JsonValue], *, observed_at: datetime
    ) -> BookSnapshot:
        yes_bids, no_bids = exact_orderbook(payload)
        return cls(
            ticker=ticker,
            yes_bids=tuple(sorted(yes_bids, reverse=True)),
            no_bids=tuple(sorted(no_bids, reverse=True)),
            observed_at=observed_at,
            payload_hash=sha256_json(cast(JsonValue, payload)),
        )

    def bids(self, side: OutcomeSide) -> tuple[tuple[int, int], ...]:
        return self.yes_bids if side is OutcomeSide.YES else self.no_bids

    def best_bid(self, side: OutcomeSide) -> int | None:
        levels = self.bids(side)
        return levels[0][0] if levels else None

    @property
    def best_yes_bid(self) -> int | None:
        return self.best_bid(OutcomeSide.YES)

    @property
    def best_yes_ask(self) -> int | None:
        best_no = self.best_bid(OutcomeSide.NO)
        return None if best_no is None else PRICE_SCALE - best_no

    @property
    def yes_mid_units(self) -> int | None:
        """Midpoint rounded down to a whole unit; None unless both sides are quoted."""
        bid, ask = self.best_yes_bid, self.best_yes_ask
        if bid is None or ask is None or bid >= ask:
            return None
        return (bid + ask) // 2

    def would_take(self, side: OutcomeSide, price_units: int) -> bool:
        """Whether a bid on ``side`` at ``price_units`` would match a resting opposite bid."""
        opposite = OutcomeSide.NO if side is OutcomeSide.YES else OutcomeSide.YES
        best = self.best_bid(opposite)
        return best is not None and best + price_units >= PRICE_SCALE

    def quantity_at_or_better(self, side: OutcomeSide, price_units: int) -> int:
        """Displayed bid quantity on ``side`` at ``price_units`` or better: our queue ahead."""
        return sum(quantity for price, quantity in self.bids(side) if price >= price_units)


def tick_units(price_ranges: Sequence[object] | None, price_units: int) -> int:
    """Tick of the price range containing ``price_units``; one cent when unpublished."""
    if not price_ranges:
        return DEFAULT_TICK_UNITS
    for item in price_ranges:
        if not isinstance(item, dict):
            raise ValueError("price range entries must be objects")
        start = parse_price_units(str(item["start"]))
        end = parse_price_units(str(item["end"]))
        step = parse_price_units(str(item["step"]))
        if step <= 0:
            raise ValueError("price range step must be positive")
        if start <= price_units < end or (price_units == end == PRICE_SCALE):
            return step
    raise ValueError(f"price {price_units} lies outside every published price range")
