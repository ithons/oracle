"""The recent-move guard: never fade a large move the forecast did not see.

Across 12,238 settled Kalshi markets, blind fades of 10 cent moves over 1 to 6 hours lost
18 to 25% per trade at settlement: large short-horizon moves carry information.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from oracle.trading.schemas import OutcomeSide
from oracle.venue.kalshi.candles import Candle, mid_at

MOVE_HORIZONS: tuple[tuple[str, timedelta], ...] = (
    ("1h", timedelta(hours=1)),
    ("3h", timedelta(hours=3)),
    ("6h", timedelta(hours=6)),
)
LONGEST_MOVE_HORIZON = MOVE_HORIZONS[-1][1]
# Minute candles; the batch endpoint also returns the one in force at the window start.
MOVE_CANDLE_MINUTES = 1


@dataclass(frozen=True, slots=True)
class RecentMoves:
    observed_at: datetime
    moves_units: dict[str, int | None]
    """YES midpoint change over each horizon, in 1e-4 USD; None when either end is unknown."""

    def blocking_horizon(
        self,
        *,
        side: OutcomeSide,
        forecast_at: datetime,
        threshold_units: int,
    ) -> str | None:
        """The first horizon whose move this buy fades and that began after the forecast."""
        for label, span in MOVE_HORIZONS:
            move = self.moves_units.get(label)
            if move is None or abs(move) < threshold_units:
                continue
            against = move < 0 if side is OutcomeSide.YES else move > 0
            # A forecast made inside the window saw at least part of the move.
            if against and forecast_at <= self.observed_at - span:
                return label
        return None


def measure_recent_moves(candles: tuple[Candle, ...], *, now: datetime) -> RecentMoves:
    current = mid_at(candles, now).units
    moves: dict[str, int | None] = {}
    for label, span in MOVE_HORIZONS:
        past = mid_at(candles, now - span).units
        moves[label] = None if current is None or past is None else current - past
    return RecentMoves(observed_at=now, moves_units=moves)
