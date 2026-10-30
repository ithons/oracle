"""Markouts: the market midpoint at fixed horizons around every completed campaign forecast.

Whether the market moves toward the blind forecast after the reveal is a far less noisy
edge signal than settled PnL, so it decides go or kill within weeks. Every completed run
gets the mid 7 days and 24 hours before its reveal and 1, 6 and 24 hours after it and at
its trade cutoff, traded or not. Each observation comes from public candlesticks, so a
supervisor that slept past a horizon still records it afterwards. Rows are append-only.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import campaign_job_idempotency_key
from oracle.persistence.models import (
    ContractVersionRow,
    ForecastJobRow,
    ForecastMarkoutRow,
    ForecastRunRow,
    MarketRevealRow,
)
from oracle.persistence.repositories import OperationRepository
from oracle.venue.kalshi.candles import mid_at, parse_candles

MARKOUT_CANDLE_MINUTES = 1
# The batch endpoint also returns the candle in force at the window start.
MARKOUT_WINDOW = timedelta(hours=1)
MAX_MARKOUTS_PER_TICK = 60


class MarkoutHorizon(StrEnum):
    PRE_7D = "pre_7d"
    PRE_24H = "pre_24h"
    POST_1H = "post_1h"
    POST_6H = "post_6h"
    POST_24H = "post_24h"
    CUTOFF = "cutoff"


FIXED_OFFSETS: dict[MarkoutHorizon, timedelta] = {
    MarkoutHorizon.PRE_7D: -timedelta(days=7),
    MarkoutHorizon.PRE_24H: -timedelta(hours=24),
    MarkoutHorizon.POST_1H: timedelta(hours=1),
    MarkoutHorizon.POST_6H: timedelta(hours=6),
    MarkoutHorizon.POST_24H: timedelta(hours=24),
}
POST_REVEAL_HORIZONS = (
    MarkoutHorizon.POST_1H,
    MarkoutHorizon.POST_6H,
    MarkoutHorizon.POST_24H,
    MarkoutHorizon.CUTOFF,
)


class CandleClient(Protocol):
    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]: ...


@dataclass(frozen=True, slots=True)
class MarkoutTarget:
    run_id: str
    ticker: str
    horizon: MarkoutHorizon
    target_at: datetime


def markout_targets(
    *, revealed_at: datetime, cutoff_at: datetime | None
) -> dict[MarkoutHorizon, datetime]:
    """When each horizon is observed; the cutoff counts only when it follows the reveal."""
    targets = {horizon: revealed_at + offset for horizon, offset in FIXED_OFFSETS.items()}
    if cutoff_at is not None and cutoff_at > revealed_at:
        targets[MarkoutHorizon.CUTOFF] = cutoff_at
    return targets


class CampaignMarkoutService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: CandleClient,
        clock: Callable[[], datetime] = utc_now,
        max_per_tick: int = MAX_MARKOUTS_PER_TICK,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock
        self._max_per_tick = max_per_tick

    async def poll(self) -> int:
        """Record every markout now due, oldest first; returns how many were written."""
        now = self._clock()
        with self._session_factory() as session:
            due = due_markouts(session, now=now)[: self._max_per_tick]
        written = 0
        for target in due:
            payload = await self._market_client.get_candlesticks_payload(
                target.ticker,
                start=target.target_at - MARKOUT_WINDOW,
                end=target.target_at,
                period_minutes=MARKOUT_CANDLE_MINUTES,
            )
            mid = mid_at(parse_candles(payload, target.ticker), target.target_at)
            with self._session_factory.begin() as session:
                if _recorded(session, target.run_id, target.horizon):
                    continue
                session.add(
                    ForecastMarkoutRow(
                        id=_markout_id(target.run_id, target.horizon),
                        run_id=target.run_id,
                        horizon=target.horizon.value,
                        target_at=target.target_at,
                        observed_at=now,
                        mid_units=mid.units,
                        source=mid.source.value,
                    )
                )
            written += 1
        return written


def due_markouts(session: Session, *, now: datetime) -> tuple[MarkoutTarget, ...]:
    recorded = {
        (run_id, horizon)
        for run_id, horizon in session.execute(
            select(ForecastMarkoutRow.run_id, ForecastMarkoutRow.horizon)
        ).all()
    }
    operations = OperationRepository(session)
    targets: list[MarkoutTarget] = []
    for job, ticker, close_time in session.execute(
        select(ForecastJobRow, ContractVersionRow.ticker, ContractVersionRow.close_time).join(
            ContractVersionRow, ContractVersionRow.id == ForecastJobRow.contract_version_id
        )
    ).all():
        operation = operations.get_by_idempotency_key(
            campaign_job_idempotency_key(job.id, job.dispatch_generation)
        )
        if operation is None or operation.run_id is None:
            continue
        revealed_at = _completed_reveal(session, operation.run_id)
        if revealed_at is None:
            continue
        cutoff = job.trade_cutoff_at or close_time
        for horizon, target_at in markout_targets(
            revealed_at=revealed_at, cutoff_at=cutoff
        ).items():
            if target_at <= now and (operation.run_id, horizon.value) not in recorded:
                targets.append(MarkoutTarget(operation.run_id, str(ticker), horizon, target_at))
    return tuple(sorted(targets, key=lambda target: (target.target_at, target.run_id)))


def _completed_reveal(session: Session, run_id: str) -> datetime | None:
    run = session.get(ForecastRunRow, run_id)
    if run is None or run.status != "completed":
        return None
    return session.scalar(
        select(MarketRevealRow.revealed_at)
        .where(MarketRevealRow.run_id == run_id, MarketRevealRow.purpose == "forecast")
        .order_by(MarketRevealRow.revealed_at)
        .limit(1)
    )


def _recorded(session: Session, run_id: str, horizon: MarkoutHorizon) -> bool:
    return session.get(ForecastMarkoutRow, _markout_id(run_id, horizon)) is not None


def _markout_id(run_id: str, horizon: MarkoutHorizon) -> str:
    return f"markout_{sha256_json({'run': run_id, 'horizon': horizon.value})[:32]}"
