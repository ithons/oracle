"""Markouts: the market midpoint at fixed horizons around every completed campaign forecast.

Whether the market moves toward the blind forecast after the reveal is a far less noisy
edge signal than settled PnL, so it decides go or kill within weeks. Every completed run
gets the mid 7 days and 24 hours before its reveal and 1, 6 and 24 hours after it and at
its trade cutoff, traded or not. Each observation comes from public candlesticks, so a
supervisor that slept past a horizon still records it afterwards. Rows are append-only.

Each target is fetched on its own: a failure is recorded as an attempt with an alert and the
poll moves on, so one bad ticker cannot stall every horizon queued behind it. After
``max_attempts`` failures a horizon is abandoned with a critical alert and is never due again.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Protocol

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import campaign_job_idempotency_key
from oracle.persistence.models import (
    ContractVersionRow,
    ForecastJobRow,
    ForecastMarkoutAttemptRow,
    ForecastMarkoutRow,
    ForecastRunRow,
    MarketRevealRow,
)
from oracle.persistence.repositories import OperationRepository
from oracle.persistence.trading_repositories import record_trading_alert
from oracle.trading.schemas import AlertSeverity
from oracle.venue.kalshi.candles import Mid, mid_at, parse_candles

logger = logging.getLogger(__name__)

MARKOUT_CANDLE_MINUTES = 1
# The batch endpoint also returns the candle in force at the window start.
MARKOUT_WINDOW = timedelta(hours=1)
MAX_MARKOUTS_PER_TICK = 60
MAX_MARKOUT_ATTEMPTS = 5
# A gap between candle requests so a backlog after a long sleep never bursts the public API.
MARKOUT_REQUEST_INTERVAL_SECONDS = 0.5
_ERROR_DETAIL_LIMIT = 500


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
        max_attempts: int = MAX_MARKOUT_ATTEMPTS,
        request_interval_seconds: float = MARKOUT_REQUEST_INTERVAL_SECONDS,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("markout attempts must be positive")
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock
        self._max_per_tick = max_per_tick
        self._max_attempts = max_attempts
        self._request_interval = request_interval_seconds
        self._sleep = sleep

    async def poll(self) -> int:
        """Record every markout now due, oldest first; returns how many were written."""
        now = self._clock()
        with self._session_factory() as session:
            due = due_markouts(session, now=now, max_attempts=self._max_attempts)
        written = 0
        for index, target in enumerate(due[: self._max_per_tick]):
            if index:
                await self._sleep(self._request_interval)
            try:
                mid = await self._observe(target)
            except Exception as exc:
                logger.exception("markout %s of run %s failed", target.horizon.value, target.run_id)
                self._record_failure(target, exc, now=now)
                continue
            if self._record(target, mid, now=now):
                written += 1
        return written

    async def _observe(self, target: MarkoutTarget) -> Mid:
        payload = await self._market_client.get_candlesticks_payload(
            target.ticker,
            start=target.target_at - MARKOUT_WINDOW,
            end=target.target_at,
            period_minutes=MARKOUT_CANDLE_MINUTES,
        )
        return mid_at(parse_candles(payload, target.ticker), target.target_at)

    def _record(self, target: MarkoutTarget, mid: Mid, *, now: datetime) -> bool:
        with self._session_factory.begin() as session:
            if _recorded(session, target.run_id, target.horizon):
                return False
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
        return True

    def _record_failure(self, target: MarkoutTarget, error: Exception, *, now: datetime) -> None:
        with self._session_factory.begin() as session:
            attempt = _failed_attempts(session, target.run_id, target.horizon) + 1
            detail = f"{type(error).__name__}: {error}"[:_ERROR_DETAIL_LIMIT]
            session.add(
                ForecastMarkoutAttemptRow(
                    id=_attempt_id(target.run_id, target.horizon, attempt),
                    run_id=target.run_id,
                    horizon=target.horizon.value,
                    attempt=attempt,
                    attempted_at=now,
                    error_type=type(error).__name__[:128],
                    error_detail=detail,
                )
            )
            abandoned = attempt >= self._max_attempts
            record_trading_alert(
                session,
                code="markout_abandoned" if abandoned else "markout_fetch_failed",
                severity=AlertSeverity.CRITICAL if abandoned else AlertSeverity.WARNING,
                detail=(
                    f"markout {target.horizon.value} of {target.ticker} "
                    + (f"abandoned after {attempt} failed attempts" if abandoned else "failed")
                    + f": {detail}"
                ),
                related_type="forecast_run",
                related_id=target.run_id,
                dedupe_key=target.horizon.value,
                now=now,
            )


def due_markouts(
    session: Session, *, now: datetime, max_attempts: int = MAX_MARKOUT_ATTEMPTS
) -> tuple[MarkoutTarget, ...]:
    """Unrecorded horizons that have passed, minus those abandoned after ``max_attempts``."""
    recorded = {
        (run_id, horizon)
        for run_id, horizon in session.execute(
            select(ForecastMarkoutRow.run_id, ForecastMarkoutRow.horizon)
        ).all()
    }
    recorded |= {
        (run_id, horizon)
        for run_id, horizon in session.execute(
            select(ForecastMarkoutAttemptRow.run_id, ForecastMarkoutAttemptRow.horizon)
            .group_by(ForecastMarkoutAttemptRow.run_id, ForecastMarkoutAttemptRow.horizon)
            .having(func.count() >= max_attempts)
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


def _failed_attempts(session: Session, run_id: str, horizon: MarkoutHorizon) -> int:
    count = session.scalar(
        select(func.count())
        .select_from(ForecastMarkoutAttemptRow)
        .where(
            ForecastMarkoutAttemptRow.run_id == run_id,
            ForecastMarkoutAttemptRow.horizon == horizon.value,
        )
    )
    return int(count or 0)


def _attempt_id(run_id: str, horizon: MarkoutHorizon, attempt: int) -> str:
    digest = sha256_json({"run": run_id, "horizon": horizon.value, "attempt": attempt})
    return f"markout_attempt_{digest[:32]}"
