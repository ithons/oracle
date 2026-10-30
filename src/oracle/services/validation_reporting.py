"""Fast validation signals for a mandate: markout drift and the recent-move guard.

Drift at a horizon is ``sign(q_blind - p_reveal) * (mid_horizon - p_reveal)`` in 1e-4 USD: how
far the market moved toward the blind forecast, signed by the forecast's disagreement with
the reveal midpoint. A mean drift whose interval stays above zero is the go signal; one at or
below zero after a few hundred runs is the kill signal.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.orm import Session

from oracle.core.types import ForecastPhase
from oracle.persistence.campaign_repositories import campaign_job_idempotency_key
from oracle.persistence.models import (
    AggregationRow,
    AllocationPlanRow,
    DecisionRecentMoveRow,
    ForecastJobRow,
    ForecastJobSelectionRow,
    ForecastMarkoutRow,
    MarketRevealRow,
    RiskDecisionRow,
)
from oracle.persistence.repositories import OperationRepository
from oracle.reporting.stats import MeanInterval, mean_interval
from oracle.services.campaign_markouts import POST_REVEAL_HORIZONS, MarkoutHorizon

ALL_SELECTIONS = "all"


@dataclass(frozen=True, slots=True)
class MarkoutDrift:
    horizon: MarkoutHorizon
    selection: str
    interval: MeanInterval | None


@dataclass(frozen=True, slots=True)
class _RunMarkouts:
    selection: str
    disagreement_sign: int
    reveal_mid_units: float
    mids: dict[str, int]


def markout_drift(session: Session, mandate_id: str) -> tuple[MarkoutDrift, ...]:
    runs = _run_markouts(session, mandate_id)
    selections = (ALL_SELECTIONS, *sorted({run.selection for run in runs}))
    rows: list[MarkoutDrift] = []
    for selection in selections:
        group = [run for run in runs if selection in {ALL_SELECTIONS, run.selection}]
        for horizon in POST_REVEAL_HORIZONS:
            drifts = [
                run.disagreement_sign * (run.mids[horizon.value] - run.reveal_mid_units)
                for run in group
                if horizon.value in run.mids
            ]
            rows.append(MarkoutDrift(horizon, selection, mean_interval(drifts)))
    return tuple(rows)


@dataclass(frozen=True, slots=True)
class RecentMoveSummary:
    checked: int
    blocked: int
    blocked_by_horizon: tuple[tuple[str, int], ...]


def recent_move_summary(session: Session, mandate_id: str) -> RecentMoveSummary:
    rows = session.execute(
        select(DecisionRecentMoveRow.blocked, DecisionRecentMoveRow.blocking_horizon)
        .join(RiskDecisionRow, RiskDecisionRow.id == DecisionRecentMoveRow.risk_decision_id)
        .join(AllocationPlanRow, AllocationPlanRow.id == RiskDecisionRow.allocation_plan_id)
        .where(AllocationPlanRow.mandate_id == mandate_id)
    ).all()
    by_horizon: dict[str, int] = {}
    for blocked, horizon in rows:
        if blocked and horizon is not None:
            by_horizon[horizon] = by_horizon.get(horizon, 0) + 1
    return RecentMoveSummary(
        checked=len(rows),
        blocked=sum(1 for blocked, _ in rows if blocked),
        blocked_by_horizon=tuple(sorted(by_horizon.items())),
    )


def _run_markouts(session: Session, mandate_id: str) -> list[_RunMarkouts]:
    operations = OperationRepository(session)
    runs: list[_RunMarkouts] = []
    for job in session.scalars(
        select(ForecastJobRow).where(ForecastJobRow.mandate_id == mandate_id)
    ):
        operation = operations.get_by_idempotency_key(
            campaign_job_idempotency_key(job.id, job.dispatch_generation)
        )
        if operation is None or operation.run_id is None:
            continue
        run = _run_markout(session, operation.run_id, _selection_mode(session, job.id))
        if run is not None:
            runs.append(run)
    return runs


def _run_markout(session: Session, run_id: str, selection: str) -> _RunMarkouts | None:
    mids = {
        horizon: mid
        for horizon, mid in session.execute(
            select(ForecastMarkoutRow.horizon, ForecastMarkoutRow.mid_units).where(
                ForecastMarkoutRow.run_id == run_id, ForecastMarkoutRow.mid_units.is_not(None)
            )
        ).all()
        if mid is not None
    }
    if not mids:
        return None
    reveal = session.execute(
        select(MarketRevealRow.yes_bid, MarketRevealRow.yes_ask)
        .where(MarketRevealRow.run_id == run_id, MarketRevealRow.purpose == "forecast")
        .order_by(MarketRevealRow.revealed_at)
        .limit(1)
    ).first()
    blind = session.scalar(
        select(AggregationRow.probability)
        .where(
            AggregationRow.run_id == run_id,
            AggregationRow.phase == ForecastPhase.BLIND_REVISION.value,
        )
        .order_by(AggregationRow.id.desc())
        .limit(1)
    )
    if reveal is None or reveal[0] is None or reveal[1] is None or blind is None:
        return None
    reveal_mid = (reveal[0] + reveal[1]) / 2 * 10_000
    disagreement = blind * 10_000 - reveal_mid
    if disagreement == 0:
        return None
    return _RunMarkouts(
        selection=selection,
        disagreement_sign=1 if disagreement > 0 else -1,
        reveal_mid_units=reveal_mid,
        mids={str(horizon): int(mid) for horizon, mid in mids.items()},
    )


def _selection_mode(session: Session, job_id: str) -> str:
    row = session.get(ForecastJobSelectionRow, job_id)
    return "unrecorded" if row is None else row.selection_mode
