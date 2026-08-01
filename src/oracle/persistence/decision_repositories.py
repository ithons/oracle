from __future__ import annotations

from sqlalchemy.orm import Session

from oracle.persistence.models import (
    AllocationPlanRow,
    AlphaSignalRow,
    RiskDecisionRow,
)
from oracle.trading.schemas import AllocationPlan, AlphaSignal, RiskDecision


class TradingDecisionRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save_signal(self, signal: AlphaSignal) -> None:
        existing = self._session.get(AlphaSignalRow, signal.id)
        if existing is not None:
            if existing.signal_hash == signal.signal_hash:
                return
            raise ValueError(f"alpha signal {signal.id!r} already has different contents")
        self._session.add(
            AlphaSignalRow(
                id=signal.id,
                mandate_id=signal.mandate_id,
                run_id=signal.run_id,
                strategy=signal.strategy.value,
                contract_version_id=signal.contract_version_id,
                probability_bps=signal.probability_bps,
                interval_lower_bps=signal.interval_lower_bps,
                interval_upper_bps=signal.interval_upper_bps,
                side=signal.side.value,
                limit_price_units=signal.limit_price_units,
                fee_microdollars=signal.fee_microdollars,
                point_edge_bps=signal.point_edge_bps,
                conservative_edge_bps=signal.conservative_edge_bps,
                created_at=signal.created_at,
                signal_hash=signal.signal_hash,
                payload=signal.model_dump(mode="json"),
            )
        )

    def save_allocation(self, plan: AllocationPlan) -> None:
        existing = self._session.get(AllocationPlanRow, plan.id)
        if existing is not None:
            if existing.plan_hash == plan.plan_hash:
                return
            raise ValueError(f"allocation plan {plan.id!r} already has different contents")
        self._session.add(
            AllocationPlanRow(
                id=plan.id,
                mandate_id=plan.mandate_id,
                strategy=plan.strategy.value,
                created_at=plan.created_at,
                expected_profit_microdollars=plan.expected_profit_microdollars,
                conservative_profit_microdollars=plan.conservative_profit_microdollars,
                reserved_microdollars=plan.reserved_microdollars,
                plan_hash=plan.plan_hash,
                payload=plan.model_dump(mode="json"),
            )
        )

    def save_risk_decision(self, decision: RiskDecision) -> None:
        existing = self._session.get(RiskDecisionRow, decision.id)
        if existing is not None:
            if existing.decision_hash == decision.decision_hash:
                return
            raise ValueError(f"risk decision {decision.id!r} already has different contents")
        self._session.add(
            RiskDecisionRow(
                id=decision.id,
                allocation_plan_id=decision.allocation_plan_id,
                disposition=decision.disposition.value,
                approved_quantity_units=decision.approved_quantity_units,
                approved_reservation_microdollars=decision.approved_reservation_microdollars,
                risk_state_version=decision.risk_state_version,
                decided_at=decision.decided_at,
                decision_hash=decision.decision_hash,
                payload=decision.model_dump(mode="json"),
            )
        )
