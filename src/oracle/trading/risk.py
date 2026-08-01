from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from oracle.core.hashing import sha256_json
from oracle.trading.schemas import (
    AllocationPlan,
    RiskCaps,
    RiskDecision,
    RiskDisposition,
    RiskViolation,
    hash_model,
)


@dataclass(frozen=True, slots=True)
class RiskLineContext:
    signal_id: str
    ticker: str
    event_id: str
    category: str
    active_order: bool = False


@dataclass(frozen=True, slots=True)
class PortfolioRiskState:
    version: int
    bankroll_microdollars: int
    available_cash_microdollars: int
    peak_equity_microdollars: int
    equity_microdollars: int
    total_open_exposure_microdollars: int
    market_exposure_microdollars: dict[str, int]
    event_exposure_microdollars: dict[str, int]
    category_exposure_microdollars: dict[str, int]
    risk_halted: bool = False
    emergency_stopped: bool = False

    @property
    def drawdown_bps(self) -> int:
        if self.peak_equity_microdollars <= 0:
            return 10_000
        loss = max(0, self.peak_equity_microdollars - self.equity_microdollars)
        return loss * 10_000 // self.peak_equity_microdollars


def evaluate_risk(
    plan: AllocationPlan,
    *,
    contexts: dict[str, RiskLineContext],
    state: PortfolioRiskState,
    caps: RiskCaps,
    decided_at: datetime,
) -> RiskDecision:
    violations: list[RiskViolation] = []
    if not plan.lines:
        violations.append(
            RiskViolation(code="empty_allocation", detail="allocation plan contains no capital")
        )
        return _decision(plan, state, decided_at, 0, 0, violations)
    hard_code = _hard_stop_code(state, caps)
    if hard_code is not None:
        violations.append(RiskViolation(code=hard_code, detail=_hard_stop_detail(hard_code)))
        return _decision(plan, state, decided_at, 0, 0, violations)
    for line in plan.lines:
        if line.signal_id not in contexts:
            violations.append(
                RiskViolation(
                    code="missing_risk_context",
                    detail=f"signal {line.signal_id} has no risk context",
                )
            )
        if line.worst_case_loss_microdollars % line.quantity_units:
            violations.append(
                RiskViolation(
                    code="indivisible_reservation",
                    detail=f"signal {line.signal_id} reservation is not quantity-exact",
                )
            )
    if violations:
        return _decision(plan, state, decided_at, 0, 0, violations)

    market_cap = _basis_point_amount(state.bankroll_microdollars, caps.max_market_exposure_bps)
    event_cap = _basis_point_amount(state.bankroll_microdollars, caps.max_event_exposure_bps)
    category_cap = _basis_point_amount(state.bankroll_microdollars, caps.max_category_exposure_bps)
    total_cap = _basis_point_amount(
        state.bankroll_microdollars, caps.max_total_open_exposure_bps
    )
    cash = state.available_cash_microdollars
    total_remaining = max(0, total_cap - state.total_open_exposure_microdollars)
    approved_quantity = 0
    approved_reservation = 0
    market_added: dict[str, int] = {}
    event_added: dict[str, int] = {}
    category_added: dict[str, int] = {}

    for line in plan.lines:
        context = contexts.get(line.signal_id)
        if context is None:
            raise RuntimeError("validated risk context disappeared")
        if context.active_order:
            violations.append(
                RiskViolation(
                    code="active_order_exists",
                    detail=f"ticker {context.ticker} already has an active order",
                )
            )
            continue
        unit_capital = line.worst_case_loss_microdollars // line.quantity_units
        market_remaining = max(
            0,
            market_cap
            - state.market_exposure_microdollars.get(context.ticker, 0)
            - market_added.get(context.ticker, 0),
        )
        event_remaining = max(
            0,
            event_cap
            - state.event_exposure_microdollars.get(context.event_id, 0)
            - event_added.get(context.event_id, 0),
        )
        category_remaining = max(
            0,
            category_cap
            - state.category_exposure_microdollars.get(context.category, 0)
            - category_added.get(context.category, 0),
        )
        quantity = min(
            line.quantity_units,
            cash // unit_capital,
            total_remaining // unit_capital,
            market_remaining // unit_capital,
            event_remaining // unit_capital,
            category_remaining // unit_capital,
        )
        capital = quantity * unit_capital
        approved_quantity += quantity
        approved_reservation += capital
        cash -= capital
        total_remaining -= capital
        market_added[context.ticker] = market_added.get(context.ticker, 0) + capital
        event_added[context.event_id] = event_added.get(context.event_id, 0) + capital
        category_added[context.category] = category_added.get(context.category, 0) + capital
        if quantity < line.quantity_units:
            violations.append(
                RiskViolation(
                    code="exposure_reduced",
                    limit_microdollars=min(
                        state.available_cash_microdollars,
                        market_cap,
                        event_cap,
                        category_cap,
                        total_cap,
                    ),
                    observed_microdollars=line.worst_case_loss_microdollars,
                    detail=f"signal {line.signal_id} was reduced to remain within risk caps",
                )
            )
    return _decision(
        plan,
        state,
        decided_at,
        approved_quantity,
        approved_reservation,
        violations,
    )


def _decision(
    plan: AllocationPlan,
    state: PortfolioRiskState,
    decided_at: datetime,
    quantity: int,
    reservation: int,
    violations: list[RiskViolation],
) -> RiskDecision:
    requested = sum(line.quantity_units for line in plan.lines)
    disposition = (
        RiskDisposition.REJECTED
        if quantity == 0
        else RiskDisposition.APPROVED
        if quantity == requested and not violations
        else RiskDisposition.REDUCED
    )
    digest = sha256_json(
        {"plan": plan.id, "risk_version": state.version, "decided_at": decided_at.isoformat()}
    )
    draft = RiskDecision.model_construct(
        id=f"risk_{digest[:32]}",
        allocation_plan_id=plan.id,
        disposition=disposition,
        approved_quantity_units=quantity,
        approved_reservation_microdollars=reservation,
        violations=tuple(violations),
        decided_at=decided_at,
        risk_state_version=state.version,
        decision_hash="0" * 64,
    )
    return RiskDecision.model_validate(
        {**draft.model_dump(), "decision_hash": hash_model(draft, "decision_hash")}
    )


def _hard_stop_code(state: PortfolioRiskState, caps: RiskCaps) -> str | None:
    if state.emergency_stopped:
        return "emergency_stop"
    if state.risk_halted:
        return "risk_halted"
    if state.drawdown_bps >= caps.max_drawdown_bps:
        return "drawdown_halt"
    if state.available_cash_microdollars < 0:
        return "negative_available_cash"
    return None


def _hard_stop_detail(code: str) -> str:
    return {
        "emergency_stop": "emergency stop rejects every new allocation",
        "risk_halted": "durable risk halt rejects every new allocation",
        "drawdown_halt": "portfolio drawdown reached its mandate cap",
        "negative_available_cash": "available cash cannot be negative",
    }[code]


def _basis_point_amount(value: int, basis_points: int) -> int:
    return value * basis_points // 10_000
