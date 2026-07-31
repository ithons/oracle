from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Sequence
from datetime import datetime
from enum import StrEnum
from typing import Self

from pydantic import Field, model_validator

from oracle.core.types import (
    JsonValue,
    NonNegativeFloat,
    OracleModel,
    Probability,
    RecommendationAction,
)
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    RecommendationSide,
)


class PolicyDecisionSource(StrEnum):
    PRODUCTION = "production"
    SHADOW = "shadow"
    TRADE_CANDIDATE = "trade_candidate"


PRODUCTION_POLICY_ID = "production_conservative"
TRADE_CANDIDATE_POLICY_ID = "paper_candidate"


class PolicyDecision(OracleModel):
    decision_id: str
    run_id: str
    market_ticker: str
    policy_id: str
    source: PolicyDecisionSource
    action: RecommendationAction
    side: RecommendationSide | None = None
    executable_price: Probability | None = None
    fee_per_contract: NonNegativeFloat = 0.0
    point_edge: float | None = None
    conservative_edge: float | None = None
    primary_rejection_reason: EdgeAuditRejectionReason | None = None
    domain: str | None = None
    decided_at: datetime
    diagnostics: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def actionable_decisions_need_trade_fields(self) -> Self:
        if self.action is RecommendationAction.NO_EDGE:
            return self
        if self.side is None:
            raise ValueError("actionable policy decisions need a side")
        if self.executable_price is None:
            raise ValueError("actionable policy decisions need an executable price")
        return self


class PolicyDecisionEvaluation(OracleModel):
    decision_id: str
    run_id: str
    market_ticker: str
    policy_id: str
    source: PolicyDecisionSource
    action: RecommendationAction
    side: RecommendationSide | None = None
    outcome: bool
    resolved_at: datetime
    decided_at: datetime
    executable_price: Probability | None = None
    fee_per_contract: NonNegativeFloat = 0.0
    point_edge: float | None = None
    conservative_edge: float | None = None
    primary_rejection_reason: EdgeAuditRejectionReason | None = None
    realized_return: float | None = None
    hit: bool | None = None


class PolicyPerformanceSummary(OracleModel):
    policy_id: str
    source: PolicyDecisionSource | None = None
    decision_count: int
    resolved_count: int
    action_count: int
    no_edge_count: int
    action_rate: float | None
    hit_count: int
    hit_rate: float | None
    total_quote_cost: float
    total_return: float
    return_on_cost: float | None
    average_expected_edge: float | None
    average_realized_edge: float | None
    max_drawdown: float
    rejection_reason_counts: dict[str, int] = Field(default_factory=dict)


def evaluate_policy_decision(
    decision: PolicyDecision,
    *,
    outcome: bool,
    resolved_at: datetime,
) -> PolicyDecisionEvaluation:
    if decision.decided_at.tzinfo is None or decision.decided_at.utcoffset() is None:
        raise ValueError("policy decision timestamp must include a UTC offset")
    if resolved_at.tzinfo is None or resolved_at.utcoffset() is None:
        raise ValueError("policy resolution timestamp must include a UTC offset")
    if decision.decided_at >= resolved_at:
        raise ValueError("policy decisions at or after resolution cannot be evaluated")
    realized_return = policy_realized_return(decision, outcome=outcome)
    return PolicyDecisionEvaluation(
        decision_id=decision.decision_id,
        run_id=decision.run_id,
        market_ticker=decision.market_ticker,
        policy_id=decision.policy_id,
        source=decision.source,
        action=decision.action,
        side=decision.side,
        outcome=outcome,
        resolved_at=resolved_at,
        decided_at=decision.decided_at,
        executable_price=decision.executable_price,
        fee_per_contract=decision.fee_per_contract,
        point_edge=decision.point_edge,
        conservative_edge=decision.conservative_edge,
        primary_rejection_reason=decision.primary_rejection_reason,
        realized_return=realized_return,
        hit=_policy_hit(decision, outcome=outcome),
    )


def policy_realized_return(decision: PolicyDecision, *, outcome: bool) -> float | None:
    if decision.action is RecommendationAction.NO_EDGE:
        return None
    if decision.executable_price is None:
        return None
    cost = decision.executable_price + decision.fee_per_contract
    if decision.action is RecommendationAction.BUY_YES:
        return 1.0 - cost if outcome else -cost
    return 1.0 - cost if not outcome else -cost


def summarize_policy_performance(
    decisions: Sequence[PolicyDecision],
    evaluations: Sequence[PolicyDecisionEvaluation],
    *,
    policy_id: str,
    source: PolicyDecisionSource | None = None,
) -> PolicyPerformanceSummary:
    selected_decisions = [
        decision
        for decision in decisions
        if decision.policy_id == policy_id and (source is None or decision.source is source)
    ]
    selected_evaluations = [
        evaluation
        for evaluation in evaluations
        if evaluation.policy_id == policy_id and (source is None or evaluation.source is source)
    ]
    resolved_count = len(selected_evaluations)
    action_evaluations = [
        evaluation for evaluation in selected_evaluations if evaluation.realized_return is not None
    ]
    returns = [
        evaluation.realized_return
        for evaluation in action_evaluations
        if evaluation.realized_return is not None
    ]
    total_quote_cost = sum(
        (evaluation.executable_price or 0.0) + evaluation.fee_per_contract
        for evaluation in action_evaluations
    )
    hit_count = sum(1 for evaluation in action_evaluations if evaluation.hit is True)
    point_edges = [
        evaluation.point_edge
        for evaluation in action_evaluations
        if evaluation.point_edge is not None
    ]
    return PolicyPerformanceSummary(
        policy_id=policy_id,
        source=source,
        decision_count=len(selected_decisions),
        resolved_count=resolved_count,
        action_count=len(action_evaluations),
        no_edge_count=sum(
            1
            for evaluation in selected_evaluations
            if evaluation.action is RecommendationAction.NO_EDGE
        ),
        action_rate=_ratio(len(action_evaluations), resolved_count),
        hit_count=hit_count,
        hit_rate=_ratio(hit_count, len(action_evaluations)),
        total_quote_cost=total_quote_cost,
        total_return=sum(returns),
        return_on_cost=_ratio(sum(returns), total_quote_cost),
        average_expected_edge=_mean(point_edges),
        average_realized_edge=_mean(returns),
        max_drawdown=max_drawdown(action_evaluations),
        rejection_reason_counts=_rejection_counts(selected_decisions),
    )


def summarize_all_policies(
    decisions: Sequence[PolicyDecision],
    evaluations: Sequence[PolicyDecisionEvaluation],
) -> tuple[PolicyPerformanceSummary, ...]:
    policy_ids = sorted({decision.policy_id for decision in decisions})
    return tuple(
        summarize_policy_performance(
            decisions,
            evaluations,
            policy_id=policy_id,
        )
        for policy_id in policy_ids
    )


def max_drawdown(evaluations: Iterable[PolicyDecisionEvaluation]) -> float:
    cumulative = 0.0
    peak = 0.0
    worst = 0.0
    for evaluation in sorted(evaluations, key=lambda item: item.decided_at):
        if evaluation.realized_return is None:
            continue
        cumulative += evaluation.realized_return
        peak = max(peak, cumulative)
        worst = max(worst, peak - cumulative)
    return worst


def _policy_hit(decision: PolicyDecision, *, outcome: bool) -> bool | None:
    if decision.action is RecommendationAction.NO_EDGE:
        return None
    if decision.action is RecommendationAction.BUY_YES:
        return outcome
    return not outcome


def _ratio(numerator: float, denominator: float) -> float | None:
    if denominator == 0:
        return None
    return numerator / denominator


def _mean(values: Sequence[float]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)


def _rejection_counts(decisions: Sequence[PolicyDecision]) -> dict[str, int]:
    counts: Counter[str] = Counter()
    for decision in decisions:
        if decision.primary_rejection_reason is not None:
            counts[decision.primary_rejection_reason.value] += 1
    return dict(sorted(counts.items()))
