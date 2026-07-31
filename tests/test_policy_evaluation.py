from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from oracle.core.types import RecommendationAction
from oracle.evaluation.policy import (
    PolicyDecision,
    PolicyDecisionSource,
    evaluate_policy_decision,
    max_drawdown,
    policy_realized_return,
    summarize_policy_performance,
)
from oracle.recommendation.schemas import EdgeAuditRejectionReason, RecommendationSide


def test_policy_realized_return_scores_buy_yes_and_buy_no() -> None:
    buy_yes = _decision(
        action=RecommendationAction.BUY_YES,
        side=RecommendationSide.YES,
        executable_price=0.35,
        fee_per_contract=0.01,
    )
    buy_no = _decision(
        action=RecommendationAction.BUY_NO,
        side=RecommendationSide.NO,
        executable_price=0.4,
    )
    no_edge = _decision(action=RecommendationAction.NO_EDGE)

    assert policy_realized_return(buy_yes, outcome=True) == pytest.approx(0.64)
    assert policy_realized_return(buy_yes, outcome=False) == pytest.approx(-0.36)
    assert policy_realized_return(buy_no, outcome=False) == pytest.approx(0.6)
    assert policy_realized_return(buy_no, outcome=True) == pytest.approx(-0.4)
    assert policy_realized_return(no_edge, outcome=True) is None


def test_policy_evaluation_rejects_decisions_at_or_after_resolution() -> None:
    decision = _decision(
        action=RecommendationAction.NO_EDGE,
        decided_at=_time(10),
    )

    with pytest.raises(ValueError, match="at or after resolution"):
        evaluate_policy_decision(decision, outcome=True, resolved_at=_time(10))
    with pytest.raises(ValueError, match="at or after resolution"):
        evaluate_policy_decision(decision, outcome=True, resolved_at=_time(9))


def test_policy_summary_excludes_unresolved_decisions_from_realized_metrics() -> None:
    resolved_trade = _decision(
        decision_id="d1",
        action=RecommendationAction.BUY_NO,
        side=RecommendationSide.NO,
        executable_price=0.3,
        point_edge=0.06,
    )
    resolved_no_edge = _decision(
        decision_id="d2",
        action=RecommendationAction.NO_EDGE,
        primary_rejection_reason=EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED,
    )
    unresolved_trade = _decision(
        decision_id="d3",
        action=RecommendationAction.BUY_YES,
        side=RecommendationSide.YES,
        executable_price=0.2,
        point_edge=0.04,
    )
    evaluations = (
        evaluate_policy_decision(
            resolved_trade,
            outcome=False,
            resolved_at=_time(10),
        ),
        evaluate_policy_decision(
            resolved_no_edge,
            outcome=True,
            resolved_at=_time(10),
        ),
    )

    summary = summarize_policy_performance(
        (resolved_trade, resolved_no_edge, unresolved_trade),
        evaluations,
        policy_id="point_edge_only",
    )

    assert summary.decision_count == 3
    assert summary.resolved_count == 2
    assert summary.action_count == 1
    assert summary.no_edge_count == 1
    assert summary.action_rate == pytest.approx(0.5)
    assert summary.hit_rate == pytest.approx(1.0)
    assert summary.return_on_cost == pytest.approx(0.7 / 0.3)
    assert summary.average_expected_edge == pytest.approx(0.06)
    assert summary.rejection_reason_counts == {"UNCERTAINTY_BLOCKED": 1}


def test_max_drawdown_uses_resolved_action_returns_in_time_order() -> None:
    decisions = (
        _decision(
            decision_id="d1",
            action=RecommendationAction.BUY_YES,
            side=RecommendationSide.YES,
            executable_price=0.4,
            decided_at=_time(1),
        ),
        _decision(
            decision_id="d2",
            action=RecommendationAction.BUY_YES,
            side=RecommendationSide.YES,
            executable_price=0.6,
            decided_at=_time(2),
        ),
        _decision(
            decision_id="d3",
            action=RecommendationAction.BUY_NO,
            side=RecommendationSide.NO,
            executable_price=0.3,
            decided_at=_time(3),
        ),
    )
    evaluations = (
        evaluate_policy_decision(decisions[0], outcome=True, resolved_at=_time(10)),
        evaluate_policy_decision(decisions[1], outcome=False, resolved_at=_time(11)),
        evaluate_policy_decision(decisions[2], outcome=True, resolved_at=_time(12)),
    )

    assert max_drawdown(evaluations) == pytest.approx(0.9)


def _decision(
    *,
    decision_id: str = "decision",
    action: RecommendationAction,
    side: RecommendationSide | None = None,
    executable_price: float | None = None,
    fee_per_contract: float = 0.0,
    point_edge: float | None = None,
    primary_rejection_reason: EdgeAuditRejectionReason | None = None,
    decided_at: datetime | None = None,
) -> PolicyDecision:
    return PolicyDecision(
        decision_id=decision_id,
        run_id="run_1",
        market_ticker="KXABC-26DEC31-T1",
        policy_id="point_edge_only",
        source=PolicyDecisionSource.SHADOW,
        action=action,
        side=side,
        executable_price=executable_price,
        fee_per_contract=fee_per_contract,
        point_edge=point_edge,
        primary_rejection_reason=primary_rejection_reason,
        decided_at=decided_at or _time(1),
    )


def _time(offset_seconds: int) -> datetime:
    return datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=offset_seconds)
