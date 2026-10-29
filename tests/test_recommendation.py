from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from oracle.aggregation.schemas import AggregationResult
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, RecommendationAction
from oracle.recommendation.engine import recommend
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    MarketReveal,
    Recommendation,
    RecommendationConfig,
    ShadowPolicyId,
)
from oracle.venue.kalshi.schemas import MarketStatus


def aggregation(probability: float, lower: float, upper: float) -> AggregationResult:
    return AggregationResult(
        method="test",
        phase=ForecastPhase.MARKET_AWARE,
        probability=probability,
        interval_lower=lower,
        interval_upper=upper,
        weights={"a": 1.0},
        disagreement=0.1,
        consensus_level=0.9,
        diagnostics={},
    )


def test_recommend_buy_yes_when_conservative_edge_clears_threshold() -> None:
    result = recommend(
        aggregation(0.7, 0.65, 0.75),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_ask=0.55,
            no_ask=0.45,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.01),
    )

    assert result.action is RecommendationAction.BUY_YES
    assert result.executable_price == 0.55
    audit = cast(dict[str, object], result.diagnostics["edge_audit"])
    assert audit["primary_rejection_reason"] is None
    assert result.diagnostics["trade_candidate"] is None


def test_recommend_no_edge_when_uncertainty_blocks_trade() -> None:
    result = recommend(
        aggregation(0.60, 0.55, 0.64),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_ask=0.54,
            no_ask=0.46,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.02),
    )

    assert result.action is RecommendationAction.NO_EDGE
    assert result.executable_price is None
    audit = cast(dict[str, object], result.diagnostics["edge_audit"])
    assert audit["primary_rejection_reason"] == EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED
    assert audit["primary_blocked_side"] == "YES"
    candidate = cast(dict[str, object], result.diagnostics["trade_candidate"])
    assert candidate["action"] == "BUY YES"
    assert candidate["uncertainty_rejected_counterfactual"] is True
    assert candidate["point_edge"] == pytest.approx(0.04)
    assert candidate["conservative_shortfall"] == pytest.approx(0.05)


def test_recommend_records_edge_audit_formulas() -> None:
    result = recommend(
        aggregation(0.58, 0.53, 0.63),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.5,
            yes_ask=0.54,
            no_bid=0.44,
            no_ask=0.48,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
            fee_per_contract=0.01,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.03),
    )

    audit = cast(dict[str, object], result.diagnostics["edge_audit"])
    yes = cast(dict[str, object], audit["yes"])
    assert yes["fee_per_contract"] == 0.02
    assert yes["expected_edge"] == pytest.approx(0.58 - 0.54 - 0.02)
    assert yes["conservative_edge"] == pytest.approx(0.53 - 0.54 - 0.02 - 0.03)
    assert yes["break_even_probability"] == pytest.approx(0.56)
    assert yes["actionable_probability"] == pytest.approx(0.61)


def test_recommendation_fee_uses_configured_order_quantity() -> None:
    result = recommend(
        aggregation(0.7, 0.65, 0.75),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_ask=0.5,
            no_ask=0.5,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        ),
        RecommendationConfig(order_quantity=100.0),
    )

    audit = cast(dict[str, object], result.diagnostics["edge_audit"])
    yes = cast(dict[str, object], audit["yes"])
    assert result.diagnostics["yes_order_fee"] == 1.75
    assert yes["fee_per_contract"] == 0.0175


def test_shadow_policies_do_not_change_production_action() -> None:
    result = recommend(
        aggregation(0.61, 0.5, 0.66),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.5,
            yes_ask=0.55,
            no_bid=0.43,
            no_ask=0.48,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.02),
    )

    shadows = _shadow_policies_by_id(result)
    assert result.action is RecommendationAction.NO_EDGE
    assert shadows[ShadowPolicyId.CURRENT_CONSERVATIVE]["action"] == "NO EDGE"
    assert shadows[ShadowPolicyId.POINT_EDGE_ONLY]["action"] == "BUY YES"
    assert "no_depth_allowed" not in {policy.value for policy in shadows}
    assert result.executable_price is None
    candidate = cast(dict[str, object], result.diagnostics["trade_candidate"])
    assert candidate["action"] == "BUY YES"


def test_raw_blind_shadow_policy_uses_raw_aggregation() -> None:
    result = recommend(
        aggregation(0.51, 0.47, 0.55),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now(),
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.43,
            yes_ask=0.45,
            no_bid=0.53,
            no_ask=0.56,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.01),
        raw_aggregation=aggregation(0.62, 0.58, 0.66),
    )

    shadows = _shadow_policies_by_id(result)
    assert result.action is RecommendationAction.NO_EDGE
    assert shadows[ShadowPolicyId.RAW_BLIND_ONLY]["action"] == "BUY YES"


@pytest.mark.parametrize(
    ("status", "quoted_at_offset", "quantity", "reason"),
    [
        (MarketStatus.CLOSED, 0, 10.0, EdgeAuditRejectionReason.MARKET_NOT_ACTIVE),
        (MarketStatus.ACTIVE, -61, 10.0, EdgeAuditRejectionReason.STALE_QUOTE),
        (MarketStatus.ACTIVE, 0, 0.5, EdgeAuditRejectionReason.INSUFFICIENT_QUANTITY),
    ],
)
def test_recommendation_requires_active_fresh_executable_quantity(
    status: MarketStatus,
    quoted_at_offset: int,
    quantity: float,
    reason: EdgeAuditRejectionReason,
) -> None:
    result = recommend(
        aggregation(0.8, 0.75, 0.85),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            quoted_at=utc_now() + timedelta(seconds=quoted_at_offset),
            market_status=status,
            yes_ask=0.4,
            no_ask=0.6,
            yes_ask_quantity=quantity,
            no_ask_quantity=quantity,
        ),
        RecommendationConfig(order_quantity=1.0, max_quote_age_seconds=60.0),
    )

    audit = cast(dict[str, object], result.diagnostics["edge_audit"])
    assert result.action is RecommendationAction.NO_EDGE
    assert audit["primary_rejection_reason"] == reason


def _shadow_policies_by_id(result: Recommendation) -> dict[ShadowPolicyId, dict[str, object]]:
    policies = cast(list[dict[str, object]], result.diagnostics["shadow_policies"])
    return {ShadowPolicyId(cast(str, item["policy_id"])): item for item in policies}


def test_market_reveal_does_not_claim_a_zero_fee_by_default() -> None:
    reveal = MarketReveal(market_ticker="KXFEE", revealed_at=datetime(2026, 7, 31, tzinfo=UTC))

    assert reveal.fee_per_contract is None
    assert '"fee_per_contract":null' in reveal.model_dump_json()
