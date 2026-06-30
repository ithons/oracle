from __future__ import annotations

from oracle.aggregation.schemas import AggregationResult
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, RecommendationAction
from oracle.recommendation.engine import recommend
from oracle.recommendation.schemas import MarketReveal, RecommendationConfig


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
            yes_ask=0.55,
            no_ask=0.45,
            depth=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.01),
    )

    assert result.action is RecommendationAction.BUY_YES
    assert result.executable_price == 0.55


def test_recommend_no_edge_when_uncertainty_blocks_trade() -> None:
    result = recommend(
        aggregation(0.56, 0.5, 0.62),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            yes_ask=0.54,
            no_ask=0.46,
            depth=100.0,
        ),
        RecommendationConfig(min_edge=0.02, uncertainty_buffer=0.02),
    )

    assert result.action is RecommendationAction.NO_EDGE
    assert result.executable_price is None
