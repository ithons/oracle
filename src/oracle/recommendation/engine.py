from __future__ import annotations

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import JsonValue, RecommendationAction
from oracle.recommendation.schemas import MarketReveal, Recommendation, RecommendationConfig


def recommend(
    aggregation: AggregationResult,
    reveal: MarketReveal,
    config: RecommendationConfig | None = None,
) -> Recommendation:
    config = config or RecommendationConfig()
    yes = _side_edge(
        probability=aggregation.probability,
        conservative_probability=aggregation.interval_lower,
        executable_price=reveal.yes_ask,
        fee=reveal.fee_per_contract,
        buffer=config.uncertainty_buffer,
    )
    no = _side_edge(
        probability=1.0 - aggregation.probability,
        conservative_probability=1.0 - aggregation.interval_upper,
        executable_price=reveal.no_ask,
        fee=reveal.fee_per_contract,
        buffer=config.uncertainty_buffer,
    )
    diagnostics: dict[str, JsonValue] = {
        "yes_expected_edge": yes.expected,
        "yes_conservative_edge": yes.conservative,
        "no_expected_edge": no.expected,
        "no_conservative_edge": no.conservative,
        "min_edge": config.min_edge,
    }
    if yes.is_actionable(config.min_edge) and yes.expected >= no.expected:
        return Recommendation(
            action=RecommendationAction.BUY_YES,
            executable_price=reveal.yes_ask,
            expected_edge=yes.expected,
            conservative_edge=yes.conservative,
            confidence=aggregation.consensus_level,
            liquidity_note=_liquidity_note(reveal),
            diagnostics=diagnostics,
        )
    if no.is_actionable(config.min_edge):
        return Recommendation(
            action=RecommendationAction.BUY_NO,
            executable_price=reveal.no_ask,
            expected_edge=no.expected,
            conservative_edge=no.conservative,
            confidence=aggregation.consensus_level,
            liquidity_note=_liquidity_note(reveal),
            diagnostics=diagnostics,
        )
    best_expected = max(yes.expected, no.expected)
    best_conservative = max(yes.conservative, no.conservative)
    return Recommendation(
        action=RecommendationAction.NO_EDGE,
        executable_price=None,
        expected_edge=best_expected,
        conservative_edge=best_conservative,
        confidence=aggregation.consensus_level,
        liquidity_note=_liquidity_note(reveal),
        diagnostics=diagnostics,
    )


class _Edge:
    def __init__(self, expected: float, conservative: float) -> None:
        self.expected = expected
        self.conservative = conservative

    def is_actionable(self, min_edge: float) -> bool:
        return self.expected >= min_edge and self.conservative >= min_edge


def _side_edge(
    probability: float,
    conservative_probability: float,
    executable_price: float | None,
    fee: float,
    buffer: float,
) -> _Edge:
    if executable_price is None:
        return _Edge(expected=float("-inf"), conservative=float("-inf"))
    return _Edge(
        expected=probability - executable_price - fee,
        conservative=conservative_probability - executable_price - fee - buffer,
    )


def _liquidity_note(reveal: MarketReveal) -> str | None:
    if reveal.depth is None:
        return "Orderbook depth was unavailable."
    if reveal.depth <= 0:
        return "No displayed depth at the executable price."
    return None
