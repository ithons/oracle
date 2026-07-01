from __future__ import annotations

from oracle.aggregation.aggregator import AggregatorConfig, aggregate_forecasts
from oracle.core.types import ForecastPhase
from oracle.forecasting.schemas import AgentRole, ForecastEstimate


def estimate(
    agent_id: str,
    probability: float,
    confidence: float = 0.7,
    agent_weight: float = 1.0,
) -> ForecastEstimate:
    return ForecastEstimate(
        forecast_id=f"forecast-{agent_id}",
        agent_id=agent_id,
        role=AgentRole.BASE_RATE,
        phase=ForecastPhase.BLIND_REVISION,
        probability=probability,
        interval_lower=max(0.0, probability - 0.1),
        interval_upper=min(1.0, probability + 0.1),
        confidence=confidence,
        effective_sample_size=4.0,
        agent_weight=agent_weight,
        reasoning_summary="Test forecast.",
        evidence_ids=(f"evidence-{agent_id}",),
    )


def test_aggregation_stays_inside_forecast_range() -> None:
    result = aggregate_forecasts(
        (
            estimate("a", 0.35),
            estimate("b", 0.45),
            estimate("c", 0.55),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert 0.35 <= result.probability <= 0.55
    assert result.interval_lower <= result.probability <= result.interval_upper
    assert sum(result.weights.values()) == 1.0


def test_aggregation_rejects_unlocked_forecasts() -> None:
    unlocked = estimate("a", 0.4).model_copy(update={"locked": False})

    try:
        aggregate_forecasts((unlocked,), ForecastPhase.BLIND_REVISION)
    except ValueError as exc:
        assert "locked" in str(exc)
    else:
        raise AssertionError("expected unlocked forecast to be rejected")


def test_aggregation_uses_configured_agent_calibration_weights() -> None:
    unweighted = aggregate_forecasts(
        (
            estimate("low", 0.2),
            estimate("high", 0.8),
        ),
        ForecastPhase.BLIND_REVISION,
    )
    weighted = aggregate_forecasts(
        (
            estimate("low", 0.2),
            estimate("high", 0.8),
        ),
        ForecastPhase.BLIND_REVISION,
        AggregatorConfig(agent_calibration_weights={"high": 8.0}),
    )

    assert weighted.probability > unweighted.probability
    assert weighted.weights["high"] > unweighted.weights["high"]
    assert weighted.diagnostics["agent_calibration_weights"] == {"high": 8.0}


def test_aggregation_uses_agent_prior_weights() -> None:
    unweighted = aggregate_forecasts(
        (
            estimate("low", 0.2),
            estimate("high", 0.8),
        ),
        ForecastPhase.BLIND_REVISION,
    )
    weighted = aggregate_forecasts(
        (
            estimate("low", 0.2),
            estimate("high", 0.8, agent_weight=4.0),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert weighted.probability > unweighted.probability
    assert weighted.weights["high"] > unweighted.weights["high"]
    assert weighted.diagnostics["agent_prior_weights"] == {"low": 1.0, "high": 4.0}
