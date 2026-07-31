from __future__ import annotations

from oracle.aggregation.aggregator import AggregatorConfig, aggregate_forecasts
from oracle.core.types import ForecastPhase
from oracle.forecasting.schemas import AgentRole, ForecastEstimate


def estimate(
    agent_id: str,
    probability: float,
    confidence: float = 0.7,
    agent_weight: float = 1.0,
    effective_sample_size: float = 4.0,
    estimated_calibration: float = 0.5,
    evidence_ids: tuple[str, ...] | None = None,
    evidence_source_ids: tuple[str, ...] | None = None,
) -> ForecastEstimate:
    evidence = evidence_ids if evidence_ids is not None else (f"evidence-{agent_id}",)
    sources = (
        evidence_source_ids
        if evidence_source_ids is not None
        else (f"source-{agent_id}",)
        if evidence
        else ()
    )
    return ForecastEstimate(
        forecast_id=f"forecast-{agent_id}",
        agent_id=agent_id,
        role=AgentRole.BASE_RATE,
        phase=ForecastPhase.BLIND_REVISION,
        probability=probability,
        interval_lower=max(0.0, probability - 0.1),
        interval_upper=min(1.0, probability + 0.1),
        confidence=confidence,
        effective_sample_size=effective_sample_size,
        agent_weight=agent_weight,
        reasoning_summary="Test forecast.",
        estimated_calibration=estimated_calibration,
        evidence_ids=evidence,
        evidence_source_ids=sources,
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


def test_aggregation_ignores_uncalibrated_self_reported_weight() -> None:
    baseline = aggregate_forecasts(
        (
            estimate("grounded", 0.2),
            estimate("overstated", 0.8),
        ),
        ForecastPhase.BLIND_REVISION,
    )
    inflated = aggregate_forecasts(
        (
            estimate("grounded", 0.2, confidence=0.5, effective_sample_size=4.0),
            estimate(
                "overstated",
                0.8,
                confidence=1.0,
                effective_sample_size=1_000_000.0,
                estimated_calibration=1.0,
            ),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert inflated.weights == baseline.weights
    assert inflated.probability == baseline.probability
    assert "weight_caps" not in inflated.diagnostics


def test_aggregation_penalizes_consensus_when_forecasts_have_no_evidence() -> None:
    result = aggregate_forecasts(
        (
            estimate("a", 0.42, evidence_ids=()),
            estimate("b", 0.42, evidence_ids=()),
            estimate("c", 0.42, evidence_ids=()),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert result.consensus_level == 0.75
    assert result.diagnostics["forecasts_without_evidence"] == ["a", "b", "c"]
    assert result.diagnostics["forecasts_without_source_provenance"] == ["a", "b", "c"]
    assert result.diagnostics["evidence_gap_consensus_penalty"] == 0.25


def test_aggregation_penalizes_market_aware_shared_evidence_consensus() -> None:
    result = aggregate_forecasts(
        (
            estimate(
                "a",
                0.42,
                evidence_ids=("claim-a",),
                evidence_source_ids=("same-source",),
            ),
            estimate(
                "b",
                0.42,
                evidence_ids=("claim-b",),
                evidence_source_ids=("same-source",),
            ),
            estimate(
                "c",
                0.42,
                evidence_ids=("claim-c",),
                evidence_source_ids=("same-source",),
            ),
        ),
        ForecastPhase.MARKET_AWARE,
    )

    assert result.consensus_level == 0.75
    assert result.diagnostics["source_overlap_consensus_penalty"] == 0.15
    assert result.diagnostics["market_aware_consensus_penalty"] == 0.10


def test_aggregation_does_not_treat_shared_claim_labels_as_shared_sources() -> None:
    result = aggregate_forecasts(
        (
            estimate(
                "a",
                0.42,
                evidence_ids=("same-label",),
                evidence_source_ids=("source-a",),
            ),
            estimate(
                "b",
                0.42,
                evidence_ids=("same-label",),
                evidence_source_ids=("source-b",),
            ),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert result.diagnostics["source_overlap_consensus_penalty"] == 0.0


def test_aggregation_trims_one_outlier_from_six_member_roster() -> None:
    result = aggregate_forecasts(
        (
            estimate("a", 0.40),
            estimate("b", 0.42),
            estimate("c", 0.44),
            estimate("d", 0.46),
            estimate("e", 0.48),
            estimate("outlier", 0.95),
        ),
        ForecastPhase.BLIND_REVISION,
    )

    assert result.diagnostics["trimmed_agent_ids"] == ["outlier"]
    assert result.weights["outlier"] == 0.0
    kept_agent_ids = result.diagnostics["kept_agent_ids"]
    assert isinstance(kept_agent_ids, list)
    assert len(kept_agent_ids) == 5
    assert sum(result.weights.values()) == 1.0
