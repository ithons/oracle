from __future__ import annotations

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from oracle.core.types import ForecastPhase
from oracle.evaluation.schemas import (
    ActualModelIdentity,
    CalibrationWeightAdvice,
    EvaluationCohortIdentity,
    EvaluationExclusionReason,
    EvaluationExclusionV2,
    EvaluationTargetKind,
    ForecastEvaluationV2,
    MarketOutcome,
    evaluation_record_id,
    evaluation_target_id,
)
from oracle.evaluation.service import (
    actual_model_fingerprint,
    build_calibration_weight_advice,
    evaluate_target_v2,
    summarize_evaluation_cohorts,
)
from oracle.orchestration.workflow import RunExecutionMode
from oracle.research.quality import ResearchQualityStatus


def _time(hour: int = 12, minute: int = 0) -> datetime:
    return datetime(2026, 7, 1, hour, minute, tzinfo=UTC)


def _cohort() -> EvaluationCohortIdentity:
    fingerprint = actual_model_fingerprint(
        (
            ActualModelIdentity(
                provider="google-vertex",
                model="gemini-3.6-flash",
                thinking_level="high",
            ),
        )
    )
    return EvaluationCohortIdentity(
        manifest_hash="a" * 64,
        config_hash="b" * 64,
        actual_model_fingerprint=fingerprint,
        research_quality_status=ResearchQualityStatus.PASS,
        research_quality_version=1,
        execution_mode=RunExecutionMode.LIVE,
        domain="Economics",
    )


def _outcome() -> MarketOutcome:
    return MarketOutcome(
        market_ticker="KXTEST-26JUL01",
        resolved_at=_time(18),
        outcome=True,
    )


@pytest.mark.parametrize(
    ("target_kind", "agent_id", "phase", "expected"),
    (
        (
            EvaluationTargetKind.AGENT,
            "base_rate",
            ForecastPhase.BLIND,
            "agent:base_rate:blind",
        ),
        (
            EvaluationTargetKind.AGENT,
            "base_rate",
            ForecastPhase.BLIND_REVISION,
            "agent:base_rate:blind_revision",
        ),
        (
            EvaluationTargetKind.AGENT,
            "base_rate",
            ForecastPhase.MARKET_AWARE,
            "agent:base_rate:market_aware",
        ),
        (EvaluationTargetKind.BLIND_AGGREGATE, None, None, "aggregate:blind"),
        (
            EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE,
            None,
            None,
            "aggregate:final_price_exposed",
        ),
        (EvaluationTargetKind.MARKET_BASELINE, None, None, "baseline:market"),
    ),
)
def test_evaluation_target_ids_are_stable(
    target_kind: EvaluationTargetKind,
    agent_id: str | None,
    phase: ForecastPhase | None,
    expected: str,
) -> None:
    assert evaluation_target_id(target_kind, agent_id=agent_id, phase=phase) == expected


def test_agent_phase_is_required_and_forbidden_for_other_targets() -> None:
    with pytest.raises(ValueError, match="require a blind"):
        evaluation_target_id(EvaluationTargetKind.AGENT, agent_id="base_rate")
    with pytest.raises(ValueError, match="only agent"):
        evaluation_target_id(
            EvaluationTargetKind.BLIND_AGGREGATE,
            phase=ForecastPhase.BLIND,
        )


def test_actual_model_fingerprint_is_order_and_duplicate_independent() -> None:
    gemini = ActualModelIdentity(
        provider="google-vertex",
        model="gemini-3.6-flash",
        thinking_level="high",
    )
    deterministic = ActualModelIdentity(
        provider="oracle",
        model="deterministic-smoke",
    )

    first = actual_model_fingerprint((gemini, deterministic, gemini))
    second = actual_model_fingerprint((deterministic, gemini))

    assert first == second
    assert len(first) == 64
    assert _cohort().domain == "economics"


def test_evaluate_target_v2_scores_or_records_an_explicit_exclusion() -> None:
    scored = evaluate_target_v2(
        run_id="run-1",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.AGENT,
        agent_id="base_rate",
        phase=ForecastPhase.BLIND,
        probability=0.8,
        target_timestamp=_time(),
        outcome=_outcome(),
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
    )
    excluded = evaluate_target_v2(
        run_id="run-2",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.AGENT,
        agent_id="base_rate",
        phase=ForecastPhase.BLIND_REVISION,
        probability=0.7,
        target_timestamp=_time(),
        outcome=_outcome(),
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
        explicit_exclusion=EvaluationExclusionReason.UPSTREAM_EXCLUDED,
        exclusion_detail="The run was invalidated before outcome acceptance.",
    )

    assert isinstance(scored, ForecastEvaluationV2)
    assert scored.target_id == "agent:base_rate:blind"
    assert scored.phase is ForecastPhase.BLIND
    assert scored.target_timestamp == _time()
    assert scored.evaluated_at == _time(19)
    assert scored.outcome_observation_id == "observation-1"
    assert scored.evaluation_id == evaluation_record_id(
        run_id="run-1",
        target_id="agent:base_rate:blind",
        outcome_observation_id="observation-1",
    )
    assert scored.brier_score == pytest.approx(0.04)
    assert isinstance(excluded, EvaluationExclusionV2)
    assert excluded.reason is EvaluationExclusionReason.UPSTREAM_EXCLUDED
    assert "invalidated" in excluded.detail


@pytest.mark.parametrize("probability", (float("nan"), float("inf"), float("-inf")))
def test_explicit_exclusion_sanitizes_nonfinite_probability(probability: float) -> None:
    record = evaluate_target_v2(
        run_id="run-excluded",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=probability,
        target_timestamp=_time(11),
        outcome=_outcome(),
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
        explicit_exclusion=EvaluationExclusionReason.UPSTREAM_EXCLUDED,
    )

    assert isinstance(record, EvaluationExclusionV2)
    assert record.probability is None


def test_outcome_resolution_cannot_follow_evaluation_time() -> None:
    def evaluate(
        exclusion: EvaluationExclusionReason | None = None,
    ) -> ForecastEvaluationV2 | EvaluationExclusionV2:
        return evaluate_target_v2(
            run_id="run-clock-skew",
            market_ticker="KXTEST-26JUL01",
            target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
            probability=0.7,
            target_timestamp=_time(11),
            outcome=_outcome(),
            outcome_observation_id="observation-1",
            evaluated_at=_time(17),
            cohort=_cohort(),
            explicit_exclusion=exclusion,
        )

    with pytest.raises(ValidationError, match="resolved_at cannot follow evaluated_at"):
        evaluate()
    with pytest.raises(ValidationError, match="resolved_at cannot follow evaluated_at"):
        evaluate(EvaluationExclusionReason.UPSTREAM_EXCLUDED)


def test_invalid_outcome_timestamp_is_recorded_without_invalid_provenance() -> None:
    record = evaluate_target_v2(
        run_id="run-invalid-outcome-time",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=0.7,
        target_timestamp=_time(11),
        outcome=MarketOutcome(
            market_ticker="KXTEST-26JUL01",
            resolved_at=datetime(2026, 7, 1, 18),
            outcome=True,
        ),
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
    )

    assert isinstance(record, EvaluationExclusionV2)
    assert record.reason is EvaluationExclusionReason.INVALID_OUTCOME_TIMESTAMP
    assert record.outcome_observation_id is None
    assert record.resolved_at is None


@pytest.mark.parametrize(
    ("probability", "target_timestamp", "outcome", "reason"),
    (
        (None, _time(), _outcome(), EvaluationExclusionReason.MISSING_PROBABILITY),
        (float("nan"), _time(), _outcome(), EvaluationExclusionReason.INVALID_PROBABILITY),
        (0.5, None, _outcome(), EvaluationExclusionReason.MISSING_TARGET_TIMESTAMP),
        (0.5, _time(), None, EvaluationExclusionReason.MISSING_OUTCOME),
        (
            0.5,
            _time(18),
            _outcome(),
            EvaluationExclusionReason.TARGET_NOT_BEFORE_RESOLUTION,
        ),
    ),
)
def test_evaluate_target_v2_never_silently_drops_unscoreable_targets(
    probability: float | None,
    target_timestamp: datetime | None,
    outcome: MarketOutcome | None,
    reason: EvaluationExclusionReason,
) -> None:
    record = evaluate_target_v2(
        run_id="run-excluded",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=probability,
        target_timestamp=target_timestamp,
        outcome=outcome,
        outcome_observation_id="observation-1" if outcome is not None else None,
        evaluated_at=_time(19),
        cohort=_cohort(),
    )

    assert isinstance(record, EvaluationExclusionV2)
    assert record.reason is reason
    if reason is EvaluationExclusionReason.INVALID_PROBABILITY:
        assert record.probability is None


def test_cohort_summary_reports_denominators_bins_exclusions_and_paired_delta() -> None:
    outcome = _outcome()
    cohort = _cohort()
    first_time = _time()
    second_time = _time(minute=5)
    records = (
        evaluate_target_v2(
            run_id="run-1",
            market_ticker=outcome.market_ticker,
            target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
            probability=0.8,
            target_timestamp=first_time,
            outcome=outcome,
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=cohort,
        ),
        evaluate_target_v2(
            run_id="run-1",
            market_ticker=outcome.market_ticker,
            target_kind=EvaluationTargetKind.MARKET_BASELINE,
            probability=0.6,
            target_timestamp=first_time,
            outcome=outcome,
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=cohort,
        ),
        evaluate_target_v2(
            run_id="run-2",
            market_ticker=outcome.market_ticker,
            target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
            probability=0.5,
            target_timestamp=second_time,
            outcome=outcome,
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=cohort,
        ),
        evaluate_target_v2(
            run_id="run-2",
            market_ticker=outcome.market_ticker,
            target_kind=EvaluationTargetKind.MARKET_BASELINE,
            probability=0.7,
            target_timestamp=second_time,
            outcome=outcome,
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=cohort,
        ),
        evaluate_target_v2(
            run_id="run-3",
            market_ticker=outcome.market_ticker,
            target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
            probability=None,
            target_timestamp=_time(minute=10),
            outcome=outcome,
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=cohort,
        ),
    )

    summaries = summarize_evaluation_cohorts(records)
    blind = next(
        summary
        for summary in summaries
        if summary.target_kind is EvaluationTargetKind.BLIND_AGGREGATE
    )

    assert blind.forecast_count == 2
    assert blind.unique_market_count == 1
    assert blind.excluded_count == 1
    assert blind.exclusion_counts[0].reason is EvaluationExclusionReason.MISSING_PROBABILITY
    assert sum(bin_.forecast_count for bin_ in blind.calibration_bins) == 2
    assert len(blind.calibration_bins) == 10
    assert blind.paired_market_baseline_count == 2
    assert blind.paired_market_baseline_unique_market_count == 1
    assert blind.mean_paired_brier_delta_vs_market == pytest.approx(0.02)
    assert blind.paired_brier_delta_definition == "target_minus_market_baseline"
    assert "calibration_curve" not in blind.model_dump(mode="json")


def test_agent_cohort_summaries_keep_forecast_phases_separate() -> None:
    records = tuple(
        evaluate_target_v2(
            run_id="run-1",
            market_ticker="KXTEST-26JUL01",
            target_kind=EvaluationTargetKind.AGENT,
            agent_id="base_rate",
            phase=phase,
            probability=0.7,
            target_timestamp=_time(11),
            outcome=_outcome(),
            outcome_observation_id="observation-1",
            evaluated_at=_time(19),
            cohort=_cohort(),
        )
        for phase in (
            ForecastPhase.BLIND,
            ForecastPhase.BLIND_REVISION,
            ForecastPhase.MARKET_AWARE,
        )
    )

    summaries = summarize_evaluation_cohorts(records)

    assert {
        (summary.phase, summary.target_id, summary.forecast_count)
        for summary in summaries
    } == {
        (ForecastPhase.BLIND, "agent:base_rate:blind", 1),
        (ForecastPhase.BLIND_REVISION, "agent:base_rate:blind_revision", 1),
        (ForecastPhase.MARKET_AWARE, "agent:base_rate:market_aware", 1),
    }


def test_blind_and_final_targets_pair_across_the_sealed_reveal_timestamp() -> None:
    outcome = _outcome()
    cohort = _cohort()
    blind = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=0.8,
        target_timestamp=_time(11),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )
    baseline = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.7,
        target_timestamp=_time(12),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )
    final = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE,
        probability=0.9,
        target_timestamp=_time(13),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )

    summaries = summarize_evaluation_cohorts((blind, baseline, final))
    blind_summary = next(
        item for item in summaries if item.target_kind is EvaluationTargetKind.BLIND_AGGREGATE
    )
    final_summary = next(
        item
        for item in summaries
        if item.target_kind is EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE
    )

    assert isinstance(blind, ForecastEvaluationV2)
    assert isinstance(baseline, ForecastEvaluationV2)
    assert isinstance(final, ForecastEvaluationV2)
    assert blind.target_timestamp < baseline.target_timestamp < final.target_timestamp
    assert blind_summary.paired_market_baseline_count == 1
    assert final_summary.paired_market_baseline_count == 1


@pytest.mark.parametrize(
    ("target_kind", "phase", "target_hour"),
    (
        (EvaluationTargetKind.BLIND_AGGREGATE, None, 13),
        (EvaluationTargetKind.AGENT, ForecastPhase.BLIND, 13),
        (EvaluationTargetKind.AGENT, ForecastPhase.BLIND_REVISION, 13),
        (EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE, None, 11),
        (EvaluationTargetKind.AGENT, ForecastPhase.MARKET_AWARE, 11),
    ),
)
def test_paired_comparisons_reject_reversed_price_seal_order(
    target_kind: EvaluationTargetKind,
    phase: ForecastPhase | None,
    target_hour: int,
) -> None:
    outcome = _outcome()
    candidate = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=target_kind,
        agent_id="base_rate" if target_kind is EvaluationTargetKind.AGENT else None,
        phase=phase,
        probability=0.8,
        target_timestamp=_time(target_hour),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
    )
    baseline = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.7,
        target_timestamp=_time(12),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=_cohort(),
    )

    with pytest.raises(ValueError, match="cannot"):
        summarize_evaluation_cohorts((candidate, baseline))


def test_market_baselines_never_pair_across_runs_or_cohorts() -> None:
    outcome = _outcome()
    cohort = _cohort()
    other_cohort = cohort.model_copy(update={"config_hash": "c" * 64})
    candidate = evaluate_target_v2(
        run_id="candidate-run",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=0.8,
        target_timestamp=_time(11),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )
    other_run_baseline = evaluate_target_v2(
        run_id="other-run",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.7,
        target_timestamp=_time(12),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )
    other_cohort_baseline = evaluate_target_v2(
        run_id="candidate-run",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.7,
        target_timestamp=_time(12),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=other_cohort,
    )

    summary = next(
        item
        for item in summarize_evaluation_cohorts(
            (candidate, other_run_baseline, other_cohort_baseline)
        )
        if item.target_kind is EvaluationTargetKind.BLIND_AGGREGATE
    )

    assert summary.paired_market_baseline_count == 0
    assert summary.mean_paired_brier_delta_vs_market is None


def test_duplicate_market_baselines_are_rejected_even_at_different_timestamps() -> None:
    outcome = _outcome()
    cohort = _cohort()
    first = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.6,
        target_timestamp=_time(12),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )
    second = evaluate_target_v2(
        run_id="run-1",
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=0.7,
        target_timestamp=_time(13),
        outcome=outcome,
        outcome_observation_id="observation-1",
        evaluated_at=_time(19),
        cohort=cohort,
    )

    with pytest.raises(ValueError, match="duplicate market baseline"):
        summarize_evaluation_cohorts((first, second))


def test_evaluation_ids_are_stable_across_recomputation() -> None:
    def evaluate(
        *,
        evaluated_at: datetime,
        phase: ForecastPhase = ForecastPhase.BLIND,
        observation_id: str = "observation-1",
    ) -> ForecastEvaluationV2 | EvaluationExclusionV2:
        return evaluate_target_v2(
            run_id="run-1",
            market_ticker="KXTEST-26JUL01",
            target_kind=EvaluationTargetKind.AGENT,
            agent_id="base_rate",
            phase=phase,
            probability=0.8,
            target_timestamp=_time(11),
            outcome=_outcome(),
            outcome_observation_id=observation_id,
            evaluated_at=evaluated_at,
            cohort=_cohort(),
        )

    first = evaluate(evaluated_at=_time(19))
    recomputed = evaluate(evaluated_at=_time(20))
    different_phase = evaluate(
        phase=ForecastPhase.BLIND_REVISION,
        evaluated_at=_time(20),
    )
    different_observation = evaluate(
        observation_id="observation-2",
        evaluated_at=_time(20),
    )

    assert first.evaluation_id == recomputed.evaluation_id
    assert first.evaluated_at != recomputed.evaluated_at
    assert first.evaluation_id != different_phase.evaluation_id
    assert first.evaluation_id != different_observation.evaluation_id


def test_outcome_without_an_observation_id_is_an_explicit_exclusion() -> None:
    record = evaluate_target_v2(
        run_id="run-1",
        market_ticker="KXTEST-26JUL01",
        target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
        probability=0.8,
        target_timestamp=_time(11),
        outcome=_outcome(),
        outcome_observation_id=None,
        evaluated_at=_time(19),
        cohort=_cohort(),
    )

    assert isinstance(record, EvaluationExclusionV2)
    assert record.reason is EvaluationExclusionReason.MISSING_OUTCOME_OBSERVATION_ID
    assert record.outcome_observation_id is None
    assert record.outcome is None


def test_calibration_weight_advice_cannot_be_marked_for_automatic_application() -> None:
    advice = build_calibration_weight_advice(
        {"base_rate": 1.1},
        supporting_forecast_count=50,
        supporting_unique_market_count=42,
    )

    assert advice.usage == "advisory_only"
    assert advice.auto_apply is False
    with pytest.raises(ValidationError):
        CalibrationWeightAdvice(
            weights={"base_rate": 1.1},
            supporting_forecast_count=50,
            supporting_unique_market_count=42,
            auto_apply=True,
        )


def test_calibration_bucket_count_is_bounded() -> None:
    with pytest.raises(ValueError, match="between 1 and 100"):
        summarize_evaluation_cohorts((), bucket_count=101)
