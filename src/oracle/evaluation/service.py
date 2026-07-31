from __future__ import annotations

import math
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from typing import cast

from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, JsonValue
from oracle.evaluation.metrics import brier_score, calibration_bucket, log_loss
from oracle.evaluation.schemas import (
    ActualModelIdentity,
    AgentForecastEvaluation,
    CalibrationBinSummary,
    CalibrationWeightAdvice,
    EvaluationCohortIdentity,
    EvaluationCohortSummary,
    EvaluationExclusionCount,
    EvaluationExclusionReason,
    EvaluationExclusionV2,
    EvaluationRecordV2,
    EvaluationTargetKind,
    ForecastEvaluation,
    ForecastEvaluationV2,
    MarketOutcome,
    evaluation_record_id,
    evaluation_target_id,
)
from oracle.forecasting.schemas import ForecastEstimate

MAX_CALIBRATION_BUCKETS = 100


def evaluate_probability(
    *,
    run_id: str,
    market_ticker: str,
    phase: str,
    probability: float,
    outcome: MarketOutcome,
) -> ForecastEvaluation:
    if outcome.market_ticker != market_ticker:
        raise ValueError(
            f"outcome market {outcome.market_ticker} does not match forecast market {market_ticker}"
        )
    return ForecastEvaluation(
        run_id=run_id,
        market_ticker=market_ticker,
        phase=phase,
        probability=probability,
        outcome=outcome.outcome,
        brier_score=brier_score(probability, outcome.outcome),
        log_loss=log_loss(probability, outcome.outcome),
        calibration_bucket=calibration_bucket(probability),
    )


def evaluate_agent_forecast(
    *,
    run_id: str,
    market_ticker: str,
    forecast: ForecastEstimate,
    outcome: MarketOutcome,
) -> AgentForecastEvaluation:
    evaluation = evaluate_probability(
        run_id=run_id,
        market_ticker=market_ticker,
        phase=forecast.phase.value,
        probability=forecast.probability,
        outcome=outcome,
    )
    return AgentForecastEvaluation(
        **evaluation.model_dump(mode="python"),
        agent_id=forecast.agent_id,
    )


def actual_model_fingerprint(models: Iterable[ActualModelIdentity]) -> str:
    unique_models = sorted(
        {
            (model.provider, model.model, model.thinking_level)
            for model in models
        },
        key=lambda value: (value[0], value[1], value[2] or ""),
    )
    if not unique_models:
        raise ValueError("actual model fingerprint requires at least one model identity")
    model_payloads: list[JsonValue] = [
        {
            "provider": provider,
            "model": model,
            "thinking_level": thinking_level,
        }
        for provider, model, thinking_level in unique_models
    ]
    return sha256_json({"actual_models": model_payloads})


def evaluation_cohort_id(cohort: EvaluationCohortIdentity) -> str:
    return sha256_json(cast(JsonValue, cohort.model_dump(mode="json")))


def evaluate_target_v2(
    *,
    run_id: str,
    market_ticker: str,
    target_kind: EvaluationTargetKind,
    probability: float | None,
    target_timestamp: datetime | None,
    outcome: MarketOutcome | None,
    outcome_observation_id: str | None,
    evaluated_at: datetime,
    cohort: EvaluationCohortIdentity,
    agent_id: str | None = None,
    phase: ForecastPhase | None = None,
    explicit_exclusion: EvaluationExclusionReason | None = None,
    exclusion_detail: str | None = None,
) -> EvaluationRecordV2:
    if not _is_aware(evaluated_at):
        raise ValueError("evaluated_at must include a UTC offset")
    normalized_observation_id = (
        outcome_observation_id.strip() if outcome_observation_id is not None else None
    )
    if not normalized_observation_id:
        normalized_observation_id = None
    target_id = evaluation_target_id(target_kind, agent_id=agent_id, phase=phase)

    def exclude(
        reason: EvaluationExclusionReason,
        detail: str,
        *,
        recorded_probability: float | None = probability,
        include_outcome: bool = True,
    ) -> EvaluationExclusionV2:
        recorded_outcome = outcome if include_outcome else None
        recorded_observation_id = (
            normalized_observation_id if recorded_outcome is not None else None
        )
        safe_recorded_probability = (
            recorded_probability
            if recorded_probability is not None and math.isfinite(recorded_probability)
            else None
        )
        return EvaluationExclusionV2(
            evaluation_id=evaluation_record_id(
                run_id=run_id,
                target_id=target_id,
                outcome_observation_id=recorded_observation_id,
            ),
            run_id=run_id,
            market_ticker=market_ticker,
            target_kind=target_kind,
            target_id=target_id,
            agent_id=agent_id,
            phase=phase,
            outcome_observation_id=recorded_observation_id,
            evaluated_at=evaluated_at,
            cohort=cohort,
            probability=safe_recorded_probability,
            outcome=recorded_outcome.outcome if recorded_outcome is not None else None,
            target_timestamp=target_timestamp,
            resolved_at=recorded_outcome.resolved_at if recorded_outcome is not None else None,
            reason=reason,
            detail=detail,
        )

    if outcome is not None and normalized_observation_id is None:
        return exclude(
            EvaluationExclusionReason.MISSING_OUTCOME_OBSERVATION_ID,
            "The supplied outcome has no immutable observation identity.",
            include_outcome=False,
        )
    if outcome is None and normalized_observation_id is not None:
        return exclude(
            EvaluationExclusionReason.MISSING_OUTCOME,
            "An outcome observation identity was supplied without an outcome.",
            include_outcome=False,
        )
    if outcome is not None and not _is_aware(outcome.resolved_at):
        return exclude(
            EvaluationExclusionReason.INVALID_OUTCOME_TIMESTAMP,
            "The accepted outcome timestamp must include a UTC offset.",
            include_outcome=False,
        )
    if explicit_exclusion is not None:
        return exclude(
            explicit_exclusion,
            exclusion_detail or "Excluded by upstream evaluation policy.",
        )
    if probability is None:
        return exclude(
            EvaluationExclusionReason.MISSING_PROBABILITY,
            "The target has no probability to score.",
        )
    if not math.isfinite(probability) or not 0.0 <= probability <= 1.0:
        return exclude(
            EvaluationExclusionReason.INVALID_PROBABILITY,
            "The target probability must be finite and between zero and one.",
            recorded_probability=probability if math.isfinite(probability) else None,
        )
    if target_timestamp is None:
        return exclude(
            EvaluationExclusionReason.MISSING_TARGET_TIMESTAMP,
            "The target has no timestamp for temporal comparison.",
        )
    if not _is_aware(target_timestamp):
        return exclude(
            EvaluationExclusionReason.INVALID_TARGET_TIMESTAMP,
            "The target timestamp must include a UTC offset.",
        )
    if outcome is None:
        return exclude(
            EvaluationExclusionReason.MISSING_OUTCOME,
            "The market has no accepted outcome.",
        )
    if outcome.market_ticker != market_ticker:
        return exclude(
            EvaluationExclusionReason.OUTCOME_MARKET_MISMATCH,
            f"Outcome market {outcome.market_ticker!r} does not match {market_ticker!r}.",
        )
    if target_timestamp >= outcome.resolved_at:
        return exclude(
            EvaluationExclusionReason.TARGET_NOT_BEFORE_RESOLUTION,
            "The target was recorded at or after resolution and cannot be scored honestly.",
        )
    return ForecastEvaluationV2(
        evaluation_id=evaluation_record_id(
            run_id=run_id,
            target_id=target_id,
            outcome_observation_id=normalized_observation_id,
        ),
        run_id=run_id,
        market_ticker=market_ticker,
        target_kind=target_kind,
        target_id=target_id,
        agent_id=agent_id,
        phase=phase,
        outcome_observation_id=normalized_observation_id,
        evaluated_at=evaluated_at,
        cohort=cohort,
        probability=probability,
        outcome=outcome.outcome,
        target_timestamp=target_timestamp,
        resolved_at=outcome.resolved_at,
        brier_score=brier_score(probability, outcome.outcome),
        log_loss=log_loss(probability, outcome.outcome),
        calibration_bucket=calibration_bucket(probability),
    )


def summarize_evaluation_cohorts(
    records: Iterable[EvaluationRecordV2],
    *,
    bucket_count: int = 10,
) -> tuple[EvaluationCohortSummary, ...]:
    if not 1 <= bucket_count <= MAX_CALIBRATION_BUCKETS:
        raise ValueError(
            f"bucket_count must be between 1 and {MAX_CALIBRATION_BUCKETS}"
        )
    materialized = tuple(records)
    grouped: dict[tuple[str, str], list[EvaluationRecordV2]] = {}
    for record in materialized:
        cohort_id = evaluation_cohort_id(record.cohort)
        key = (cohort_id, record.target_id)
        group = grouped.setdefault(key, [])
        if group and group[0].cohort != record.cohort:
            raise ValueError("evaluation cohort hash collision")
        group.append(record)

    baseline_by_target = _market_baselines(materialized)
    summaries: list[EvaluationCohortSummary] = []
    for (cohort_id, _target_id), group in sorted(grouped.items()):
        first = group[0]
        scores = tuple(record for record in group if isinstance(record, ForecastEvaluationV2))
        exclusions = tuple(
            record for record in group if isinstance(record, EvaluationExclusionV2)
        )
        _assert_unique_scores(scores)
        paired_deltas, paired_markets = _paired_brier_deltas(
            scores,
            baseline_by_target=baseline_by_target,
            cohort_id=cohort_id,
            target_kind=first.target_kind,
        )
        exclusion_counts = Counter(exclusion.reason for exclusion in exclusions)
        summaries.append(
            EvaluationCohortSummary(
                cohort_id=cohort_id,
                cohort=first.cohort,
                target_kind=first.target_kind,
                target_id=first.target_id,
                agent_id=first.agent_id,
                phase=first.phase,
                forecast_count=len(scores),
                unique_market_count=len({score.market_ticker for score in scores}),
                excluded_count=len(exclusions),
                exclusion_counts=tuple(
                    EvaluationExclusionCount(reason=reason, count=count)
                    for reason, count in sorted(
                        exclusion_counts.items(),
                        key=lambda item: item[0].value,
                    )
                ),
                mean_brier_score=_mean(tuple(score.brier_score for score in scores)),
                mean_log_loss=_mean(tuple(score.log_loss for score in scores)),
                calibration_bins=_calibration_bins(scores, bucket_count=bucket_count),
                paired_market_baseline_count=len(paired_deltas),
                paired_market_baseline_unique_market_count=len(paired_markets),
                mean_paired_brier_delta_vs_market=_mean(tuple(paired_deltas)),
            )
        )
    return tuple(summaries)


def build_calibration_weight_advice(
    weights: Mapping[str, float],
    *,
    supporting_forecast_count: int,
    supporting_unique_market_count: int,
) -> CalibrationWeightAdvice:
    return CalibrationWeightAdvice(
        weights=dict(weights),
        supporting_forecast_count=supporting_forecast_count,
        supporting_unique_market_count=supporting_unique_market_count,
    )


def _is_aware(value: datetime) -> bool:
    return value.tzinfo is not None and value.utcoffset() is not None


def _market_baselines(
    records: Sequence[EvaluationRecordV2],
) -> dict[tuple[str, str, str], ForecastEvaluationV2]:
    baselines: dict[tuple[str, str, str], ForecastEvaluationV2] = {}
    for record in records:
        if (
            not isinstance(record, ForecastEvaluationV2)
            or record.target_kind is not EvaluationTargetKind.MARKET_BASELINE
        ):
            continue
        key = (
            evaluation_cohort_id(record.cohort),
            record.run_id,
            record.market_ticker,
        )
        if key in baselines:
            raise ValueError("duplicate market baseline for a cohort run and market")
        baselines[key] = record
    return baselines


def _assert_unique_scores(scores: Sequence[ForecastEvaluationV2]) -> None:
    seen: set[tuple[str, str]] = set()
    for score in scores:
        key = (score.run_id, score.market_ticker)
        if key in seen:
            raise ValueError(f"duplicate scored evaluation target {score.target_id!r}")
        seen.add(key)


def _paired_brier_deltas(
    scores: Sequence[ForecastEvaluationV2],
    *,
    baseline_by_target: Mapping[tuple[str, str, str], ForecastEvaluationV2],
    cohort_id: str,
    target_kind: EvaluationTargetKind,
) -> tuple[list[float], set[str]]:
    if target_kind is EvaluationTargetKind.MARKET_BASELINE:
        return [], set()
    deltas: list[float] = []
    markets: set[str] = set()
    for score in scores:
        baseline = baseline_by_target.get(
            (cohort_id, score.run_id, score.market_ticker)
        )
        if baseline is None:
            continue
        if (
            baseline.outcome is not score.outcome
            or baseline.resolved_at != score.resolved_at
            or baseline.outcome_observation_id != score.outcome_observation_id
        ):
            raise ValueError("paired evaluations disagree about the accepted market outcome")
        _validate_price_seal_order(score, baseline)
        deltas.append(score.brier_score - baseline.brier_score)
        markets.add(score.market_ticker)
    return deltas, markets


def _validate_price_seal_order(
    score: ForecastEvaluationV2,
    baseline: ForecastEvaluationV2,
) -> None:
    is_blind = score.target_kind is EvaluationTargetKind.BLIND_AGGREGATE or (
        score.target_kind is EvaluationTargetKind.AGENT
        and score.phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}
    )
    is_price_exposed = (
        score.target_kind is EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE
        or (
            score.target_kind is EvaluationTargetKind.AGENT
            and score.phase is ForecastPhase.MARKET_AWARE
        )
    )
    if is_blind and score.target_timestamp > baseline.target_timestamp:
        raise ValueError("blind evaluation target cannot follow the sealed market baseline")
    if is_price_exposed and score.target_timestamp < baseline.target_timestamp:
        raise ValueError("price-exposed evaluation target cannot precede the market baseline")


def _calibration_bins(
    scores: Sequence[ForecastEvaluationV2],
    *,
    bucket_count: int,
) -> tuple[CalibrationBinSummary, ...]:
    grouped: list[list[ForecastEvaluationV2]] = [[] for _ in range(bucket_count)]
    for score in scores:
        grouped[calibration_bucket(score.probability, bucket_count)].append(score)
    return tuple(
        CalibrationBinSummary(
            bin_index=index,
            lower_bound=index / bucket_count,
            upper_bound=(index + 1) / bucket_count,
            includes_upper_bound=index == bucket_count - 1,
            forecast_count=len(rows),
            unique_market_count=len({row.market_ticker for row in rows}),
            mean_probability=_mean(tuple(row.probability for row in rows)),
            empirical_outcome_rate=_mean(
                tuple(1.0 if row.outcome else 0.0 for row in rows)
            ),
            mean_brier_score=_mean(tuple(row.brier_score for row in rows)),
        )
        for index, rows in enumerate(grouped)
    )


def _mean(values: Sequence[float]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)
