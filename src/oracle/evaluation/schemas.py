from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, field_validator, model_validator

from oracle.core.hashing import sha256_json
from oracle.core.types import (
    ForecastPhase,
    JsonValue,
    OracleModel,
    PositiveFloat,
    Probability,
)
from oracle.orchestration.workflow import RunExecutionMode
from oracle.research.quality import ResearchQualityStatus

EVALUATOR_VERSION: Literal[2] = 2
Sha256Digest = Annotated[
    str,
    Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$"),
]


class MarketOutcome(OracleModel):
    market_ticker: str
    resolved_at: datetime
    outcome: bool
    settlement_payload: dict[str, JsonValue] = Field(default_factory=dict)


class ForecastEvaluation(OracleModel):
    run_id: str
    market_ticker: str
    phase: str
    probability: Probability
    outcome: bool
    brier_score: float
    log_loss: float
    calibration_bucket: int


class AgentForecastEvaluation(ForecastEvaluation):
    agent_id: str


class EvaluationTargetKind(StrEnum):
    AGENT = "agent"
    BLIND_AGGREGATE = "blind_aggregate"
    FINAL_PRICE_EXPOSED_AGGREGATE = "final_price_exposed_aggregate"
    MARKET_BASELINE = "market_baseline"


class EvaluationExclusionReason(StrEnum):
    UPSTREAM_EXCLUDED = "upstream_excluded"
    MISSING_PROBABILITY = "missing_probability"
    INVALID_PROBABILITY = "invalid_probability"
    MISSING_TARGET_TIMESTAMP = "missing_target_timestamp"
    INVALID_TARGET_TIMESTAMP = "invalid_target_timestamp"
    MISSING_OUTCOME = "missing_outcome"
    MISSING_OUTCOME_OBSERVATION_ID = "missing_outcome_observation_id"
    OUTCOME_MARKET_MISMATCH = "outcome_market_mismatch"
    INVALID_OUTCOME_TIMESTAMP = "invalid_outcome_timestamp"
    TARGET_NOT_BEFORE_RESOLUTION = "target_not_before_resolution"


def evaluation_target_id(
    target_kind: EvaluationTargetKind,
    *,
    agent_id: str | None = None,
    phase: ForecastPhase | None = None,
) -> str:
    normalized_agent_id = agent_id.strip() if agent_id is not None else None
    if target_kind is EvaluationTargetKind.AGENT:
        if not normalized_agent_id:
            raise ValueError("agent evaluation targets require an agent_id")
        if phase not in {
            ForecastPhase.BLIND,
            ForecastPhase.BLIND_REVISION,
            ForecastPhase.MARKET_AWARE,
        }:
            raise ValueError(
                "agent evaluation targets require a blind, blind_revision, or market_aware phase"
            )
        return f"agent:{normalized_agent_id}:{phase.value}"
    if normalized_agent_id is not None:
        raise ValueError("only agent evaluation targets may include an agent_id")
    if phase is not None:
        raise ValueError("only agent evaluation targets may include a phase")
    target_ids = {
        EvaluationTargetKind.BLIND_AGGREGATE: "aggregate:blind",
        EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE: "aggregate:final_price_exposed",
        EvaluationTargetKind.MARKET_BASELINE: "baseline:market",
    }
    return target_ids[target_kind]


def evaluation_record_id(
    *,
    run_id: str,
    target_id: str,
    outcome_observation_id: str | None,
) -> str:
    payload: dict[str, JsonValue] = {
        "evaluator_version": EVALUATOR_VERSION,
        "run_id": run_id,
        "target_id": target_id,
        "outcome_observation_id": outcome_observation_id,
    }
    return sha256_json(payload)


class ActualModelIdentity(OracleModel):
    provider: str = Field(min_length=1, max_length=128)
    model: str = Field(min_length=1, max_length=256)
    thinking_level: str | None = Field(default=None, max_length=128)


class EvaluationCohortIdentity(OracleModel):
    manifest_hash: Sha256Digest
    config_hash: Sha256Digest
    actual_model_fingerprint: Sha256Digest
    research_quality_status: ResearchQualityStatus
    research_quality_version: int = Field(ge=1)
    execution_mode: RunExecutionMode
    domain: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("domain")
    @classmethod
    def normalize_domain(cls, value: str | None) -> str | None:
        return value.casefold() if value is not None else None


class EvaluationSubjectV2(OracleModel):
    evaluator_version: Literal[2] = EVALUATOR_VERSION
    evaluation_id: Sha256Digest
    run_id: str = Field(min_length=1, max_length=64)
    market_ticker: str = Field(min_length=1, max_length=128)
    target_kind: EvaluationTargetKind
    target_id: str = Field(min_length=1, max_length=256)
    agent_id: str | None = Field(default=None, max_length=128)
    phase: ForecastPhase | None = None
    outcome_observation_id: str | None = Field(default=None, min_length=1, max_length=160)
    evaluated_at: AwareDatetime
    cohort: EvaluationCohortIdentity

    @model_validator(mode="after")
    def target_identity_is_stable(self) -> EvaluationSubjectV2:
        expected = evaluation_target_id(
            self.target_kind,
            agent_id=self.agent_id,
            phase=self.phase,
        )
        if self.target_id != expected:
            raise ValueError(f"target_id must be {expected!r}")
        expected_evaluation_id = evaluation_record_id(
            run_id=self.run_id,
            target_id=self.target_id,
            outcome_observation_id=self.outcome_observation_id,
        )
        if self.evaluation_id != expected_evaluation_id:
            raise ValueError(f"evaluation_id must be {expected_evaluation_id!r}")
        return self


class ForecastEvaluationV2(EvaluationSubjectV2):
    status: Literal["scored"] = "scored"
    probability: Probability
    outcome: bool
    target_timestamp: AwareDatetime
    resolved_at: AwareDatetime
    brier_score: float = Field(ge=0.0, le=1.0)
    log_loss: float = Field(ge=0.0)
    calibration_bucket: int = Field(ge=0)

    @model_validator(mode="after")
    def target_precedes_resolution(self) -> ForecastEvaluationV2:
        if self.outcome_observation_id is None:
            raise ValueError("scored evaluations require an outcome_observation_id")
        if self.target_timestamp >= self.resolved_at:
            raise ValueError("target_timestamp must precede resolved_at")
        if self.resolved_at > self.evaluated_at:
            raise ValueError("resolved_at cannot follow evaluated_at")
        return self


class EvaluationExclusionV2(EvaluationSubjectV2):
    status: Literal["excluded"] = "excluded"
    probability: float | None = Field(default=None, allow_inf_nan=False)
    outcome: bool | None = None
    target_timestamp: datetime | None = None
    resolved_at: datetime | None = None
    reason: EvaluationExclusionReason
    detail: str = Field(min_length=1)

    @model_validator(mode="after")
    def outcome_provenance_is_complete_or_absent(self) -> EvaluationExclusionV2:
        has_outcome = self.outcome is not None or self.resolved_at is not None
        if has_outcome != (self.outcome_observation_id is not None):
            raise ValueError("excluded outcome provenance must be complete or absent")
        if (self.outcome is None) != (self.resolved_at is None):
            raise ValueError("excluded outcome and resolved_at must be present together")
        if self.resolved_at is not None:
            if self.resolved_at.tzinfo is None or self.resolved_at.utcoffset() is None:
                raise ValueError("excluded resolved_at must include a UTC offset")
            if self.resolved_at > self.evaluated_at:
                raise ValueError("resolved_at cannot follow evaluated_at")
        return self


type EvaluationRecordV2 = ForecastEvaluationV2 | EvaluationExclusionV2


class CalibrationBinSummary(OracleModel):
    bin_index: int = Field(ge=0)
    lower_bound: Probability
    upper_bound: Probability
    includes_upper_bound: bool
    forecast_count: int = Field(ge=0)
    unique_market_count: int = Field(ge=0)
    mean_probability: Probability | None = None
    empirical_outcome_rate: Probability | None = None
    mean_brier_score: float | None = Field(default=None, ge=0.0, le=1.0)

    @model_validator(mode="after")
    def counts_and_means_are_consistent(self) -> CalibrationBinSummary:
        if self.unique_market_count > self.forecast_count:
            raise ValueError("unique_market_count cannot exceed forecast_count")
        means = (self.mean_probability, self.empirical_outcome_rate, self.mean_brier_score)
        if self.forecast_count == 0 and any(value is not None for value in means):
            raise ValueError("empty calibration bins cannot report means")
        if self.forecast_count > 0 and any(value is None for value in means):
            raise ValueError("non-empty calibration bins must report means")
        return self


class EvaluationExclusionCount(OracleModel):
    reason: EvaluationExclusionReason
    count: int = Field(ge=1)


class EvaluationCohortSummary(OracleModel):
    evaluator_version: Literal[2] = EVALUATOR_VERSION
    cohort_id: Sha256Digest
    cohort: EvaluationCohortIdentity
    target_kind: EvaluationTargetKind
    target_id: str
    agent_id: str | None = None
    phase: ForecastPhase | None = None
    forecast_count: int = Field(ge=0)
    unique_market_count: int = Field(ge=0)
    excluded_count: int = Field(ge=0)
    exclusion_counts: tuple[EvaluationExclusionCount, ...] = ()
    mean_brier_score: float | None = Field(default=None, ge=0.0, le=1.0)
    mean_log_loss: float | None = Field(default=None, ge=0.0)
    calibration_bins: tuple[CalibrationBinSummary, ...] = ()
    paired_market_baseline_count: int = Field(ge=0)
    paired_market_baseline_unique_market_count: int = Field(ge=0)
    mean_paired_brier_delta_vs_market: float | None = Field(default=None, ge=-1.0, le=1.0)
    paired_brier_delta_definition: Literal["target_minus_market_baseline"] = (
        "target_minus_market_baseline"
    )

    @model_validator(mode="after")
    def counts_and_identity_are_consistent(self) -> EvaluationCohortSummary:
        expected = evaluation_target_id(
            self.target_kind,
            agent_id=self.agent_id,
            phase=self.phase,
        )
        if self.target_id != expected:
            raise ValueError(f"target_id must be {expected!r}")
        if self.unique_market_count > self.forecast_count:
            raise ValueError("unique_market_count cannot exceed forecast_count")
        if sum(item.count for item in self.exclusion_counts) != self.excluded_count:
            raise ValueError("exclusion counts must sum to excluded_count")
        if self.paired_market_baseline_count > self.forecast_count:
            raise ValueError("paired baseline count cannot exceed forecast_count")
        if self.paired_market_baseline_unique_market_count > self.paired_market_baseline_count:
            raise ValueError("paired unique market count cannot exceed paired baseline count")
        if (self.paired_market_baseline_count == 0) != (
            self.mean_paired_brier_delta_vs_market is None
        ):
            raise ValueError("paired Brier delta requires at least one paired forecast")
        return self


class CalibrationWeightAdvice(OracleModel):
    evaluator_version: Literal[2] = EVALUATOR_VERSION
    weights: dict[str, PositiveFloat]
    supporting_forecast_count: int = Field(ge=0)
    supporting_unique_market_count: int = Field(ge=0)
    usage: Literal["advisory_only"] = "advisory_only"
    auto_apply: Literal[False] = False

    @model_validator(mode="after")
    def supporting_counts_are_consistent(self) -> CalibrationWeightAdvice:
        if self.supporting_unique_market_count > self.supporting_forecast_count:
            raise ValueError("supporting unique market count cannot exceed forecast count")
        return self
