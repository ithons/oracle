from __future__ import annotations

from typing import Any

from pydantic import field_validator, model_validator

from oracle.core.probability import validate_interval
from oracle.core.types import OracleModel, PositiveFloat, Probability

_IMPLICIT_PERCENT_SCALE_MINIMUM = 2.0


class ForecastDraft(OracleModel):
    probability: Probability
    interval_lower: Probability
    interval_upper: Probability
    confidence: Probability
    effective_sample_size: PositiveFloat = 1.0
    major_assumptions: tuple[str, ...] = ()
    key_uncertainties: tuple[str, ...] = ()
    strongest_supporting_evidence: tuple[str, ...] = ()
    strongest_opposing_evidence: tuple[str, ...] = ()
    failure_modes: tuple[str, ...] = ()
    important_unknowns: tuple[str, ...] = ()
    reasoning_summary: str
    estimated_calibration: Probability = 0.5
    evidence_ids: tuple[str, ...] = ()

    @field_validator(
        "probability",
        "interval_lower",
        "interval_upper",
        "confidence",
        "estimated_calibration",
        mode="before",
    )
    @classmethod
    def normalize_probability(cls, value: Any) -> Any:
        return _normalize_probability_scale(value)

    @model_validator(mode="after")
    def interval_contains_probability(self) -> ForecastDraft:
        validate_interval(self.interval_lower, self.probability, self.interval_upper)
        return self


class CritiqueDraft(OracleModel):
    issues: tuple[str, ...] = ()
    missed_evidence_ids: tuple[str, ...] = ()
    overconfidence_risk: Probability = 0.5
    settlement_rule_risk: Probability = 0.5
    recommended_revision: str | None = None

    @field_validator("overconfidence_risk", "settlement_rule_risk", mode="before")
    @classmethod
    def normalize_probability(cls, value: Any) -> Any:
        return _normalize_probability_scale(value)


def _normalize_probability_scale(value: Any) -> Any:
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.endswith("%"):
            number = _float_or_none(stripped[:-1].strip())
            return number / 100.0 if number is not None else value
        number = _float_or_none(stripped)
        if number is None:
            return value
        return _normalize_probability_number(number)
    if isinstance(value, int | float) and not isinstance(value, bool):
        return _normalize_probability_number(float(value))
    return value


def _normalize_probability_number(value: float) -> float:
    # Values just above 1 are ambiguous, so they require an explicit percent sign.
    if _IMPLICIT_PERCENT_SCALE_MINIMUM <= value <= 100.0:
        return value / 100.0
    return value


def _float_or_none(value: str) -> float | None:
    try:
        return float(value)
    except ValueError:
        return None
