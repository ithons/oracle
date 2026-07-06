from __future__ import annotations

from typing import Any

from pydantic import field_validator

from oracle.core.types import OracleModel, PositiveFloat, Probability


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
    if 1.0 < value <= 100.0:
        return value / 100.0
    return value


def _float_or_none(value: str) -> float | None:
    try:
        return float(value)
    except ValueError:
        return None
