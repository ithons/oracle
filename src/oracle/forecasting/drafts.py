from __future__ import annotations

from pydantic import model_validator

from oracle.core.probability import validate_interval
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
