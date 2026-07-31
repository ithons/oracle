from __future__ import annotations

from enum import StrEnum

from pydantic import field_validator, model_validator

from oracle.core.probability import validate_interval
from oracle.core.types import ForecastPhase, OracleModel, PositiveFloat, Probability


class AgentRole(StrEnum):
    BASE_RATE = "base_rate"
    DOMAIN_MODELER = "domain_modeler"
    CURRENT_EVENTS = "current_events"
    RULES_ANALYST = "rules_analyst"
    SKEPTIC = "skeptic"
    INTEGRATOR = "integrator"


class AgentSpec(OracleModel):
    agent_id: str
    name: str
    role: AgentRole
    weight: PositiveFloat = 1.0


class ForecastEstimate(OracleModel):
    forecast_id: str
    agent_id: str
    role: AgentRole
    phase: ForecastPhase
    probability: Probability
    interval_lower: Probability
    interval_upper: Probability
    confidence: Probability
    effective_sample_size: PositiveFloat = 1.0
    agent_weight: PositiveFloat = 1.0
    major_assumptions: tuple[str, ...] = ()
    key_uncertainties: tuple[str, ...] = ()
    strongest_supporting_evidence: tuple[str, ...] = ()
    strongest_opposing_evidence: tuple[str, ...] = ()
    failure_modes: tuple[str, ...] = ()
    important_unknowns: tuple[str, ...] = ()
    reasoning_summary: str
    estimated_calibration: Probability = 0.5
    evidence_ids: tuple[str, ...] = ()
    evidence_source_ids: tuple[str, ...] = ()
    locked: bool = True

    @field_validator("evidence_ids", "evidence_source_ids")
    @classmethod
    def evidence_references_must_be_unique(cls, values: tuple[str, ...]) -> tuple[str, ...]:
        if len(values) != len(set(values)):
            raise ValueError("forecast evidence references must be unique")
        return values

    @model_validator(mode="after")
    def interval_contains_probability(self) -> ForecastEstimate:
        validate_interval(self.interval_lower, self.probability, self.interval_upper)
        return self


class Critique(OracleModel):
    critique_id: str
    critic_agent_id: str
    target_forecast_id: str
    issues: tuple[str, ...] = ()
    missed_evidence_ids: tuple[str, ...] = ()
    overconfidence_risk: Probability = 0.5
    settlement_rule_risk: Probability = 0.5
    recommended_revision: str | None = None


DEFAULT_AGENT_ROSTER = (
    AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
        weight=1.1,
    ),
    AgentSpec(
        agent_id="domain_modeler",
        name="Domain modeler",
        role=AgentRole.DOMAIN_MODELER,
        weight=1.0,
    ),
    AgentSpec(
        agent_id="current_events",
        name="Current-events researcher",
        role=AgentRole.CURRENT_EVENTS,
        weight=1.0,
    ),
    AgentSpec(
        agent_id="rules_analyst",
        name="Resolution rules analyst",
        role=AgentRole.RULES_ANALYST,
        weight=1.05,
    ),
    AgentSpec(agent_id="skeptic", name="Skeptical forecaster", role=AgentRole.SKEPTIC, weight=0.95),
    AgentSpec(agent_id="integrator", name="Integrator", role=AgentRole.INTEGRATOR, weight=1.15),
)
