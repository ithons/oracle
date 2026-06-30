from __future__ import annotations

from oracle.core.types import ForecastPhase, JsonValue, OracleModel, Probability


class AggregationResult(OracleModel):
    method: str
    phase: ForecastPhase
    probability: Probability
    interval_lower: Probability
    interval_upper: Probability
    weights: dict[str, float]
    disagreement: Probability
    consensus_level: Probability
    diagnostics: dict[str, JsonValue]
