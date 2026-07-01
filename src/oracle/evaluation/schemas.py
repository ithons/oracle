from __future__ import annotations

from datetime import datetime

from pydantic import Field

from oracle.core.types import JsonValue, OracleModel, Probability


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
