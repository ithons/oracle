from __future__ import annotations

from oracle.evaluation.metrics import brier_score, calibration_bucket, log_loss
from oracle.evaluation.schemas import AgentForecastEvaluation, ForecastEvaluation, MarketOutcome
from oracle.forecasting.schemas import ForecastEstimate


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
