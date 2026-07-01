from __future__ import annotations

from oracle.evaluation.backtest import AgentBacktestScore
from oracle.evaluation.calibration import calibration_weights_from_agent_scores


def test_calibration_weights_reward_better_scored_agents() -> None:
    weights = calibration_weights_from_agent_scores(
        (
            AgentBacktestScore(
                agent_id="good",
                phase="market_aware",
                count=40,
                mean_brier=0.05,
                mean_log_loss=0.2,
            ),
            AgentBacktestScore(
                agent_id="bad",
                phase="market_aware",
                count=40,
                mean_brier=0.3,
                mean_log_loss=1.1,
            ),
        )
    )

    assert weights["good"] > 1.0
    assert weights["bad"] < 1.0
    assert weights["good"] > weights["bad"]


def test_calibration_weights_shrink_small_samples_toward_one() -> None:
    low_count = calibration_weights_from_agent_scores(
        (
            AgentBacktestScore(
                agent_id="good",
                phase="market_aware",
                count=1,
                mean_brier=0.01,
                mean_log_loss=0.05,
            ),
            AgentBacktestScore(
                agent_id="bad",
                phase="market_aware",
                count=1,
                mean_brier=0.45,
                mean_log_loss=2.0,
            ),
        )
    )
    high_count = calibration_weights_from_agent_scores(
        (
            AgentBacktestScore(
                agent_id="good",
                phase="market_aware",
                count=100,
                mean_brier=0.01,
                mean_log_loss=0.05,
            ),
            AgentBacktestScore(
                agent_id="bad",
                phase="market_aware",
                count=100,
                mean_brier=0.45,
                mean_log_loss=2.0,
            ),
        )
    )

    assert low_count["good"] < high_count["good"]
    assert low_count["bad"] > high_count["bad"]


def test_calibration_weights_can_filter_by_phase() -> None:
    weights = calibration_weights_from_agent_scores(
        (
            AgentBacktestScore(
                agent_id="agent",
                phase="blind_revision",
                count=10,
                mean_brier=0.4,
                mean_log_loss=1.5,
            ),
            AgentBacktestScore(
                agent_id="agent",
                phase="market_aware",
                count=10,
                mean_brier=0.1,
                mean_log_loss=0.3,
            ),
            AgentBacktestScore(
                agent_id="other",
                phase="market_aware",
                count=10,
                mean_brier=0.4,
                mean_log_loss=1.5,
            ),
        ),
        phase="market_aware",
    )

    assert weights["agent"] > weights["other"]
