from __future__ import annotations

import pytest
from sqlalchemy import create_engine, select

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.evaluation.schemas import MarketOutcome
from oracle.evaluation.service import evaluate_probability
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.models import EvaluationRow, PolicyEvaluationRow
from oracle.persistence.repositories import EvaluationRepository, ForecastRunRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope


def test_evaluate_probability_scores_outcome() -> None:
    outcome = MarketOutcome(
        market_ticker="KXABC-26DEC31-T1",
        resolved_at=utc_now(),
        outcome=True,
    )

    evaluation = evaluate_probability(
        run_id="run-1",
        market_ticker="KXABC-26DEC31-T1",
        phase="final",
        probability=0.8,
        outcome=outcome,
    )

    assert evaluation.brier_score == pytest.approx(0.04)
    assert evaluation.calibration_bucket == 8
    assert evaluation.outcome is True


async def test_evaluation_repository_scores_run_idempotently() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    run_id = "evaluation-run"
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KXABC-26DEC31-T1",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.45, no_ask=0.58),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=sha256_json({"test": True}),
            result=result,
        )
        repository = EvaluationRepository(session)
        repository.save_outcome(
            MarketOutcome(
                market_ticker="KXABC-26DEC31-T1",
                resolved_at=utc_now(),
                outcome=False,
                settlement_payload={"source": "test"},
            )
        )
        first = repository.evaluate_run(run_id)
        second = repository.evaluate_run(run_id)
        policy_evaluations = repository.list_policy_evaluations(run_id=run_id)

    with session_scope(factory) as session:
        rows = session.scalars(select(EvaluationRow)).all()
        policy_rows = session.scalars(select(PolicyEvaluationRow)).all()

    assert len(first) == 2
    assert len(second) == 2
    assert len(rows) == 2
    assert {row.phase for row in rows} == {"blind_revision", "market_aware"}
    assert len(policy_evaluations) == len(policy_rows)
    assert len(policy_rows) >= 6
    assert any(row.realized_return is not None for row in policy_rows)
