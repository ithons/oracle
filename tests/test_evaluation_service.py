from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.evaluation.schemas import MarketOutcome
from oracle.evaluation.service import evaluate_probability
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    EvaluationRecordRow,
    EvaluationRow,
    OperationKind,
    PolicyEvaluationRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.venue.kalshi.schemas import KalshiMarket, PriceSnapshot
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine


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


async def test_evaluation_repository_scores_run_idempotently(tmp_path: Path) -> None:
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
        config_hash = ConfigSnapshotRepository(session).save(
            {
                "run_manifest": {
                    "version": 1,
                    "execution_mode": result.execution_mode.value,
                    "agent_roster": {
                        "agents": [
                            {"agent_id": forecast.agent_id} for forecast in result.blind_forecasts
                        ]
                    },
                }
            }
        )
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
        last_stage_at = max(
            event.completed_at for event in result.stage_events if event.completed_at is not None
        )
        fetched_at = last_stage_at + timedelta(days=2)
        payload: dict[str, JsonValue] = {
            "market": {
                "ticker": "KXABC-26DEC31-T1",
                "status": "finalized",
                "result": "no",
                "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
            }
        }
        blob_store = BlobStore(tmp_path / "blobs")
        artifact_hash = blob_store.put_json(payload)
        OperationRepository(session).submit(
            operation_id="evaluation-outcome-sync",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="evaluation-outcome-sync-key",
            request={"limit": 1},
        )
        ArtifactRepository(session, blob_store).register_blob(
            artifact_hash,
            content_type="application/json",
            created_at=fetched_at,
        )
        outcome_repository = OutcomeRepository(session, blob_store)
        observation = outcome_repository.append_observation(
            OutcomeObservationInput(
                observation_id="evaluation-observation",
                operation_id="evaluation-outcome-sync",
                market_ticker="KXABC-26DEC31-T1",
                payload_ticker="KXABC-26DEC31-T1",
                provider=OutcomeProvider.KALSHI,
                endpoint_tier=OutcomeEndpointTier.LIVE,
                attempted_at=fetched_at,
                fetched_at=fetched_at,
                http_status=200,
                fetch_status=OutcomeFetchStatus.FETCHED,
                provider_status="finalized",
                observed_outcome=False,
                provider_resolved_at=fetched_at - timedelta(days=1),
                payload_artifact_hash=artifact_hash,
                disposition=OutcomeDisposition.ACCEPTED,
                issue=None,
            )
        )
        outcome_repository.accept_outcome(
            observation.observation_id,
            market_ticker="KXABC-26DEC31-T1",
            accepted_at=fetched_at,
        )
        repository = EvaluationRepository(session)
        first = repository.evaluate_run(run_id, evaluated_at=fetched_at)
        second = repository.evaluate_run(
            run_id,
            evaluated_at=fetched_at + timedelta(minutes=1),
        )
        policy_evaluations = repository.list_policy_evaluations(run_id=run_id)

    with session_scope(factory) as session:
        legacy_rows = session.scalars(select(EvaluationRow)).all()
        rows = session.scalars(select(EvaluationRecordRow)).all()
        policy_rows = session.scalars(select(PolicyEvaluationRow)).all()

    assert len(first) == 21
    assert second == first
    assert not legacy_rows
    assert len(rows) == 21
    assert {row.status for row in rows} == {"scored"}
    assert len(policy_evaluations) == len(policy_rows)
    assert len(policy_rows) == 5
    assert all(row.realized_return is None for row in policy_rows)
