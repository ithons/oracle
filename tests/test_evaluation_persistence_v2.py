from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import create_engine, delete, event, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, RunStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.evaluation.schemas import EvaluationExclusionReason, EvaluationExclusionV2
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import ForecastRunResult, OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AggregationRow,
    EvaluationRecordRow,
    ForecastRow,
    ForecastRunRow,
    MarketRevealRow,
    OperationKind,
    PolicyDecisionRow,
    PolicyEvaluationRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    ConfigSnapshotRepository,
    EvaluationProvenanceError,
    EvaluationRepository,
    ForecastRunRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.venue.kalshi.schemas import KalshiMarket, PriceSnapshot
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine


async def _completed_result() -> ForecastRunResult:
    return await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KX-EVAL-V2",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.45,
                    no_ask=0.58,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KX-EVAL-V2")


def _config_payload(result: ForecastRunResult) -> dict[str, JsonValue]:
    return {
        "run_manifest": {
            "version": 1,
            "execution_mode": result.execution_mode.value,
            "agent_roster": {
                "agents": [{"agent_id": forecast.agent_id} for forecast in result.blind_forecasts]
            },
        }
    }


def _evaluation_time(result: ForecastRunResult) -> datetime:
    last_stage_at = max(
        event.completed_at for event in result.stage_events if event.completed_at is not None
    )
    return last_stage_at + timedelta(days=2)


def _save_result_with_pre_terminal_mutation(
    session: Session,
    *,
    run_id: str,
    config_hash: str,
    result: ForecastRunResult,
    mutation: Callable[[Session], object],
) -> None:
    mutated = False

    def mutate_before_terminal(
        active_session: Session,
        _flush_context: object,
        _instances: object,
    ) -> None:
        nonlocal mutated
        run = active_session.get(ForecastRunRow, run_id)
        if mutated or run is None or run.status != RunStatus.COMPLETED.value:
            return
        # The final save_result flush seals the parent, so stage legacy damage first.
        mutation(active_session)
        mutated = True

    event.listen(session, "before_flush", mutate_before_terminal)
    try:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
    finally:
        event.remove(session, "before_flush", mutate_before_terminal)
    assert mutated


def _move_first_policy_decision(
    session: Session,
    *,
    run_id: str,
    decided_at: datetime,
) -> None:
    decision_id = session.scalar(
        select(PolicyDecisionRow.id)
        .where(PolicyDecisionRow.run_id == run_id)
        .order_by(PolicyDecisionRow.id)
        .limit(1)
    )
    assert decision_id is not None
    session.execute(
        update(PolicyDecisionRow)
        .where(PolicyDecisionRow.id == decision_id)
        .values(decided_at=decided_at)
        .execution_options(synchronize_session=False)
    )


def _append_accepted_observation(
    session: Session,
    blob_store: BlobStore,
    *,
    fetched_at: datetime,
    accept: bool,
) -> str:
    payload: dict[str, JsonValue] = {
        "market": {
            "ticker": "KX-EVAL-V2",
            "status": "finalized",
            "result": "yes",
            "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
        }
    }
    artifact_hash = blob_store.put_json(payload)
    operation_id = "sync-evaluation-v2"
    OperationRepository(session).submit(
        operation_id=operation_id,
        kind=OperationKind.OUTCOME_SYNC,
        idempotency_key=operation_id,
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
            observation_id="observation-evaluation-v2",
            operation_id=operation_id,
            market_ticker="KX-EVAL-V2",
            payload_ticker="KX-EVAL-V2",
            provider=OutcomeProvider.KALSHI,
            endpoint_tier=OutcomeEndpointTier.LIVE,
            attempted_at=fetched_at,
            fetched_at=fetched_at,
            http_status=200,
            fetch_status=OutcomeFetchStatus.FETCHED,
            provider_status="finalized",
            observed_outcome=True,
            provider_resolved_at=fetched_at - timedelta(days=1),
            payload_artifact_hash=artifact_hash,
            disposition=OutcomeDisposition.ACCEPTED,
            issue=None,
        )
    )
    if accept:
        outcome_repository.accept_outcome(
            observation.observation_id,
            market_ticker=observation.market_ticker,
            accepted_at=fetched_at,
        )
    return observation.observation_id


async def test_market_evaluation_is_complete_append_only_and_idempotent(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        for run_id in ("evaluation-v2-a", "evaluation-v2-b"):
            ForecastRunRepository(session).save_result(
                run_id=run_id,
                config_hash=config_hash,
                result=result,
            )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )
        outcomes = OutcomeRepository(session)
        assert outcomes.list_evaluation_debt_markets() == ("KX-EVAL-V2",)
        repository = EvaluationRepository(session)
        first = repository.evaluate_accepted_market(
            "KX-EVAL-V2",
            evaluated_at=evaluated_at,
        )
        second = repository.evaluate_accepted_market(
            "KX-EVAL-V2",
            evaluated_at=evaluated_at + timedelta(hours=1),
        )
        assert outcomes.list_evaluation_debt_markets() == ()

    assert first.run_count == 2
    assert first.forecast_evaluation_count == 42
    assert first.policy_evaluation_count == 10
    assert second.evaluations == first.evaluations
    assert second.policy_evaluations == first.policy_evaluations
    assert {record.cohort.domain for record in first.evaluations} == {None}

    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 42
        assert session.scalar(select(func.count()).select_from(PolicyEvaluationRow)) == 10
        row = session.scalar(select(EvaluationRecordRow).limit(1))
        assert row is not None
        assert row.derivation_hash == sha256_json(cast(JsonValue, row.derivation_json))

    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(text("UPDATE evaluation_records SET status = 'excluded'"))
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(text("DELETE FROM policy_evaluations"))
    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO evaluations "
                "(run_id, phase, brier_score, log_loss, calibration_bucket, payload) "
                "VALUES ('evaluation-v2-a', 'blind', 0.25, 0.69, 5, '{}')"
            )
        )


async def test_acceptance_and_all_run_evaluation_roll_back_together(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id="missing-manifest-run",
            config_hash="f" * 64,
            result=result,
        )
        observation_id = _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=False,
        )

    with (
        pytest.raises(EvaluationProvenanceError),
        session_scope(factory) as session,
    ):
        OutcomeRepository(session, blob_store).accept_outcome(
            observation_id,
            market_ticker="KX-EVAL-V2",
            accepted_at=evaluated_at,
        )
        EvaluationRepository(session).evaluate_accepted_market(
            "KX-EVAL-V2",
            evaluated_at=evaluated_at,
        )

    with session_scope(factory) as session:
        assert OutcomeRepository(session).get_accepted_outcome("KX-EVAL-V2") is None
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0
        assert session.scalar(select(func.count()).select_from(PolicyEvaluationRow)) == 0


async def test_missing_manifested_forecast_becomes_a_durable_exclusion(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        _save_result_with_pre_terminal_mutation(
            session,
            run_id="missing-forecast-run",
            config_hash=config_hash,
            result=result,
            mutation=lambda active_session: active_session.execute(
                delete(ForecastRow)
                .where(
                    ForecastRow.run_id == "missing-forecast-run",
                    ForecastRow.id == result.blind_revisions[0].forecast_id,
                )
                .execution_options(synchronize_session=False)
            ),
        )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )
        records = EvaluationRepository(session).evaluate_run(
            "missing-forecast-run",
            evaluated_at=evaluated_at,
        )

    exclusions = tuple(record for record in records if isinstance(record, EvaluationExclusionV2))
    assert len(records) == 21
    assert len(exclusions) == 1
    assert exclusions[0].reason is EvaluationExclusionReason.MISSING_PROBABILITY


async def test_missing_reveal_excludes_every_price_exposed_target(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        _save_result_with_pre_terminal_mutation(
            session,
            run_id="missing-reveal-run",
            config_hash=config_hash,
            result=result,
            mutation=lambda active_session: active_session.execute(
                delete(MarketRevealRow)
                .where(
                    MarketRevealRow.run_id == "missing-reveal-run",
                    MarketRevealRow.purpose == "forecast",
                )
                .execution_options(synchronize_session=False)
            ),
        )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )
        records = EvaluationRepository(session).evaluate_run(
            "missing-reveal-run",
            evaluated_at=evaluated_at,
        )

    exposed = tuple(
        record
        for record in records
        if record.target_id.endswith(":market_aware")
        or record.target_id == "aggregate:final_price_exposed"
    )
    assert len(exposed) == 7
    assert all(
        isinstance(record, EvaluationExclusionV2)
        and record.reason is EvaluationExclusionReason.UPSTREAM_EXCLUDED
        for record in exposed
    )
    baseline = next(record for record in records if record.target_id == "baseline:market")
    assert isinstance(baseline, EvaluationExclusionV2)
    assert baseline.reason is EvaluationExclusionReason.MISSING_PROBABILITY


async def test_corrupt_reveal_excludes_every_price_exposed_target(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        _save_result_with_pre_terminal_mutation(
            session,
            run_id="corrupt-reveal-run",
            config_hash=config_hash,
            result=result,
            mutation=lambda active_session: active_session.execute(
                update(MarketRevealRow)
                .where(
                    MarketRevealRow.run_id == "corrupt-reveal-run",
                    MarketRevealRow.purpose == "forecast",
                )
                .values(
                    payload={
                        **result.market_reveal.model_dump(mode="json"),
                        "yes_ask": 0.99,
                    }
                )
                .execution_options(synchronize_session=False)
            ),
        )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )
        records = EvaluationRepository(session).evaluate_run(
            "corrupt-reveal-run",
            evaluated_at=evaluated_at,
        )

    exposed = tuple(
        record
        for record in records
        if record.target_id.endswith(":market_aware")
        or record.target_id == "aggregate:final_price_exposed"
    )
    assert len(exposed) == 7
    assert all(
        isinstance(record, EvaluationExclusionV2)
        and record.reason is EvaluationExclusionReason.UPSTREAM_EXCLUDED
        for record in exposed
    )
    baseline = next(record for record in records if record.target_id == "baseline:market")
    assert isinstance(baseline, EvaluationExclusionV2)
    assert baseline.reason is EvaluationExclusionReason.UPSTREAM_EXCLUDED


async def test_aggregate_without_exact_payload_is_never_scored(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        _save_result_with_pre_terminal_mutation(
            session,
            run_id="legacy-aggregate-run",
            config_hash=config_hash,
            result=result,
            mutation=lambda active_session: active_session.execute(
                update(AggregationRow)
                .where(
                    AggregationRow.run_id == "legacy-aggregate-run",
                    AggregationRow.phase == "blind_revision",
                )
                .values(payload=None)
                .execution_options(synchronize_session=False)
            ),
        )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )
        records = EvaluationRepository(session).evaluate_run(
            "legacy-aggregate-run",
            evaluated_at=evaluated_at,
        )

    blind_aggregate = next(record for record in records if record.target_id == "aggregate:blind")
    assert isinstance(blind_aggregate, EvaluationExclusionV2)
    assert blind_aggregate.reason is EvaluationExclusionReason.UPSTREAM_EXCLUDED
    assert "exact immutable payload" in blind_aggregate.detail


async def test_post_resolution_policy_decision_rolls_back_evaluation_and_stays_debt(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    resolved_at = evaluated_at - timedelta(days=1)
    blob_store = BlobStore(tmp_path / "blobs")

    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        _save_result_with_pre_terminal_mutation(
            session,
            run_id="leaked-policy-run",
            config_hash=config_hash,
            result=result,
            mutation=lambda active_session: _move_first_policy_decision(
                active_session,
                run_id="leaked-policy-run",
                decided_at=resolved_at,
            ),
        )
        _append_accepted_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=True,
        )

    with (
        pytest.raises(ValueError, match="at or after resolution"),
        session_scope(factory) as session,
    ):
        EvaluationRepository(session).evaluate_accepted_market(
            "KX-EVAL-V2",
            evaluated_at=evaluated_at,
        )

    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0
        assert session.scalar(select(func.count()).select_from(PolicyEvaluationRow)) == 0
        assert OutcomeRepository(session).list_evaluation_debt_markets() == ("KX-EVAL-V2",)
