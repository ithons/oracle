from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import (
    ForecastPhase,
    JsonValue,
    RecommendationAction,
    RunStatus,
    StageStatus,
)
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.evidence.schemas import ResearchTaskStatus
from oracle.persistence.models import (
    AggregationRow,
    ArtifactRow,
    ForecastRunRow,
    MarketRow,
    OperationEventKind,
    OperationKind,
    OperationStatus,
    OutcomeRow,
    RecommendationRow,
    ResearchTaskRow,
)
from oracle.persistence.repositories import (
    ForecastRunRepository,
    InspectionRepository,
    OperationRepository,
    OperationStateError,
    OutcomeConflictError,
    OutcomeObservationInput,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope


def test_operation_submission_is_idempotent_and_events_are_sequenced() -> None:
    factory = _session_factory()
    started_at = datetime(2026, 1, 2, tzinfo=UTC)
    request: dict[str, JsonValue] = {"market": "KXTEST"}

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        submitted = repository.submit(
            operation_id="operation-1",
            kind=OperationKind.FORECAST,
            idempotency_key="start:KXTEST:1",
            request=request,
            created_at=started_at,
        )
        repeated = repository.submit(
            operation_id="ignored-operation-id",
            kind=OperationKind.FORECAST,
            idempotency_key="start:KXTEST:1",
            request=request,
            created_at=started_at,
        )
        with pytest.raises(OperationStateError, match="different operation"):
            repository.submit(
                operation_id="operation-2",
                kind=OperationKind.FORECAST,
                idempotency_key="start:KXTEST:1",
                request={"market": "KXOTHER"},
            )

        claimed = repository.claim_next(started_at=started_at + timedelta(seconds=1))
        assert claimed is not None
        repository.record_stage(
            "operation-1",
            stage_name="market_ingestion",
            status=StageStatus.RUNNING,
            created_at=started_at + timedelta(seconds=2),
        )
        repository.record_stage(
            "operation-1",
            stage_name="market_ingestion",
            status=StageStatus.COMPLETED,
            payload={"ticker": "KXTEST"},
            created_at=started_at + timedelta(seconds=3),
        )
        succeeded = repository.mark_succeeded(
            "operation-1",
            result={"run_id": "run-1"},
            completed_at=started_at + timedelta(seconds=4),
        )
        events = repository.list_events("operation-1")
        resumed_events = repository.list_events("operation-1", after_sequence=2)

        assert submitted.operation_id == repeated.operation_id == "operation-1"
        assert claimed.status is OperationStatus.RUNNING
        assert succeeded.status is OperationStatus.SUCCEEDED
        assert succeeded.result == {"run_id": "run-1"}
        assert [event.sequence for event in events] == [1, 2, 3, 4, 5]
        assert [event.event_kind for event in events] == [
            OperationEventKind.STATUS,
            OperationEventKind.STATUS,
            OperationEventKind.STAGE,
            OperationEventKind.STAGE,
            OperationEventKind.STATUS,
        ]
        assert [event.sequence for event in resumed_events] == [3, 4, 5]
        succeeded_rows = repository.list_operations(
            statuses=(OperationStatus.SUCCEEDED,)
        )
        assert [operation.operation_id for operation in succeeded_rows] == ["operation-1"]
        with pytest.raises(OperationStateError, match="expected cancel_requested, running"):
            repository.mark_failed(
                "operation-1",
                error_type="LateFailure",
                error_message="terminal operations are immutable",
            )


def test_persisted_timestamps_round_trip_as_utc_instants() -> None:
    factory = _session_factory()
    local_time = datetime(
        2026,
        1,
        2,
        12,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )

    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id="utc-operation",
            kind=OperationKind.REPLAY,
            idempotency_key="utc-operation-key",
            request={"catalog_id": "examples:test"},
            created_at=local_time,
        )

    with session_scope(factory) as session:
        stored = OperationRepository(session).get("utc-operation")

    assert stored is not None
    assert stored.created_at == local_time.astimezone(UTC)
    assert stored.created_at.tzinfo is UTC


def test_operation_cancellation_is_truthful_for_queued_and_running_work() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="queued-operation",
            kind=OperationKind.REPLAY,
            idempotency_key="replay:queued",
            request={"dataset": "sample"},
        )
        queued_cancelled = repository.request_cancellation("queued-operation")
        assert queued_cancelled.status is OperationStatus.CANCELLED
        assert queued_cancelled.started_at is None

        repository.submit(
            operation_id="running-operation",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="experiment:running",
            request={"experiment": "edge-audit"},
        )
        claimed = repository.claim_next()
        assert claimed is not None
        assert claimed.operation_id == "running-operation"
        repository.submit(
            operation_id="waiting-operation",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="outcomes:waiting",
            request={},
        )
        assert repository.claim_next() is None
        cancellation_requested = repository.request_cancellation("running-operation")
        assert cancellation_requested.status is OperationStatus.CANCEL_REQUESTED
        cancelled = repository.mark_cancelled("running-operation")
        assert cancelled.status is OperationStatus.CANCELLED
        repeated = repository.mark_cancelled("running-operation")
        assert repeated.status is OperationStatus.CANCELLED
        assert repeated.operation_id == cancelled.operation_id
        next_claim = repository.claim_next()
        assert next_claim is not None
        assert next_claim.operation_id == "waiting-operation"


def test_terminal_acknowledgement_and_manual_retry_are_durable() -> None:
    factory = _session_factory()
    failed_at = datetime(2026, 1, 2, 12, 0, tzinfo=UTC)
    acknowledged_at = failed_at + timedelta(minutes=1)
    retried_at = failed_at + timedelta(minutes=2)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="failed-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="forecast-original-key",
            request={"market": "KXTEST", "model": "gemini-3.6-flash"},
        )
        with pytest.raises(OperationStateError, match="must be terminal"):
            repository.acknowledge_terminal("failed-operation")
        with pytest.raises(OperationStateError, match="must be terminal"):
            repository.retry_terminal(
                "failed-operation",
                new_operation_id="premature-retry",
                idempotency_key="forecast-premature-key",
            )
        repository.claim_next()
        repository.mark_failed(
            "failed-operation",
            error_type="ResearchFailure",
            error_message="research failed",
            failed_at=failed_at,
        )

        acknowledged = repository.acknowledge_terminal(
            "failed-operation",
            acknowledged_at=acknowledged_at,
        )
        repeated_acknowledgement = repository.acknowledge_terminal(
            "failed-operation",
            acknowledged_at=acknowledged_at + timedelta(hours=1),
        )
        with pytest.raises(OperationStateError, match="fresh idempotency key"):
            repository.retry_terminal(
                "failed-operation",
                new_operation_id="invalid-retry",
                idempotency_key="forecast-original-key",
            )

        retry = repository.retry_terminal(
            "failed-operation",
            new_operation_id="retry-operation",
            idempotency_key="forecast-retry-key",
            created_at=retried_at,
        )
        repeated_retry = repository.retry_terminal(
            "failed-operation",
            new_operation_id="ignored-retry-id",
            idempotency_key="forecast-retry-key",
            created_at=retried_at,
        )
        with pytest.raises(OperationStateError, match="already retried"):
            repository.retry_terminal(
                "failed-operation",
                new_operation_id="branching-retry",
                idempotency_key="forecast-branch-key",
            )
        source_detail = repository.get_detail("failed-operation")
        retry_detail = repository.get_detail("retry-operation")

    assert acknowledged.acknowledged_at == acknowledged_at
    assert repeated_acknowledgement.acknowledged_at == acknowledged_at
    assert retry.operation_id == repeated_retry.operation_id == "retry-operation"
    assert retry.status is OperationStatus.QUEUED
    assert retry.request == {"market": "KXTEST", "model": "gemini-3.6-flash"}
    assert retry.result is None
    assert retry.run_id is None
    assert retry.retry_of_operation_id == "failed-operation"
    assert source_detail is not None
    assert source_detail.lineage.root_operation_id == "failed-operation"
    assert source_detail.lineage.attempt == 1
    assert source_detail.lineage.retried_by_operation_id == "retry-operation"
    assert [event.sequence for event in source_detail.events] == [1, 2, 3, 4, 5]
    assert [event.payload.get("action") for event in source_detail.events[-2:]] == [
        "acknowledged",
        "retried",
    ]
    assert source_detail.events[-1].payload["retried_by_operation_id"] == (
        "retry-operation"
    )
    assert retry_detail is not None
    assert retry_detail.lineage.root_operation_id == "failed-operation"
    assert retry_detail.lineage.attempt == 2
    assert retry_detail.lineage.retry_of_operation_id == "failed-operation"
    assert retry_detail.lineage.retried_by_operation_id is None
    assert [event.sequence for event in retry_detail.events] == [1]
    assert retry_detail.events[0].payload == {
        "retry_of_operation_id": "failed-operation"
    }


def test_restart_reconciliation_interrupts_active_work_and_linked_run() -> None:
    factory = _session_factory()
    interrupted_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="run-1",
            requested_market="KXTEST",
            config_hash="c" * 64,
            started_at=interrupted_at - timedelta(minutes=1),
        )
        repository = OperationRepository(session)
        repository.submit(
            operation_id="active-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="forecast:active",
            request={"market": "KXTEST"},
            run_id="run-1",
        )
        repository.claim_next()
        repository.submit(
            operation_id="queued-operation",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="outcomes:queued",
            request={},
        )

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        reconciled = repository.reconcile_interrupted(interrupted_at=interrupted_at)
        queued = repository.get("queued-operation")
        active = repository.list_active_operations()

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "run-1")
        events = OperationRepository(session).list_events("active-operation")

    assert [operation.operation_id for operation in reconciled] == [
        "active-operation",
        "queued-operation",
    ]
    assert all(
        operation.status is OperationStatus.INTERRUPTED for operation in reconciled
    )
    assert all(operation.error_type == "ProcessInterrupted" for operation in reconciled)
    assert queued is not None
    assert queued.status is OperationStatus.INTERRUPTED
    assert active == ()
    assert run is not None
    assert run.status == RunStatus.FAILED.value
    assert run.error_type == "ProcessInterrupted"
    assert events[-1].operation_status is OperationStatus.INTERRUPTED


def test_terminal_operation_failure_also_terminalizes_its_linked_run() -> None:
    factory = _session_factory()
    failed_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="linked-running-run",
            requested_market="KXTEST",
            config_hash="c" * 64,
            started_at=failed_at - timedelta(minutes=1),
        )
        repository = OperationRepository(session)
        repository.submit(
            operation_id="linked-failing-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="forecast:linked-failure",
            request={"market": "KXTEST"},
            run_id="linked-running-run",
        )
        repository.claim_next()
        repository.mark_failed(
            "linked-failing-operation",
            error_type="PersistenceFailure",
            error_message="run failure details could not be saved",
            failed_at=failed_at,
        )

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "linked-running-run")

    assert run is not None
    assert run.status == RunStatus.FAILED.value
    assert run.completed_at == failed_at
    assert run.error_type == "PersistenceFailure"


def test_outcomes_are_idempotent_but_conflicts_are_rejected() -> None:
    factory = _session_factory()
    resolved_at = datetime(2026, 1, 2, tzinfo=UTC)
    first = _accepted_outcome_observation(
        observation_id="outcome-observation-first",
        operation_id="outcome-sync-first",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=True,
        artifact_hash="1" * 64,
    )
    duplicate = _accepted_outcome_observation(
        observation_id="outcome-observation-duplicate",
        operation_id="outcome-sync-duplicate",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=True,
        artifact_hash="2" * 64,
    )
    conflicting = _accepted_outcome_observation(
        observation_id="outcome-observation-conflict",
        operation_id="outcome-sync-conflict",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=False,
        artifact_hash="3" * 64,
    )
    accepted_at = resolved_at + timedelta(hours=2)

    with session_scope(factory) as session:
        session.add(_market("KXTEST", "Target market"))
        for observation in (first, duplicate, conflicting):
            _seed_outcome_provenance(session, observation)
        outcome_repository = OutcomeRepository(session)
        stored_first = outcome_repository.append_observation(first)
        accepted_first = outcome_repository.accept_outcome(
            stored_first.observation_id,
            market_ticker="KXTEST",
            accepted_at=accepted_at,
        )
        assert outcome_repository.append_observation(first) == stored_first
        assert (
            outcome_repository.accept_outcome(
                stored_first.observation_id,
                market_ticker="KXTEST",
                accepted_at=accepted_at + timedelta(minutes=1),
            )
            == accepted_first
        )
        stored_duplicate = outcome_repository.append_observation(duplicate)
        assert (
            outcome_repository.accept_outcome(
                stored_duplicate.observation_id,
                market_ticker="KXTEST",
                accepted_at=accepted_at,
            )
            == accepted_first
        )
        stored_conflicting = outcome_repository.append_observation(conflicting)
        with pytest.raises(OutcomeConflictError, match="refusing conflicting outcome"):
            outcome_repository.accept_outcome(
                stored_conflicting.observation_id,
                market_ticker="KXTEST",
                accepted_at=accepted_at,
            )

    with session_scope(factory) as session:
        stored = session.get(OutcomeRow, "KXTEST")

    assert stored is not None
    assert bool(stored.outcome) is True
    assert stored.accepted_observation_id == first.observation_id
    assert stored.settlement_payload == {}


def test_inspection_filters_before_paginating() -> None:
    factory = _session_factory()
    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    observation = _accepted_outcome_observation(
        observation_id="target-outcome-observation",
        operation_id="target-outcome-sync",
        market_ticker="KXTARGET",
        resolved_at=base_time,
        outcome=False,
        artifact_hash="4" * 64,
    )

    with session_scope(factory) as session:
        session.add_all(
            (
                _market("KXTARGET", "Target question"),
                _market("KXDECOY", "Different question"),
                _run("target-run", "KXTARGET", RunStatus.COMPLETED, base_time),
                _run(
                    "decoy-run-1",
                    "KXDECOY",
                    RunStatus.COMPLETED,
                    base_time + timedelta(minutes=1),
                ),
                _run(
                    "decoy-run-2",
                    "KXDECOY",
                    RunStatus.FAILED,
                    base_time + timedelta(minutes=2),
                ),
            )
        )
        _seed_outcome_provenance(session, observation)
        outcome_repository = OutcomeRepository(session)
        stored = outcome_repository.append_observation(observation)
        outcome_repository.accept_outcome(
            stored.observation_id,
            market_ticker="KXTARGET",
            accepted_at=base_time + timedelta(hours=2),
        )

    with session_scope(factory) as session:
        inspection_repository = InspectionRepository(session)
        matching = inspection_repository.list_runs(limit=1, query="Target question")
        failed = inspection_repository.list_runs(statuses=(RunStatus.FAILED,))
        resolved = inspection_repository.list_runs(outcome_available=True)
        second_page = inspection_repository.list_runs(limit=1, offset=1)
        matching_total = inspection_repository.count_runs(query="Target question")
        resolved_total = inspection_repository.count_runs(outcome_available=True)
        attention = inspection_repository.list_runs(attention_only=True)

    assert [run["id"] for run in matching] == ["target-run"]
    assert [run["id"] for run in failed] == ["decoy-run-2"]
    assert [run["id"] for run in resolved] == ["target-run"]
    assert [run["id"] for run in second_page] == ["decoy-run-1"]
    assert matching_total == 1
    assert resolved_total == 1
    assert {run["id"] for run in attention} == {
        "target-run",
        "decoy-run-1",
        "decoy-run-2",
    }


def test_attention_filter_preserves_data_confidence_flags() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)
    run_ids = ("healthy-run", "evidence-gap", "unexplained-no-edge")

    with session_scope(factory) as session:
        session.add(_market("KXTEST", "Confidence question"))
        session.add_all(
            _run(run_id, "KXTEST", RunStatus.COMPLETED, created_at)
            for run_id in run_ids
        )
        session.flush()
        session.add_all(_final_aggregation(run_id) for run_id in run_ids)
        session.add(_recommendation("healthy-run", RecommendationAction.BUY_YES))
        session.add(_recommendation("evidence-gap", RecommendationAction.BUY_YES))
        session.add(
            _recommendation("unexplained-no-edge", RecommendationAction.NO_EDGE)
        )
        session.add(
            ResearchTaskRow(
                run_id="evidence-gap",
                id="task-without-evidence",
                question="What evidence is available?",
                tool_policy={},
                status=ResearchTaskStatus.COMPLETED.value,
                coverage_json={"status": "complete"},
                result_artifact_hash=None,
            )
        )

    with session_scope(factory) as session:
        repository = InspectionRepository(session)
        attention = repository.list_runs(attention_only=True)
        total = repository.count_runs(attention_only=True)

    assert {run["id"] for run in attention} == {
        "evidence-gap",
        "unexplained-no-edge",
    }
    assert total == 2


def _session_factory() -> sessionmaker[Session]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    return create_session_factory(engine)


def _market(ticker: str, title: str) -> MarketRow:
    return MarketRow(
        ticker=ticker,
        event_ticker=None,
        title=title,
        rules="Resolves from the official source.",
        settlement_sources=["Official source"],
        category="test",
        close_time=None,
        expected_expiration_time=None,
    )


def _accepted_outcome_observation(
    *,
    observation_id: str,
    operation_id: str,
    market_ticker: str,
    resolved_at: datetime,
    outcome: bool,
    artifact_hash: str,
) -> OutcomeObservationInput:
    attempted_at = resolved_at + timedelta(hours=1)
    return OutcomeObservationInput(
        observation_id=observation_id,
        operation_id=operation_id,
        market_ticker=market_ticker,
        payload_ticker=market_ticker,
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=OutcomeEndpointTier.HISTORICAL,
        attempted_at=attempted_at,
        fetched_at=attempted_at + timedelta(minutes=1),
        http_status=200,
        fetch_status=OutcomeFetchStatus.FETCHED,
        provider_status="finalized",
        observed_outcome=outcome,
        provider_resolved_at=resolved_at,
        payload_artifact_hash=artifact_hash,
        disposition=OutcomeDisposition.ACCEPTED,
        issue=None,
    )


def _seed_outcome_provenance(
    session: Session,
    observation: OutcomeObservationInput,
) -> None:
    assert observation.payload_artifact_hash is not None
    session.add(
        ArtifactRow(
            sha256=observation.payload_artifact_hash,
            content_type="application/json",
            byte_count=2,
            created_at=observation.attempted_at,
        )
    )
    OperationRepository(session).submit(
        operation_id=observation.operation_id,
        kind=OperationKind.OUTCOME_SYNC,
        idempotency_key=f"outcome-observation:{observation.observation_id}",
        request={"market_ticker": observation.market_ticker},
        created_at=observation.attempted_at,
    )


def _run(
    run_id: str,
    ticker: str,
    status: RunStatus,
    created_at: datetime,
) -> ForecastRunRow:
    return ForecastRunRow(
        id=run_id,
        requested_market=ticker,
        market_ticker=ticker,
        status=status.value,
        config_hash="c" * 64,
        created_at=created_at,
        completed_at=created_at if status is not RunStatus.RUNNING else None,
        error_type="TestFailure" if status is RunStatus.FAILED else None,
        error_message="failed for test" if status is RunStatus.FAILED else None,
    )


def _final_aggregation(run_id: str) -> AggregationRow:
    return AggregationRow(
        run_id=run_id,
        phase=ForecastPhase.MARKET_AWARE.value,
        method="weighted_log_odds",
        probability=0.55,
        interval_lower=0.45,
        interval_upper=0.65,
        weights={},
        diagnostics={},
    )


def _recommendation(
    run_id: str,
    action: RecommendationAction,
) -> RecommendationRow:
    return RecommendationRow(
        run_id=run_id,
        action=action.value,
        executable_price=0.5 if action is not RecommendationAction.NO_EDGE else None,
        expected_edge=0.05,
        conservative_edge=0.03,
        diagnostics={},
    )
