from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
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
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AggregationRow,
    ForecastRunRow,
    MarketRow,
    OperationEventKind,
    OperationEventRow,
    OperationKind,
    OperationRow,
    OperationStatus,
    OutcomeRow,
    RecommendationRow,
    ResearchTaskRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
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
        succeeded_rows = repository.list_operations(statuses=(OperationStatus.SUCCEEDED,))
        assert [operation.operation_id for operation in succeeded_rows] == ["operation-1"]
        assert (
            repository.count_operations(
                statuses=(OperationStatus.SUCCEEDED,),
                kinds=(OperationKind.FORECAST,),
            )
            == 1
        )
        assert (
            repository.count_operations(
                statuses=(OperationStatus.FAILED,),
            )
            == 0
        )
        assert (
            repository.count_operations(
                kinds=(OperationKind.REPLAY,),
            )
            == 0
        )
        assert (
            repository.count_operations(
                created_at_or_before=started_at - timedelta(microseconds=1),
            )
            == 0
        )
        with pytest.raises(OperationStateError, match="expected cancel_requested, running"):
            repository.mark_failed(
                "operation-1",
                error_type="LateFailure",
                error_message="terminal operations are immutable",
            )


def test_operation_listing_replays_status_at_its_snapshot() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)
    snapshot_at = created_at + timedelta(seconds=2)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="snapshot-status",
            kind=OperationKind.REPLAY,
            idempotency_key="snapshot-status-key",
            request={"catalog_id": "snapshot"},
            created_at=created_at,
        )
        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=1))
        assert claimed is not None
        repository.mark_failed(
            claimed.operation_id,
            error_type="LaterFailure",
            error_message="failed after the listing snapshot",
            failed_at=created_at + timedelta(seconds=3),
        )

        historical = repository.list_operations(
            statuses=(OperationStatus.RUNNING,),
            created_at_or_before=snapshot_at,
        )
        historical_failed = repository.count_operations(
            statuses=(OperationStatus.FAILED,),
            created_at_or_before=snapshot_at,
        )
        current = repository.list_operations(statuses=(OperationStatus.FAILED,))

    assert [record.operation_id for record in historical] == ["snapshot-status"]
    assert historical[0].status is OperationStatus.RUNNING
    assert historical[0].completed_at is None
    assert historical_failed == 0
    assert [record.operation_id for record in current] == ["snapshot-status"]


def test_operation_event_timestamps_cannot_move_backwards() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with (
        pytest.raises(OperationStateError, match="timestamp precedes"),
        session_scope(factory) as session,
    ):
        repository = OperationRepository(session)
        repository.submit(
            operation_id="backdated-event",
            kind=OperationKind.REPLAY,
            idempotency_key="backdated-event-key",
            request={"catalog_id": "snapshot"},
            created_at=created_at,
        )
        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=2))
        assert claimed is not None
        repository.mark_failed(
            claimed.operation_id,
            error_type="BackdatedFailure",
            error_message="must not predate the running event",
            failed_at=created_at + timedelta(seconds=1),
        )


def test_operation_events_are_hash_chained_and_append_only() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="event-chain",
            kind=OperationKind.REPLAY,
            idempotency_key="event-chain-key",
            request={"catalog_id": "dataset"},
            created_at=created_at,
        )
        repository.claim_next(started_at=created_at + timedelta(seconds=1))
        events = repository.list_events("event-chain")

    assert len(events) == 2
    assert events[0].previous_hash is None
    assert events[1].previous_hash == events[0].event_hash
    assert all(len(event.event_hash) == 64 for event in events)

    with factory() as session:
        first = session.get(OperationEventRow, ("event-chain", 1))
        assert first is not None
        first.payload = {"tampered": True}
        with pytest.raises(DatabaseError, match="append-only"):
            session.flush()
        session.rollback()

    with factory() as session:
        first = session.get(OperationEventRow, ("event-chain", 1))
        assert first is not None
        session.delete(first)
        with pytest.raises(DatabaseError, match="append-only"):
            session.flush()
        session.rollback()


def test_operation_event_reads_reject_an_invalid_chain_extension() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="invalid-event-chain",
            kind=OperationKind.REPLAY,
            idempotency_key="invalid-event-chain-key",
            request={"catalog_id": "dataset"},
            created_at=created_at,
        )
        first = repository.list_events("invalid-event-chain")[0]
        session.add(
            OperationEventRow(
                operation_id="invalid-event-chain",
                sequence=2,
                event_kind=OperationEventKind.STATUS.value,
                operation_status=OperationStatus.RUNNING.value,
                stage_name=None,
                stage_status=None,
                payload={},
                created_at=created_at + timedelta(seconds=1),
                previous_hash=first.event_hash,
                event_hash="0" * 64,
            )
        )
        session.flush()

        with pytest.raises(OperationStateError, match="event 2 failed"):
            repository.list_events("invalid-event-chain")


def test_claim_terminalizes_a_tampered_request_before_selecting_valid_work() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="tampered-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="tampered-operation-key",
            request={"market": "KXORIGINAL"},
            created_at=created_at,
        )
        repository.submit(
            operation_id="valid-operation",
            kind=OperationKind.REPLAY,
            idempotency_key="valid-operation-key",
            request={"catalog_id": "example"},
            created_at=created_at + timedelta(seconds=1),
        )
        row = session.get(OperationRow, "tampered-operation")
        assert row is not None
        row.request_payload = {"market": "KXTAMPERED"}

        with pytest.raises(OperationStateError, match="stored integrity check"):
            repository.get("tampered-operation")
        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=2))
        failed = repository.get("tampered-operation")
        with pytest.raises(OperationStateError, match="cannot be retried"):
            repository.retry_terminal(
                "tampered-operation",
                new_operation_id="laundered-operation",
                idempotency_key="laundered-operation-key",
                request={"market": "KXCLEAN"},
            )

    assert claimed is not None
    assert claimed.operation_id == "valid-operation"
    assert claimed.status is OperationStatus.RUNNING
    assert failed is not None
    assert failed.status is OperationStatus.FAILED
    assert failed.error_type == "OperationIntegrityError"
    assert failed.request == {}
    assert failed.error_message == (
        "Stored operation request failed its integrity check and was not executed."
    )


def test_claim_quarantines_result_state_on_nonterminal_operations() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="poisoned-running",
            kind=OperationKind.REPLAY,
            idempotency_key="poisoned-running-key",
            request={"catalog_id": "first"},
            created_at=created_at,
        )
        running = repository.claim_next(started_at=created_at + timedelta(seconds=1))
        assert running is not None
        repository.submit(
            operation_id="valid-after-poison",
            kind=OperationKind.REPLAY,
            idempotency_key="valid-after-poison-key",
            request={"catalog_id": "second"},
            created_at=created_at + timedelta(seconds=2),
        )
        running_row = session.get(OperationRow, "poisoned-running")
        assert running_row is not None
        running_row.result_payload = {"untrusted": True}
        running_row.result_hash = sha256_json({"untrusted": True})

        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=3))
        poisoned = repository.get("poisoned-running")

    assert claimed is not None
    assert claimed.operation_id == "valid-after-poison"
    assert poisoned is not None
    assert poisoned.status is OperationStatus.FAILED
    assert poisoned.error_type == "OperationIntegrityError"
    assert poisoned.result is None


def test_reconcile_quarantines_nonterminal_result_payloads() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="poisoned-at-restart",
            kind=OperationKind.REPLAY,
            idempotency_key="poisoned-at-restart-key",
            request={"catalog_id": "dataset"},
        )
        row = session.get(OperationRow, "poisoned-at-restart")
        assert row is not None
        row.result_payload = {"forged": "receipt"}
        row.result_hash = "f" * 64

        reconciled = repository.reconcile_interrupted()
        stored = repository.get("poisoned-at-restart")

    assert len(reconciled) == 1
    assert reconciled[0].status is OperationStatus.FAILED
    assert reconciled[0].result is None
    assert stored is not None
    assert stored.error_type == "OperationIntegrityError"


def test_restart_reconciliation_quarantines_a_tampered_request() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="tampered-at-restart",
            kind=OperationKind.REPLAY,
            idempotency_key="tampered-at-restart-key",
            request={"catalog_id": "original"},
        )
        row = session.get(OperationRow, "tampered-at-restart")
        assert row is not None
        row.request_payload = {"catalog_id": "substituted"}
        reconciled = repository.reconcile_interrupted()
        stored = repository.get("tampered-at-restart")

    assert len(reconciled) == 1
    assert reconciled[0].status is OperationStatus.FAILED
    assert reconciled[0].error_type == "OperationIntegrityError"
    assert stored is not None
    assert stored.status is OperationStatus.FAILED


def test_operation_repository_rejects_a_tampered_terminal_result() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="tampered-result",
            kind=OperationKind.REPLAY,
            idempotency_key="tampered-result-key",
            request={"catalog_id": "dataset"},
        )
        repository.claim_next()
        repository.mark_succeeded(
            "tampered-result",
            result={"scored_records": 1},
        )
        row = session.get(OperationRow, "tampered-result")
        assert row is not None
        row.result_payload = {"scored_records": 999_999}

        with pytest.raises(OperationStateError, match="result failed"):
            repository.get("tampered-result")


def test_restart_quarantines_terminal_corruption_without_poisoning_history() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="tampered-terminal-history",
            kind=OperationKind.REPLAY,
            idempotency_key="tampered-terminal-history-key",
            request={"catalog_id": "dataset"},
        )
        repository.claim_next()
        repository.mark_succeeded(
            "tampered-terminal-history",
            result={"scored_records": 1},
        )
        row = session.get(OperationRow, "tampered-terminal-history")
        assert row is not None
        row.result_payload = {"scored_records": 999_999}

        reconciled = repository.reconcile_interrupted()
        stored = repository.get("tampered-terminal-history")
        history = repository.list_operations()

    assert len(reconciled) == 1
    assert stored is not None
    assert stored.status is OperationStatus.FAILED
    assert stored.error_type == "OperationIntegrityError"
    assert stored.result is None
    assert history == (stored,)


@pytest.mark.parametrize(
    "projection_field",
    (
        "kind",
        "idempotency_key",
        "request_hash",
        "result_hash",
        "status",
        "run_id",
        "current_stage",
        "created_at",
        "started_at",
        "completed_at",
        "cancel_requested_at",
        "error_type",
        "error_message",
        "acknowledged_at",
        "retry_of_operation_id",
    ),
)
def test_operation_reads_reject_projection_drift(projection_field: str) -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="projection-run",
            requested_market="KXTEST",
            config_hash="c" * 64,
            started_at=created_at,
        )
        repository = OperationRepository(session)
        repository.submit(
            operation_id="projection-source",
            kind=OperationKind.FORECAST,
            idempotency_key="projection-source-key",
            request={"market": "KXTEST"},
            created_at=created_at,
        )
        repository.claim_next(started_at=created_at + timedelta(seconds=1))
        repository.mark_failed(
            "projection-source",
            error_type="SourceFailure",
            error_message="retry this attempt",
            failed_at=created_at + timedelta(seconds=2),
        )
        repository.retry_terminal(
            "projection-source",
            new_operation_id="projection-target",
            idempotency_key="projection-target-key",
            created_at=created_at + timedelta(seconds=3),
        )
        repository.claim_next(started_at=created_at + timedelta(seconds=4))
        repository.link_run(
            "projection-target",
            "projection-run",
            linked_at=created_at + timedelta(seconds=5),
        )
        repository.record_stage(
            "projection-target",
            stage_name="research",
            status=StageStatus.COMPLETED,
            created_at=created_at + timedelta(seconds=6),
        )
        repository.request_cancellation(
            "projection-target",
            requested_at=created_at + timedelta(seconds=7),
        )
        repository.mark_failed(
            "projection-target",
            error_type="ProviderFailure",
            error_message="provider receipt was incomplete",
            result={"provider_calls": 2},
            failed_at=created_at + timedelta(seconds=8),
        )
        repository.acknowledge_terminal(
            "projection-target",
            acknowledged_at=created_at + timedelta(seconds=9),
        )

        row = session.get(OperationRow, "projection-target")
        assert row is not None
        if projection_field == "kind":
            row.kind = OperationKind.REPLAY.value
        elif projection_field == "idempotency_key":
            row.idempotency_key = "forged-idempotency-key"
        elif projection_field == "request_hash":
            row.request_payload = {"market": "KXFORGED"}
            row.request_hash = sha256_json({"market": "KXFORGED"})
        elif projection_field == "result_hash":
            row.result_payload = {"provider_calls": 999}
            row.result_hash = sha256_json({"provider_calls": 999})
        elif projection_field == "status":
            row.status = OperationStatus.SUCCEEDED.value
        elif projection_field == "run_id":
            row.run_id = None
        elif projection_field == "current_stage":
            row.current_stage = "forged_stage"
        elif projection_field == "created_at":
            row.created_at += timedelta(days=1)
        elif projection_field == "started_at":
            assert row.started_at is not None
            row.started_at += timedelta(days=1)
        elif projection_field == "completed_at":
            assert row.completed_at is not None
            row.completed_at += timedelta(days=1)
        elif projection_field == "cancel_requested_at":
            assert row.cancel_requested_at is not None
            row.cancel_requested_at += timedelta(days=1)
        elif projection_field == "error_type":
            row.error_type = "ForgedFailure"
        elif projection_field == "error_message":
            row.error_message = "forged failure details"
        elif projection_field == "acknowledged_at":
            assert row.acknowledged_at is not None
            row.acknowledged_at += timedelta(days=1)
        elif projection_field == "retry_of_operation_id":
            row.retry_of_operation_id = None
        else:
            raise AssertionError(f"unhandled projection field: {projection_field}")

        with pytest.raises(OperationStateError, match="projection disagrees"):
            repository.get("projection-target")


def test_restart_quarantines_a_forged_terminal_projection() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)
    restarted_at = created_at + timedelta(minutes=1)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="forged-terminal",
            kind=OperationKind.REPLAY,
            idempotency_key="forged-terminal-key",
            request={"catalog_id": "dataset"},
            created_at=created_at,
        )
        original_event = repository.list_events("forged-terminal")[0]
        row = session.get(OperationRow, "forged-terminal")
        assert row is not None
        row.status = OperationStatus.SUCCEEDED.value
        row.completed_at = created_at + timedelta(seconds=1)

        reconciled = repository.reconcile_interrupted(interrupted_at=restarted_at)
        stored = repository.get("forged-terminal")
        events = repository.list_events("forged-terminal")

    assert [operation.operation_id for operation in reconciled] == ["forged-terminal"]
    assert stored is not None
    assert stored.status is OperationStatus.FAILED
    assert stored.error_type == "OperationIntegrityError"
    assert stored.completed_at == restarted_at
    assert events[0] == original_event
    assert events[-1].previous_hash == original_event.event_hash
    assert events[-1].payload["action"] == "integrity_quarantine"


def test_claim_quarantines_forged_terminal_rows_before_selecting_work() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="hidden-forgery",
            kind=OperationKind.REPLAY,
            idempotency_key="hidden-forgery-key",
            request={"catalog_id": "forged"},
            created_at=created_at,
        )
        repository.submit(
            operation_id="claimable-work",
            kind=OperationKind.REPLAY,
            idempotency_key="claimable-work-key",
            request={"catalog_id": "valid"},
            created_at=created_at + timedelta(seconds=1),
        )
        row = session.get(OperationRow, "hidden-forgery")
        assert row is not None
        row.status = OperationStatus.SUCCEEDED.value
        row.completed_at = created_at + timedelta(milliseconds=500)

        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=2))
        quarantined = repository.get("hidden-forgery")

    assert claimed is not None
    assert claimed.operation_id == "claimable-work"
    assert quarantined is not None
    assert quarantined.status is OperationStatus.FAILED
    assert quarantined.error_type == "OperationIntegrityError"


def test_run_linkage_is_event_bound_and_cannot_be_added_after_completion() -> None:
    factory = _session_factory()
    created_at = datetime(2026, 1, 2, tzinfo=UTC)

    with session_scope(factory) as session:
        run_repository = ForecastRunRepository(session)
        run_repository.start_run(
            run_id="linked-run",
            requested_market="KXTEST",
            config_hash="c" * 64,
            started_at=created_at,
        )
        run_repository.start_run(
            run_id="late-run",
            requested_market="KXLATE",
            config_hash="d" * 64,
            started_at=created_at,
        )
        repository = OperationRepository(session)
        repository.submit(
            operation_id="linked-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="linked-operation-key",
            request={"market": "KXTEST"},
            created_at=created_at,
        )
        repository.claim_next(started_at=created_at + timedelta(seconds=1))
        linked = repository.link_run(
            "linked-operation",
            "linked-run",
            linked_at=created_at + timedelta(seconds=2),
        )
        link_event = repository.list_events("linked-operation")[-1]
        repository.mark_failed(
            "linked-operation",
            error_type="ExpectedFailure",
            error_message="finish the linked operation",
            failed_at=created_at + timedelta(seconds=3),
        )
        assert repository.link_run("linked-operation", "linked-run") == repository.get(
            "linked-operation"
        )

        repository.submit(
            operation_id="completed-without-run",
            kind=OperationKind.REPLAY,
            idempotency_key="completed-without-run-key",
            request={"catalog_id": "dataset"},
            created_at=created_at + timedelta(seconds=4),
        )
        repository.claim_next(started_at=created_at + timedelta(seconds=5))
        repository.mark_succeeded(
            "completed-without-run",
            completed_at=created_at + timedelta(seconds=6),
        )
        with pytest.raises(OperationStateError, match="cannot link a run while succeeded"):
            repository.link_run("completed-without-run", "late-run")

    assert linked.run_id == "linked-run"
    assert link_event.payload == {"action": "run_linked", "run_id": "linked-run"}


def test_submit_time_run_linkage_is_bound_by_the_initial_snapshot() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="submit-time-run",
            requested_market="KXTEST",
            config_hash="c" * 64,
            started_at=datetime(2026, 1, 2, tzinfo=UTC),
        )
        repository = OperationRepository(session)
        repository.submit(
            operation_id="submit-time-link",
            kind=OperationKind.FORECAST,
            idempotency_key="submit-time-link-key",
            request={"market": "KXTEST"},
            run_id="submit-time-run",
        )
        row = session.get(OperationRow, "submit-time-link")
        assert row is not None
        row.run_id = None

        with pytest.raises(OperationStateError, match="projection disagrees"):
            repository.get("submit-time-link")


def test_retry_marker_rejects_a_missing_successor() -> None:
    factory = _session_factory()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="retry-source",
            kind=OperationKind.REPLAY,
            idempotency_key="retry-source-key",
            request={"catalog_id": "dataset"},
        )
        repository.claim_next()
        repository.mark_failed(
            "retry-source",
            error_type="RetryableFailure",
            error_message="retry this operation",
        )
        repository.retry_terminal(
            "retry-source",
            new_operation_id="deleted-successor",
            idempotency_key="deleted-successor-key",
        )

    with session_scope(factory) as session:
        session.execute(text("DROP TRIGGER trg_operation_events_no_delete"))
        session.execute(
            text("DELETE FROM operation_events WHERE operation_id = :operation_id"),
            {"operation_id": "deleted-successor"},
        )
        session.execute(
            text("DELETE FROM operations WHERE id = :operation_id"),
            {"operation_id": "deleted-successor"},
        )
        repository = OperationRepository(session)

        with pytest.raises(OperationStateError, match="projection disagrees"):
            repository.get("retry-source")
        reconciled = repository.reconcile_interrupted()
        quarantined = repository.get("retry-source")
        with pytest.raises(OperationStateError, match="cannot be retried"):
            repository.retry_terminal(
                "retry-source",
                new_operation_id="branching-successor",
                idempotency_key="branching-successor-key",
            )

    assert [operation.operation_id for operation in reconciled] == ["retry-source"]
    assert quarantined is not None
    assert quarantined.error_type == "OperationIntegrityError"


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


def test_cancelled_operation_preserves_an_event_bound_usage_receipt() -> None:
    factory = _session_factory()
    receipt: dict[str, JsonValue] = {
        "provider_calls": 2,
        "provider_usage_complete": False,
    }

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="cancelled-with-receipt",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="cancelled-with-receipt-key",
            request={"experiment": "paid-provider"},
        )
        repository.claim_next()
        repository.request_cancellation("cancelled-with-receipt")
        cancelled = repository.mark_cancelled(
            "cancelled-with-receipt",
            result=receipt,
        )
        terminal_event = repository.list_events("cancelled-with-receipt")[-1]

    assert cancelled.status is OperationStatus.CANCELLED
    assert cancelled.result == receipt
    assert terminal_event.payload["result_hash"] == sha256_json(receipt)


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
            created_at=failed_at - timedelta(minutes=2),
        )
        with pytest.raises(OperationStateError, match="must be terminal"):
            repository.acknowledge_terminal("failed-operation")
        with pytest.raises(OperationStateError, match="must be terminal"):
            repository.retry_terminal(
                "failed-operation",
                new_operation_id="premature-retry",
                idempotency_key="forecast-premature-key",
            )
        repository.claim_next(started_at=failed_at - timedelta(minutes=1))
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
    assert source_detail.events[-1].payload["retried_by_operation_id"] == ("retry-operation")
    assert retry_detail is not None
    assert retry_detail.lineage.root_operation_id == "failed-operation"
    assert retry_detail.lineage.attempt == 2
    assert retry_detail.lineage.retry_of_operation_id == "failed-operation"
    assert retry_detail.lineage.retried_by_operation_id is None
    assert [event.sequence for event in retry_detail.events] == [1]
    retry_snapshot = retry_detail.events[0].payload
    assert retry_snapshot["action"] == "projection_snapshot"
    retry_projection = retry_snapshot["projection"]
    assert isinstance(retry_projection, dict)
    assert retry_projection["retry_of_operation_id"] == "failed-operation"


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
            created_at=interrupted_at - timedelta(seconds=45),
        )
        repository.claim_next(started_at=interrupted_at - timedelta(seconds=30))
        repository.submit(
            operation_id="queued-operation",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="outcomes:queued",
            request={},
            created_at=interrupted_at - timedelta(seconds=15),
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
    assert all(operation.status is OperationStatus.INTERRUPTED for operation in reconciled)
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
            created_at=failed_at - timedelta(seconds=45),
        )
        repository.claim_next(started_at=failed_at - timedelta(seconds=30))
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


def test_outcomes_are_idempotent_but_conflicts_are_rejected(tmp_path: Path) -> None:
    factory = _session_factory()
    blob_store = BlobStore(tmp_path / "blobs")
    resolved_at = datetime(2026, 1, 2, tzinfo=UTC)
    first = _accepted_outcome_observation(
        blob_store=blob_store,
        observation_id="outcome-observation-first",
        operation_id="outcome-sync-first",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=True,
    )
    duplicate = _accepted_outcome_observation(
        blob_store=blob_store,
        observation_id="outcome-observation-duplicate",
        operation_id="outcome-sync-duplicate",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=True,
    )
    conflicting = _accepted_outcome_observation(
        blob_store=blob_store,
        observation_id="outcome-observation-conflict",
        operation_id="outcome-sync-conflict",
        market_ticker="KXTEST",
        resolved_at=resolved_at,
        outcome=False,
    )
    accepted_at = resolved_at + timedelta(hours=2)

    with session_scope(factory) as session:
        session.add(_market("KXTEST", "Target market"))
        for observation in (first, duplicate, conflicting):
            _seed_outcome_provenance(session, observation, blob_store)
        outcome_repository = OutcomeRepository(session, blob_store)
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


def test_inspection_filters_before_paginating(tmp_path: Path) -> None:
    factory = _session_factory()
    blob_store = BlobStore(tmp_path / "blobs")
    base_time = datetime(2026, 1, 2, tzinfo=UTC)
    observation = _accepted_outcome_observation(
        blob_store=blob_store,
        observation_id="target-outcome-observation",
        operation_id="target-outcome-sync",
        market_ticker="KXTARGET",
        resolved_at=base_time,
        outcome=False,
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
        _seed_outcome_provenance(session, observation, blob_store)
        outcome_repository = OutcomeRepository(session, blob_store)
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
        runs = tuple(_run(run_id, "KXTEST", RunStatus.RUNNING, created_at) for run_id in run_ids)
        session.add_all(runs)
        session.flush()
        session.add_all(_final_aggregation(run_id) for run_id in run_ids)
        session.add(_recommendation("healthy-run", RecommendationAction.BUY_YES))
        session.add(_recommendation("evidence-gap", RecommendationAction.BUY_YES))
        session.add(_recommendation("unexplained-no-edge", RecommendationAction.NO_EDGE))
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
        session.flush()
        for run in runs:
            run.status = RunStatus.COMPLETED.value
            run.completed_at = created_at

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
    blob_store: BlobStore,
    observation_id: str,
    operation_id: str,
    market_ticker: str,
    resolved_at: datetime,
    outcome: bool,
) -> OutcomeObservationInput:
    attempted_at = resolved_at + timedelta(hours=1)
    raw_payload: dict[str, JsonValue] = {
        "market": {
            "ticker": market_ticker,
            "status": "finalized",
            "result": "yes" if outcome else "no",
            "settlement_ts": resolved_at.isoformat(),
        }
    }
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
        payload_artifact_hash=blob_store.put_json(raw_payload),
        disposition=OutcomeDisposition.ACCEPTED,
        issue=None,
    )


def _seed_outcome_provenance(
    session: Session,
    observation: OutcomeObservationInput,
    blob_store: BlobStore,
) -> None:
    assert observation.payload_artifact_hash is not None
    ArtifactRepository(session, blob_store).register_blob(
        observation.payload_artifact_hash,
        content_type="application/json",
        created_at=observation.attempted_at,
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
