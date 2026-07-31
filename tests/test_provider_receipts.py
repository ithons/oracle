from __future__ import annotations

from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier, Lock
from typing import cast

import pytest
from pydantic import ValidationError
from sqlalchemy import Table, create_engine, func, inspect, select, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection, RowMapping
from sqlalchemy.exc import DatabaseError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    AuthorizationBreachStatus,
    ProviderAttemptDescriptor,
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptRecord,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderFinishReason,
    ProviderName,
    ProviderObservedUsage,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderStartMetadata,
    RedactedProviderTerminalMetadata,
    build_crash_recovery_receipt,
    build_firecrawl_zero_dispatch_cancellation_receipt,
    provider_attempt_start_hash,
    validate_provider_receipt_for_start,
)
from oracle.persistence.migrations import (
    SchemaMigrationError,
    provider_journal_sqlite_trigger_definitions,
)
from oracle.persistence.models import (
    ForecastRunRow,
    OperationKind,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
)
from oracle.persistence.provider_receipts import (
    FatalProviderJournalError,
    ProviderAttemptReceiptRepository,
    ProviderPaidWorkAuthorizationError,
    ProviderReceiptConflictError,
    ProviderReceiptIntegrityError,
    ProviderReceiptStorageError,
    get_or_reserve_provider_attempt,
    reserve_provider_start_for_paid_work,
    validate_provider_receipt_mapping,
    validate_provider_start_mapping,
)
from oracle.persistence.repositories import ForecastRunRepository, OperationRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)

_BASE_TIME = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


def test_start_reservation_and_terminal_append_are_idempotent() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("provider-key-that-must-not-be-stored")
    _authorize_start(factory, start)
    terminal = _vertex_terminal(start)

    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        first = repository.reserve_start(start)
        second = repository.reserve_start(start)

        assert first.created
        assert not second.created
        assert repository.list_open_starts() == (start,)

        terminal_first = repository.append_terminal(terminal)
        terminal_second = repository.append_terminal(terminal)

        assert terminal_first.created
        assert not terminal_second.created
        assert repository.list_open_starts() == ()
        assert repository.get_record(start.identity.attempt_id) == ProviderAttemptRecord(
            start=start,
            receipt=terminal,
        )
        assert session.scalar(select(func.count()).select_from(ProviderAttemptRow)) == 1
        assert (
            session.scalar(select(func.count()).select_from(ProviderAttemptReceiptRow))
            == 1
        )

        start_mapping = session.execute(
            select(ProviderAttemptRow.__table__)
        ).mappings().one()
        stored_start = validate_provider_start_mapping(_string_mapping(start_mapping))
        terminal_mapping = session.execute(
            select(ProviderAttemptReceiptRow.__table__)
        ).mappings().one()
        assert stored_start == start
        assert (
            validate_provider_receipt_mapping(
                _string_mapping(terminal_mapping),
                start=stored_start,
            )
            == terminal
        )

    with engine.connect() as connection:
        database_text = repr(
            connection.execute(select(ProviderAttemptRow.__table__)).one()
        )
    assert "provider-key-that-must-not-be-stored" not in database_text


def test_paid_work_authorization_is_returned_only_after_commit() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("committed-paid-work")
    _authorize_start(factory, start)

    authorization = reserve_provider_start_for_paid_work(factory, start)
    duplicate = reserve_provider_start_for_paid_work(factory, start)

    assert authorization is not None
    assert authorization.start == start
    assert duplicate is None


def test_descriptor_reservation_stamps_only_the_created_attempt() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    template = _vertex_start("descriptor-timestamp")
    _authorize_start(factory, template)
    descriptor = ProviderAttemptDescriptor.from_start(template)
    reserved_at = _BASE_TIME + timedelta(minutes=1)
    clock_calls = 0

    def clock() -> datetime:
        nonlocal clock_calls
        clock_calls += 1
        return reserved_at

    first = get_or_reserve_provider_attempt(factory, descriptor, clock=clock)
    duplicate = get_or_reserve_provider_attempt(factory, descriptor, clock=clock)

    assert first.authority is not None
    assert first.authority.start == first.start
    assert duplicate.authority is None
    assert duplicate.start == first.start
    assert first.start.authorized_at == reserved_at
    assert first.start.started_at == reserved_at
    assert first.start.recorded_at == reserved_at
    assert clock_calls == 1


def test_duplicate_descriptor_conflict_does_not_gain_authority() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    template = _vertex_start("descriptor-conflict")
    _authorize_start(factory, template)
    descriptor = ProviderAttemptDescriptor.from_start(template)
    assert (
        get_or_reserve_provider_attempt(
            factory,
            descriptor,
            clock=lambda: _BASE_TIME + timedelta(minutes=1),
        ).authority
        is not None
    )

    with pytest.raises(ProviderReceiptConflictError, match="different data"):
        get_or_reserve_provider_attempt(
            factory,
            replace(descriptor, run_id="run_conflicting_descriptor"),
            clock=lambda: pytest.fail("duplicate conflict must not be timestamped"),
        )


def test_all_provider_journal_failures_share_the_fatal_marker() -> None:
    for error_type in (
        ProviderReceiptConflictError,
        ProviderReceiptIntegrityError,
        ProviderReceiptStorageError,
        ProviderPaidWorkAuthorizationError,
    ):
        assert issubclass(error_type, FatalProviderJournalError)


def test_paid_work_requires_a_running_durable_owner_and_run() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    missing_owner = _vertex_start("missing-durable-owner")

    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="owner operation does not exist",
    ):
        reserve_provider_start_for_paid_work(factory, missing_owner)

    cancelled = _vertex_start("cancelled-owner")
    _authorize_start(factory, cancelled)
    with session_scope(factory) as session:
        OperationRepository(session).request_cancellation(
            cancelled.owner_operation_id,
            requested_at=cancelled.recorded_at,
        )
    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="owner operation is not running",
    ):
        reserve_provider_start_for_paid_work(factory, cancelled)

    stopped_run = _vertex_start("stopped-run", offset_seconds=30)
    with session_scope(factory) as session:
        OperationRepository(session).mark_failed(
            cancelled.owner_operation_id,
            error_type="cancelled",
            error_message="cancelled before provider work",
            failed_at=stopped_run.authorized_at,
        )
    _authorize_start(factory, stopped_run)
    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, stopped_run.run_id)
        assert run is not None
        run.status = "failed"
        run.completed_at = stopped_run.recorded_at
    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="forecast run is not running",
    ):
        reserve_provider_start_for_paid_work(factory, stopped_run)


def test_paid_work_requires_the_exact_stored_authorization_envelope() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("exact-operation-envelope")
    _authorize_start(factory, start)
    changed_scope = ProviderAttemptStart.model_validate(
        {
            **start.model_dump(),
            "authorization": {
                **start.authorization.model_dump(),
                "scope_hash": "f" * 64,
            },
        }
    )
    changed_requests = ProviderAttemptStart.model_validate(
        {
            **start.model_dump(),
            "authorization": {
                **start.authorization.model_dump(),
                "request_limit": 2,
            },
        }
    )

    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="confirmed authorization fingerprint",
    ):
        reserve_provider_start_for_paid_work(factory, changed_scope)
    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="Gemini attempt does not match",
    ):
        reserve_provider_start_for_paid_work(factory, changed_requests)


def test_experiment_paid_work_uses_the_authorized_basket_run_link() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    identity = ProviderAttemptIdentity.from_idempotency_key("experiment-run-link")
    operation_id = f"op_{identity.idempotency_key_hash[:40]}"
    market_ticker = "KXEXPERIMENT-26DEC31-T1"
    run_digest = sha256_json(
        {
            "operation_id": operation_id,
            "market_ticker": market_ticker,
        }
    )
    start = ProviderAttemptStart(
        identity=identity,
        owner_operation_id=operation_id,
        run_id=f"run_exp_{run_digest[:48]}",
        provider=ProviderName.VERTEX,
        model=GEMINI_MODEL,
        provider_operation=ProviderOperation.GENERATE_CONTENT,
        authorization=ProviderAuthorization(
            scope_hash=sha256_json({"authorization": "experiment-run-link"}),
            request_limit=3,
        ),
        authorized_at=_BASE_TIME,
        started_at=_BASE_TIME + timedelta(seconds=1),
        recorded_at=_BASE_TIME + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(
            region="global",
            thinking_level="high",
        ),
    )
    request = _authorization_request(start, market_ticker=market_ticker)
    request["tickers"] = [market_ticker]
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id=start.run_id,
            requested_market=market_ticker,
            config_hash="a" * 64,
            started_at=start.authorized_at,
        )
        operations = OperationRepository(session)
        operations.submit(
            operation_id=operation_id,
            kind=OperationKind.EXPERIMENT,
            idempotency_key="authorize-experiment-run-link",
            request=request,
            created_at=start.authorized_at,
        )
        assert operations.claim_next(started_at=start.authorized_at) is not None

    authorization = reserve_provider_start_for_paid_work(factory, start)

    assert authorization is not None
    assert authorization.start == start


def test_low_level_start_reservation_obeys_session_rollback() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("explicit-start-rollback")
    _authorize_start(factory, start)
    session = factory()
    try:
        assert ProviderAttemptReceiptRepository(session).reserve_start(start).created
        session.rollback()
    finally:
        session.close()

    with engine.connect() as connection:
        count = connection.scalar(select(func.count()).select_from(ProviderAttemptRow))
    assert count == 0


def test_rolled_back_start_never_returns_paid_work_authorization() -> None:
    class CommitFailureSession(Session):
        def commit(self) -> None:
            raise RuntimeError("simulated commit failure")

    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    normal_factory = create_session_factory(engine)
    factory = sessionmaker(
        bind=engine,
        class_=CommitFailureSession,
        autoflush=False,
        expire_on_commit=False,
    )
    start = _vertex_start("rolled-back-paid-work")
    _authorize_start(normal_factory, start)

    with pytest.raises(RuntimeError, match="simulated commit failure"):
        reserve_provider_start_for_paid_work(factory, start)

    with engine.connect() as connection:
        count = connection.scalar(select(func.count()).select_from(ProviderAttemptRow))
    assert count == 0


def test_open_start_recovery_appends_honest_crash_range() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _firecrawl_start("open-firecrawl")
    _authorize_start(factory, start)
    with session_scope(factory) as session:
        ProviderAttemptReceiptRepository(session).reserve_start(start)

    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        assert repository.list_open_starts() == (start,)
        assert (
            ProviderAttemptRecord(start=start).authorization_breach_status
            is AuthorizationBreachStatus.POSSIBLE
        )
        crash = build_crash_recovery_receipt(
            start,
            detected_at=start.recorded_at + timedelta(minutes=2),
        )
        appended = repository.append_terminal(crash)

        assert appended.created
        assert repository.list_open_starts() == ()
        assert crash.observed_usage.request_count_min == 0
        assert (
            crash.observed_usage.request_count_max
            == start.authorization.request_limit
        )
        assert crash.observed_usage.firecrawl_unresolved_credits_min == 0
        assert crash.observed_usage.firecrawl_unresolved_credits_max is None
        record = repository.get_record(start.identity.attempt_id)
        assert record is not None
        assert record.authorization_breach_status is AuthorizationBreachStatus.POSSIBLE


def test_conflicting_reservations_do_not_poison_the_session() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("conflicting-start")
    _authorize_start(factory, start)
    changed = ProviderAttemptStart.model_validate(
        {
            **start.model_dump(),
            "recorded_at": start.recorded_at + timedelta(seconds=1),
        }
    )

    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        assert repository.reserve_start(start).created
        with pytest.raises(ProviderReceiptConflictError, match="different data"):
            repository.reserve_start(changed)

        other = _vertex_start(
            "session-remains-usable",
            offset_seconds=30,
            authorization_owner=start,
        )
        assert repository.reserve_start(other).created
        assert session.scalar(select(func.count()).select_from(ProviderAttemptRow)) == 2


def test_terminal_binding_and_conflicts_do_not_poison_the_session() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("conflicting-terminal")
    _authorize_start(factory, start)
    terminal = _vertex_terminal(start)
    changed = ProviderAttemptReceipt.model_validate(
        {
            **terminal.model_dump(),
            "recorded_at": terminal.recorded_at + timedelta(seconds=1),
        }
    )
    wrong_binding = ProviderAttemptReceipt.model_validate(
        {**terminal.model_dump(), "authorization_scope_hash": "f" * 64}
    )

    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        with pytest.raises(ValueError, match="authorization scope"):
            repository.append_terminal(wrong_binding)
        assert repository.append_terminal(terminal).created
        with pytest.raises(ProviderReceiptConflictError, match="different terminal"):
            repository.append_terminal(changed)

        assert session.scalar(select(func.count()).select_from(ProviderAttemptReceiptRow)) == 1


def test_firecrawl_credit_modes_are_exclusive_and_overruns_remain_evidence() -> None:
    start = _firecrawl_start("firecrawl-credit-modes")
    exact_overrun = _firecrawl_terminal(
        start,
        usage_status=ProviderUsageStatus.EXACT,
        reported_credits=3,
        estimated_credits=None,
        unresolved_min=0,
        unresolved_max=0,
    )
    validate_provider_receipt_for_start(start, exact_overrun)
    assert (
        ProviderAttemptRecord(start=start, receipt=exact_overrun).authorization_breach_status
        is AuthorizationBreachStatus.CONFIRMED
    )

    false_exact = _firecrawl_terminal(
        start,
        usage_status=ProviderUsageStatus.EXACT,
        reported_credits=1,
        estimated_credits=1,
        unresolved_min=0,
        unresolved_max=0,
    )
    with pytest.raises(ValueError, match="reported credits only"):
        validate_provider_receipt_for_start(start, false_exact)

    estimated = _firecrawl_terminal(
        start,
        usage_status=ProviderUsageStatus.ESTIMATED,
        reported_credits=None,
        estimated_credits=1,
        unresolved_min=1,
        unresolved_max=1,
    )
    validate_provider_receipt_for_start(start, estimated)
    changed_estimate = estimated.model_copy(
        update={
            "observed_usage": estimated.observed_usage.model_copy(
                update={
                    "firecrawl_estimated_credits": 2,
                    "firecrawl_unresolved_credits_min": 2,
                    "firecrawl_unresolved_credits_max": 2,
                }
            )
        }
    )
    with pytest.raises(ValueError, match="bounded estimate"):
        validate_provider_receipt_for_start(start, changed_estimate)


def test_firecrawl_zero_dispatch_cancellation_is_exact_and_explicit() -> None:
    start = _firecrawl_start("firecrawl-zero-dispatch")
    receipt = build_firecrawl_zero_dispatch_cancellation_receipt(
        start,
        cancelled_at=start.recorded_at + timedelta(seconds=1),
    )

    validate_provider_receipt_for_start(start, receipt)
    assert receipt.terminal_status is ProviderTerminalStatus.CANCELLED
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.request_count_min == 0
    assert receipt.observed_usage.request_count_max == 0
    assert receipt.observed_usage.firecrawl_reported_credits == 0
    assert receipt.observed_usage.firecrawl_unresolved_credits_min == 0
    assert receipt.observed_usage.firecrawl_unresolved_credits_max == 0
    assert (
        ProviderAttemptRecord(start=start, receipt=receipt).authorization_breach_status
        is AuthorizationBreachStatus.NONE
    )


def test_firecrawl_zero_usage_cannot_be_claimed_without_pre_dispatch_evidence() -> None:
    start = _firecrawl_start("firecrawl-false-zero")
    receipt = build_firecrawl_zero_dispatch_cancellation_receipt(
        start,
        cancelled_at=start.recorded_at + timedelta(seconds=1),
    )
    unmarked = receipt.model_copy(
        update={"metadata": RedactedProviderTerminalMetadata()}
    )
    with pytest.raises(ValueError, match="known pre-dispatch cancellation"):
        validate_provider_receipt_for_start(start, unmarked)

    observed_after_dispatch = receipt.model_copy(
        update={
            "observed_usage": receipt.observed_usage.model_copy(
                update={"request_count_min": 1, "request_count_max": 1}
            )
        }
    )
    with pytest.raises(ValueError, match="contradicts observed requests"):
        validate_provider_receipt_for_start(start, observed_after_dispatch)


@pytest.mark.parametrize(
    ("operation", "request_limit", "estimate", "limit"),
    (
        (ProviderOperation.SCRAPE, 2, 1, 1),
        (ProviderOperation.SCRAPE, 1, 0, 0),
        (ProviderOperation.SEARCH, 1, 1, 1),
        (ProviderOperation.SEARCH, 1, 2, 3),
    ),
)
def test_firecrawl_starts_require_exact_one_call_credit_envelopes(
    operation: ProviderOperation,
    request_limit: int,
    estimate: int,
    limit: int,
) -> None:
    valid = _firecrawl_start("strict-firecrawl-envelope", operation=operation)

    with pytest.raises(ValidationError, match="exact one-call credit envelope"):
        ProviderAttemptStart.model_validate(
            {
                **valid.model_dump(),
                "authorization": {
                    **valid.authorization.model_dump(),
                    "request_limit": request_limit,
                    "firecrawl_credit_estimate": estimate,
                    "firecrawl_credit_limit": limit,
                },
            }
        )


def test_vertex_usage_requires_exact_reconciled_provider_counters() -> None:
    start = _vertex_start("vertex-usage-semantics")
    terminal = _vertex_terminal(start)
    with_cache = terminal.model_copy(
        update={
            "observed_usage": terminal.observed_usage.model_copy(
                update={"gemini_cache_tokens": 25}
            )
        }
    )
    validate_provider_receipt_for_start(start, with_cache)

    mismatched_total = terminal.model_copy(
        update={
            "observed_usage": terminal.observed_usage.model_copy(
                update={"gemini_total_tokens": 139}
            )
        }
    )
    with pytest.raises(ValueError, match="total tokens"):
        validate_provider_receipt_for_start(start, mismatched_total)

    estimated = terminal.model_copy(update={"usage_status": ProviderUsageStatus.ESTIMATED})
    with pytest.raises(ValueError, match="cannot be marked estimated"):
        validate_provider_receipt_for_start(start, estimated)

    wrong_model = terminal.model_copy(
        update={
            "metadata": terminal.metadata.model_copy(
                update={"provider_model_version": "unexpected-model"}
            )
        }
    )
    with pytest.raises(ValueError, match="authorized served model"):
        validate_provider_receipt_for_start(start, wrong_model)

    truncated = terminal.model_copy(
        update={
            "metadata": terminal.metadata.model_copy(
                update={"finish_reason": ProviderFinishReason.MAX_TOKENS}
            )
        }
    )
    with pytest.raises(ValueError, match="STOP finish reason"):
        validate_provider_receipt_for_start(start, truncated)


def test_zero_requests_cannot_claim_positive_tokens_or_credits() -> None:
    with pytest.raises(ValidationError, match="positive usage"):
        ProviderObservedUsage(
            request_count_min=0,
            request_count_max=0,
            gemini_prompt_tokens=1,
        )
    with pytest.raises(ValidationError, match="open credit usage"):
        ProviderObservedUsage(
            request_count_min=0,
            request_count_max=0,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=None,
        )


def test_metadata_has_no_free_form_secret_or_payload_fields() -> None:
    with pytest.raises(ValidationError, match="api_key"):
        RedactedProviderStartMetadata.model_validate({"api_key": "fc-secret"})
    with pytest.raises(ValidationError, match="response_payload"):
        RedactedProviderTerminalMetadata.model_validate(
            {"response_payload": {"secret": "value"}}
        )

    metadata = RedactedProviderTerminalMetadata(
        provider_model_version=GEMINI_MODEL,
        provider_response_id_hash=sha256_json({"response_id": "provider-id"}),
        finish_reason=ProviderFinishReason.STOP,
    )
    assert metadata.provider_model_version == GEMINI_MODEL


@pytest.mark.parametrize(
    ("table_name", "operation"),
    (
        ("provider_attempts", "UPDATE"),
        ("provider_attempts", "DELETE"),
        ("provider_attempt_receipts", "UPDATE"),
        ("provider_attempt_receipts", "DELETE"),
    ),
)
def test_provider_journal_rejects_updates_and_deletes(
    table_name: str,
    operation: str,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start(f"immutable-{table_name}-{operation}")
    _authorize_start(factory, start)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(_vertex_terminal(start))

    statement = (
        f"UPDATE {table_name} SET recorded_at = recorded_at"
        if operation == "UPDATE"
        else f"DELETE FROM {table_name}"
    )
    with (
        session_scope(factory) as session,
        pytest.raises(DatabaseError, match="append-only"),
    ):
        session.execute(text(statement))


def test_insert_or_replace_cannot_replace_provider_evidence() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("replace-guard")
    _authorize_start(factory, start)
    terminal = _vertex_terminal(start)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(terminal)

    attempt_table = cast(Table, ProviderAttemptRow.__table__)
    receipt_table = cast(Table, ProviderAttemptReceiptRow.__table__)
    with engine.begin() as connection:
        attempt = dict(connection.execute(select(attempt_table)).mappings().one())
        receipt = dict(connection.execute(select(receipt_table)).mappings().one())

        connection.execute(sqlite_insert(attempt_table).values(**attempt).prefix_with("OR REPLACE"))
        connection.execute(sqlite_insert(receipt_table).values(**receipt).prefix_with("OR REPLACE"))

        changed_attempt = {
            **attempt,
            "recorded_at": start.recorded_at + timedelta(minutes=1),
        }
        with pytest.raises(IntegrityError, match="duplicate differs"):
            connection.execute(
                sqlite_insert(attempt_table)
                .values(**changed_attempt)
                .prefix_with("OR REPLACE")
            )
        changed_receipt = {
            **receipt,
            "recorded_at": terminal.recorded_at + timedelta(minutes=1),
        }
        with pytest.raises(IntegrityError, match="duplicate differs"):
            connection.execute(
                sqlite_insert(receipt_table)
                .values(**changed_receipt)
                .prefix_with("OR REPLACE")
            )

        assert connection.execute(select(attempt_table.c.recorded_at)).scalar_one() == (
            start.recorded_at
        )
        assert connection.execute(select(receipt_table.c.recorded_at)).scalar_one() == (
            terminal.recorded_at
        )


def test_two_sessions_race_to_reserve_and_finish_once(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'race.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    start = _vertex_start("true-race")
    _authorize_start(factory, start)

    reserve_barrier = Barrier(2)

    def reserve() -> bool:
        reserve_barrier.wait()
        with session_scope(factory) as session:
            return ProviderAttemptReceiptRepository(session).reserve_start(start).created

    with ThreadPoolExecutor(max_workers=2) as executor:
        reserve_results = tuple(executor.map(lambda _: reserve(), range(2)))
    assert sorted(reserve_results) == [False, True]

    terminal = _vertex_terminal(start)
    terminal_barrier = Barrier(2)

    def finish() -> bool:
        terminal_barrier.wait()
        with session_scope(factory) as session:
            return (
                ProviderAttemptReceiptRepository(session)
                .append_terminal(terminal)
                .created
            )

    with ThreadPoolExecutor(max_workers=2) as executor:
        terminal_results = tuple(executor.map(lambda _: finish(), range(2)))
    assert sorted(terminal_results) == [False, True]
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(ProviderAttemptRow)) == 1
        assert (
            session.scalar(select(func.count()).select_from(ProviderAttemptReceiptRow))
            == 1
        )
    engine.dispose()


def test_descriptor_race_grants_one_dispatch_authority_and_timestamps_once(
    tmp_path: Path,
) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'descriptor-race.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    template = _vertex_start("descriptor-race")
    _authorize_start(factory, template)
    descriptor = ProviderAttemptDescriptor.from_start(template)
    barrier = Barrier(2)
    clock_lock = Lock()
    clock_calls = 0
    reserved_at = _BASE_TIME + timedelta(minutes=1)

    def clock() -> datetime:
        nonlocal clock_calls
        with clock_lock:
            clock_calls += 1
        return reserved_at

    def reserve() -> tuple[bool, ProviderAttemptStart]:
        barrier.wait()
        result = get_or_reserve_provider_attempt(factory, descriptor, clock=clock)
        return result.authority is not None, result.start

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = tuple(executor.map(lambda _: reserve(), range(2)))

    assert sorted(granted for granted, _ in results) == [False, True]
    assert results[0][1] == results[1][1]
    assert results[0][1].recorded_at == reserved_at
    assert clock_calls == 1
    engine.dispose()


@pytest.mark.parametrize(
    ("call_ceiling", "provider_request_ceiling", "error_match"),
    (
        (1, 6, "logical call ceiling"),
        (2, 5, "provider request ceiling"),
    ),
)
def test_vertex_cumulative_operation_ceilings_are_enforced(
    call_ceiling: int,
    provider_request_ceiling: int,
    error_match: str,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    first = _vertex_start("vertex-cumulative-first")
    second = _vertex_start(
        "vertex-cumulative-second",
        offset_seconds=30,
        authorization_owner=first,
    )
    _authorize_start(
        factory,
        first,
        request_overrides={
            "gemini_call_ceiling": call_ceiling,
            "gemini_provider_request_ceiling": provider_request_ceiling,
        },
    )

    assert reserve_provider_start_for_paid_work(factory, first) is not None
    with pytest.raises(ProviderPaidWorkAuthorizationError, match=error_match):
        reserve_provider_start_for_paid_work(factory, second)


@pytest.mark.parametrize(
    ("first_operation", "second_operation", "overrides", "error_match"),
    (
        (
            ProviderOperation.SEARCH,
            ProviderOperation.SEARCH,
            {"firecrawl_search_request_ceiling": 1},
            "search request ceiling",
        ),
        (
            ProviderOperation.SCRAPE,
            ProviderOperation.SCRAPE,
            {"firecrawl_scrape_request_ceiling": 1},
            "scrape request ceiling",
        ),
        (
            ProviderOperation.SEARCH,
            ProviderOperation.SCRAPE,
            {"firecrawl_credit_ceiling": 2},
            "credit ceiling",
        ),
    ),
)
def test_firecrawl_cumulative_operation_ceilings_are_enforced(
    first_operation: ProviderOperation,
    second_operation: ProviderOperation,
    overrides: Mapping[str, JsonValue],
    error_match: str,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    first = _firecrawl_start(
        "firecrawl-cumulative-first",
        operation=first_operation,
    )
    second = _firecrawl_start(
        "firecrawl-cumulative-second",
        operation=second_operation,
        offset_seconds=30,
        authorization_owner=first,
    )
    _authorize_start(factory, first, request_overrides=overrides)

    assert reserve_provider_start_for_paid_work(factory, first) is not None
    with pytest.raises(ProviderPaidWorkAuthorizationError, match=error_match):
        reserve_provider_start_for_paid_work(factory, second)


def test_concurrent_distinct_attempts_cannot_cross_operation_ceiling(
    tmp_path: Path,
) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'ceiling-race.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    first = _vertex_start("ceiling-race-first")
    second = _vertex_start(
        "ceiling-race-second",
        authorization_owner=first,
    )
    _authorize_start(
        factory,
        first,
        request_overrides={
            "gemini_call_ceiling": 1,
            "gemini_provider_request_ceiling": 3,
        },
    )
    descriptors = tuple(
        ProviderAttemptDescriptor.from_start(start) for start in (first, second)
    )
    barrier = Barrier(2)

    def reserve(descriptor: ProviderAttemptDescriptor) -> str:
        barrier.wait()
        try:
            result = get_or_reserve_provider_attempt(
                factory,
                descriptor,
                clock=lambda: _BASE_TIME + timedelta(minutes=1),
            )
        except ProviderPaidWorkAuthorizationError:
            return "ceiling"
        return "authority" if result.authority is not None else "duplicate"

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = tuple(executor.map(reserve, descriptors))

    assert sorted(outcomes) == ["authority", "ceiling"]
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(ProviderAttemptRow)) == 1
    engine.dispose()


def test_version_thirteen_database_migrates_to_provider_journal() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _remove_provider_journal(connection)

    create_schema(engine)

    provider_trigger_names = {
        definition.name for definition in provider_journal_sqlite_trigger_definitions()
    }
    with engine.connect() as connection:
        tables = set(inspect(connection).get_table_names())
        migration = connection.execute(
            text("SELECT name FROM schema_migrations WHERE version = 14")
        ).scalar_one()
        triggers = {
            row[0]: row[1]
            for row in connection.exec_driver_sql(
                "SELECT name, sql FROM sqlite_master WHERE type = 'trigger'"
            )
            if row[0] in provider_trigger_names
        }
    assert {"provider_attempts", "provider_attempt_receipts"} <= tables
    assert migration == "append_only_provider_attempt_journal"
    assert len(triggers) == 8
    assert all(isinstance(sql, str) and "RAISE" in sql.upper() for sql in triggers.values())


def test_migration_accepts_only_exact_interrupted_provider_schema() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _remove_terminal_forecast_run_migration(connection)
        _drop_provider_triggers(connection)
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version = 14")

    create_schema(engine)

    with engine.connect() as connection:
        assert connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 14"
        ).scalar_one() == "append_only_provider_attempt_journal"


def test_migration_rejects_malformed_preexisting_provider_table() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _remove_provider_journal(connection)
        connection.exec_driver_sql(
            "CREATE TABLE provider_attempts (attempt_id TEXT PRIMARY KEY)"
        )

    with pytest.raises(SchemaMigrationError, match="unexpected definition"):
        create_schema(engine)


def test_migration_rejects_missing_provider_index() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _remove_terminal_forecast_run_migration(connection)
        _drop_provider_triggers(connection)
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version = 14")
        connection.exec_driver_sql("DROP INDEX ix_provider_attempts_owner_started")

    with pytest.raises(SchemaMigrationError, match="unexpected index set"):
        create_schema(engine)


def test_exported_provider_trigger_definitions_match_installed_sql() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    expected = {
        definition.name: _normalized_sql(definition.sql)
        for definition in provider_journal_sqlite_trigger_definitions()
    }
    with engine.connect() as connection:
        installed = {
            str(name): _normalized_sql(str(sql))
            for name, sql in connection.exec_driver_sql(
                "SELECT name, sql FROM sqlite_master WHERE type = 'trigger'"
            )
            if str(name) in expected
        }

    assert len(expected) == 8
    assert installed == expected


def test_migration_rejects_same_name_trigger_with_different_sql() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _remove_terminal_forecast_run_migration(connection)
        connection.exec_driver_sql(
            "DELETE FROM schema_migrations WHERE version = 14"
        )
        connection.exec_driver_sql("DROP TRIGGER trg_provider_attempts_no_update")
        connection.exec_driver_sql(
            "CREATE TRIGGER trg_provider_attempts_no_update "
            "BEFORE UPDATE ON provider_attempts BEGIN SELECT 1; END"
        )

    with pytest.raises(SchemaMigrationError, match="unexpected definition"):
        create_schema(engine)


def test_provider_journal_foreign_keys_bind_owners_and_terminal_hashes() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    attempt_targets = {
        foreign_key["referred_table"]
        for foreign_key in inspect(engine).get_foreign_keys("provider_attempts")
    }
    terminal_foreign_keys = inspect(engine).get_foreign_keys(
        "provider_attempt_receipts"
    )
    attempt_columns = {
        str(column["name"]): column for column in inspect(engine).get_columns("provider_attempts")
    }

    assert {"operations", "forecast_runs"} <= attempt_targets
    assert not attempt_columns["owner_operation_id"]["nullable"]
    assert not attempt_columns["run_id"]["nullable"]
    assert any(
        foreign_key["referred_table"] == "provider_attempts"
        and foreign_key["constrained_columns"]
        == ["attempt_id", "start_hash", "authorization_scope_hash"]
        for foreign_key in terminal_foreign_keys
    )


def _vertex_start(
    idempotency_key: str,
    *,
    offset_seconds: int = 0,
    authorization_owner: ProviderAttemptStart | None = None,
) -> ProviderAttemptStart:
    authorized_at = _BASE_TIME + timedelta(seconds=offset_seconds)
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    owner_operation_id = (
        authorization_owner.owner_operation_id
        if authorization_owner is not None
        else f"op_{identity.idempotency_key_hash[:40]}"
    )
    run_id = (
        authorization_owner.run_id
        if authorization_owner is not None
        else f"run_{identity.idempotency_key_hash[:40]}"
    )
    scope_hash = (
        authorization_owner.authorization.scope_hash
        if authorization_owner is not None
        else sha256_json({"authorization": idempotency_key})
    )
    return ProviderAttemptStart(
        identity=identity,
        owner_operation_id=owner_operation_id,
        run_id=run_id,
        provider=ProviderName.VERTEX,
        model=GEMINI_MODEL,
        provider_operation=ProviderOperation.GENERATE_CONTENT,
        authorization=ProviderAuthorization(
            scope_hash=scope_hash,
            request_limit=3,
        ),
        authorized_at=authorized_at,
        started_at=authorized_at + timedelta(seconds=1),
        recorded_at=authorized_at + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(
            region="global",
            thinking_level="high",
        ),
    )


def _authorize_start(
    factory: sessionmaker[Session],
    start: ProviderAttemptStart,
    *,
    request_overrides: Mapping[str, JsonValue] | None = None,
) -> None:
    market_ticker = "KXAUTH-26DEC31-T1"
    request = _authorization_request(start, market_ticker=market_ticker)
    if request_overrides is not None:
        request.update(request_overrides)
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id=start.run_id,
            requested_market=market_ticker,
            config_hash="a" * 64,
            started_at=start.authorized_at,
        )
        operations = OperationRepository(session)
        operations.submit(
            operation_id=start.owner_operation_id,
            kind=OperationKind.FORECAST,
            idempotency_key=f"authorize-{start.identity.idempotency_key_hash}",
            request=request,
            run_id=start.run_id,
            created_at=start.authorized_at,
        )
        claimed = operations.claim_next(started_at=start.authorized_at)
        assert claimed is not None


def _authorization_request(
    start: ProviderAttemptStart,
    *,
    market_ticker: str,
) -> dict[str, JsonValue]:
    max_retries = (
        start.authorization.request_limit - 1
        if start.provider is ProviderName.VERTEX
        else 2
    )
    return {
        "market": market_ticker,
        "authorization_fingerprint": start.authorization.scope_hash,
        "provider": "vertex",
        "model": GEMINI_MODEL,
        "thinking_level": "high",
        "max_retries": max_retries,
        "gemini_call_ceiling": 26,
        "gemini_provider_request_ceiling": 100,
        "firecrawl_search_request_ceiling": 4,
        "firecrawl_scrape_request_ceiling": 6,
        "firecrawl_credit_ceiling": 14,
        "uses_live_gemini": True,
        "uses_firecrawl": True,
        "uses_network": True,
        "live_cost_confirmed": True,
        "confirmation_generation": 1,
    }


def _vertex_terminal(start: ProviderAttemptStart) -> ProviderAttemptReceipt:
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=ProviderUsageStatus.EXACT,
        observed_usage=ProviderObservedUsage(
            request_count_min=2,
            request_count_max=2,
            gemini_prompt_tokens=100,
            gemini_thought_tokens=30,
            gemini_output_tokens=10,
            gemini_total_tokens=140,
            gemini_cache_tokens=0,
            gemini_tool_tokens=0,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
        metadata=RedactedProviderTerminalMetadata(
            http_status=200,
            retry_count=1,
            finish_reason=ProviderFinishReason.STOP,
            provider_response_id_hash=sha256_json({"response": "vertex"}),
            provider_model_version=GEMINI_MODEL,
        ),
    )


def _firecrawl_start(
    idempotency_key: str,
    *,
    operation: ProviderOperation = ProviderOperation.SCRAPE,
    offset_seconds: int = 0,
    authorization_owner: ProviderAttemptStart | None = None,
) -> ProviderAttemptStart:
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    credits = 2 if operation is ProviderOperation.SEARCH else 1
    tool_id = "web_search" if operation is ProviderOperation.SEARCH else "web_fetch"
    authorized_at = _BASE_TIME + timedelta(seconds=offset_seconds)
    owner_operation_id = (
        authorization_owner.owner_operation_id
        if authorization_owner is not None
        else f"op_{identity.idempotency_key_hash[:40]}"
    )
    run_id = (
        authorization_owner.run_id
        if authorization_owner is not None
        else f"run_{identity.idempotency_key_hash[:40]}"
    )
    scope_hash = (
        authorization_owner.authorization.scope_hash
        if authorization_owner is not None
        else sha256_json({"authorization": idempotency_key})
    )
    return ProviderAttemptStart(
        identity=identity,
        owner_operation_id=owner_operation_id,
        run_id=run_id,
        provider=ProviderName.FIRECRAWL,
        model=None,
        provider_operation=operation,
        authorization=ProviderAuthorization(
            scope_hash=scope_hash,
            request_limit=1,
            firecrawl_credit_estimate=credits,
            firecrawl_credit_limit=credits,
        ),
        authorized_at=authorized_at,
        started_at=authorized_at + timedelta(seconds=1),
        recorded_at=authorized_at + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(tool_id=tool_id),
    )


def _firecrawl_terminal(
    start: ProviderAttemptStart,
    *,
    usage_status: ProviderUsageStatus,
    reported_credits: int | None,
    estimated_credits: int | None,
    unresolved_min: int,
    unresolved_max: int | None,
) -> ProviderAttemptReceipt:
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=usage_status,
        observed_usage=ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_reported_credits=reported_credits,
            firecrawl_estimated_credits=estimated_credits,
            firecrawl_unresolved_credits_min=unresolved_min,
            firecrawl_unresolved_credits_max=unresolved_max,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
        metadata=RedactedProviderTerminalMetadata(http_status=200),
    )


def _string_mapping(row: RowMapping) -> dict[str, object]:
    return {str(key): cast(object, value) for key, value in row.items()}


def _remove_provider_journal(connection: Connection) -> None:
    _remove_terminal_forecast_run_migration(connection)
    _drop_provider_triggers(connection)
    connection.exec_driver_sql("DROP TABLE provider_attempt_receipts")
    connection.exec_driver_sql("DROP TABLE provider_attempts")
    connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version = 14")


def _remove_terminal_forecast_run_migration(connection: Connection) -> None:
    trigger_names = connection.exec_driver_sql(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' "
        "AND name LIKE 'trg_forecast_runs_terminal_%'"
    ).scalars()
    for trigger_name in tuple(trigger_names):
        connection.exec_driver_sql(f'DROP TRIGGER "{trigger_name}"')
    connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 15")


def _drop_provider_triggers(connection: Connection) -> None:
    trigger_names = connection.exec_driver_sql(
        "SELECT name FROM sqlite_master WHERE type = 'trigger' "
        "AND name LIKE 'trg_provider_%'"
    ).scalars()
    for trigger_name in tuple(trigger_names):
        connection.exec_driver_sql(f'DROP TRIGGER "{trigger_name}"')


def _normalized_sql(sql: str) -> str:
    return " ".join(sql.rstrip(";").split()).casefold()
