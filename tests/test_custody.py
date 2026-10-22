from __future__ import annotations

import csv
import io
import json
import os
import stat
import zipfile
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import Engine
from sqlalchemy.orm import Session

import oracle.persistence.custody as custody
from oracle.api.jobs import _close_open_provider_starts
from oracle.config import GEMINI_MODEL
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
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
    provider_attempt_start_hash,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import (
    BackupRestoreError,
    BackupValidationError,
    BackupValidationLimits,
    CustodyError,
    FindingSeverity,
    RowIntegrityAdapter,
    StoreAudit,
    TriggerRequirement,
    audit_store,
    create_backup_bundle,
    custody_health,
    provider_journal_integrity_adapter,
    restore_backup_bundle,
    validate_backup_bundle,
    write_jsonl_export,
    write_table_csv_export,
)
from oracle.persistence.migrations import (
    MIGRATIONS,
    SchemaMigrationError,
    normalize_sqlite_ddl,
)
from oracle.persistence.models import (
    CacheEntryRow,
    ConfigSnapshotRow,
    LLMCallRow,
    MarketRow,
    OperationKind,
    ProviderAttemptRow,
    ToolCallRow,
)
from oracle.persistence.provider_receipts import (
    ProviderAttemptReceiptRepository,
    _start_values,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    ForecastRunRepository,
    OperationRepository,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)

_PROVIDER_ADAPTER = provider_journal_integrity_adapter()


def _audit_store(
    engine: Engine,
    blob_store: BlobStore,
    *additional: RowIntegrityAdapter,
) -> StoreAudit:
    return audit_store(
        engine,
        blob_store,
        integrity_adapters=(_PROVIDER_ADAPTER, *additional),
    )


def _new_store(tmp_path: Path, *, name: str = "oracle") -> tuple[Path, Engine, BlobStore]:
    database = tmp_path / f"{name}.sqlite3"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    return database, engine, BlobStore(tmp_path / f"{name}-blobs")


def _register_cache_blob(engine: Engine, blob_store: BlobStore, payload: JsonValue) -> str:
    digest = blob_store.put_json(payload)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            digest,
            content_type="application/json",
            created_at=utc_now(),
        )
        session.add(
            CacheEntryRow(
                key=f"cache:{digest}",
                namespace="test",
                visibility_phase="blind",
                artifact_hash=digest,
                created_at=utc_now(),
                expires_at=None,
            )
        )
    return digest


def _reject_marked_config(row: Mapping[str, object]) -> str | None:
    if row["payload"] == {"marked": True}:
        return "adapter rejected marked configuration"
    return None


def _accept_row(row: Mapping[str, object]) -> str | None:
    del row
    return None


def _provider_record() -> tuple[ProviderAttemptStart, ProviderAttemptReceipt]:
    authorized_at = datetime(2026, 4, 5, 6, 7, tzinfo=UTC)
    identity = ProviderAttemptIdentity.from_idempotency_key("custody-provider-call")
    start = ProviderAttemptStart(
        identity=identity,
        owner_operation_id=f"op_{identity.idempotency_key_hash[:40]}",
        run_id=f"run_{identity.idempotency_key_hash[:40]}",
        provider=ProviderName.FIRECRAWL,
        provider_operation=ProviderOperation.SCRAPE,
        authorization=ProviderAuthorization(
            scope_hash=sha256_json({"scope": "custody-test"}),
            request_limit=1,
            firecrawl_credit_estimate=1,
            firecrawl_credit_limit=1,
        ),
        authorized_at=authorized_at,
        started_at=authorized_at + timedelta(seconds=1),
        recorded_at=authorized_at + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(tool_id="web_fetch"),
    )
    return start, _firecrawl_receipt(start)


def _firecrawl_receipt(start: ProviderAttemptStart) -> ProviderAttemptReceipt:
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=ProviderUsageStatus.EXACT,
        observed_usage=ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_reported_credits=1,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=0,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
    )


def _vertex_provider_record() -> tuple[ProviderAttemptStart, ProviderAttemptReceipt]:
    authorized_at = datetime(2026, 4, 6, 6, 7, tzinfo=UTC)
    identity = ProviderAttemptIdentity.from_idempotency_key("custody-vertex-call")
    start = ProviderAttemptStart(
        identity=identity,
        owner_operation_id=f"op_{identity.idempotency_key_hash[:40]}",
        run_id=f"run_{identity.idempotency_key_hash[:40]}",
        provider=ProviderName.VERTEX,
        model=GEMINI_MODEL,
        provider_operation=ProviderOperation.GENERATE_CONTENT,
        authorization=ProviderAuthorization(
            scope_hash=sha256_json({"scope": "custody-vertex-test"}),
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
    receipt = ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=ProviderUsageStatus.EXACT,
        observed_usage=ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            gemini_prompt_tokens=2,
            gemini_thought_tokens=1,
            gemini_output_tokens=3,
            gemini_total_tokens=6,
            gemini_cache_tokens=0,
            gemini_tool_tokens=0,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
        metadata=RedactedProviderTerminalMetadata(
            retry_count=0,
            finish_reason=ProviderFinishReason.STOP,
            provider_response_id_hash=sha256_json({"response": "custody-test"}),
            provider_model_version=GEMINI_MODEL,
        ),
    )
    return start, receipt


def _authorize_provider_record(
    engine: Engine,
    start: ProviderAttemptStart,
    *,
    kind: OperationKind = OperationKind.FORECAST,
    request_overrides: Mapping[str, JsonValue] | None = None,
) -> None:
    market_ticker = "CUSTODY-MARKET"
    request: dict[str, JsonValue] = {
        "market": market_ticker,
        "authorization_fingerprint": start.authorization.scope_hash,
        "provider": "vertex",
        "model": GEMINI_MODEL,
        "thinking_level": "high",
        "max_retries": 2,
        "gemini_call_ceiling": 10,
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
    if request_overrides is not None:
        request.update(request_overrides)
    factory = create_session_factory(engine)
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
            kind=kind,
            idempotency_key="authorize-custody-provider-call",
            request=request,
            run_id=start.run_id,
            created_at=start.authorized_at,
        )
        assert operations.claim_next(started_at=start.authorized_at) is not None


def _insert_unchecked_provider_start(
    session: Session,
    start: ProviderAttemptStart,
) -> None:
    session.add(ProviderAttemptRow(**_start_values(start)))
    session.flush()


def _upgrade_real_version_fifteen_trace_tables(engine: Engine) -> None:
    with engine.begin() as connection:
        for table_name in ("llm_calls", "tool_calls"):
            definition = connection.exec_driver_sql(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
                (table_name,),
            ).scalar_one()
            assert isinstance(definition, str)
            legacy_definition = definition.replace(
                "provider_attempt_id VARCHAR(44), \n\t",
                "",
                1,
            ).replace(
                ", \n\tFOREIGN KEY(provider_attempt_id) REFERENCES provider_attempts (attempt_id)",
                "",
                1,
            )
            assert legacy_definition != definition
            assert "provider_attempt_id" not in legacy_definition
            schema_objects = tuple(
                connection.exec_driver_sql(
                    "SELECT name, sql FROM sqlite_master "
                    "WHERE tbl_name = ? AND type IN ('index', 'trigger') "
                    "AND sql IS NOT NULL ORDER BY type, name",
                    (table_name,),
                ).all()
            )
            connection.exec_driver_sql(f"DROP TABLE {table_name}")
            connection.exec_driver_sql(legacy_definition)
            for object_name, object_sql in schema_objects:
                if object_name == f"ix_{table_name}_provider_attempt_id":
                    continue
                assert isinstance(object_sql, str)
                connection.exec_driver_sql(object_sql)
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 16")
    create_schema(engine)


def test_whole_store_audit_verifies_database_hashes_and_blob_closure(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    digest = _register_cache_blob(engine, blob_store, {"answer": 42})
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id="op-clean",
            kind=OperationKind.FORECAST,
            idempotency_key="clean-request",
            request={"ticker": "TEST"},
            created_at=datetime(2026, 1, 2, tzinfo=UTC),
        )

    audit = _audit_store(engine, blob_store)

    assert audit.ok
    assert audit.error_count == 0
    assert audit.warning_count == 0
    assert audit.schema_version == MIGRATIONS[-1].version
    assert audit.artifact_records == 1
    assert audit.referenced_blobs == 1
    assert audit.verified_blobs == 1
    assert audit.physical_blobs == 1
    assert blob_store.get_json(digest) == {"answer": 42}
    assert audit.as_json()["ok"] is True


def test_whole_store_audit_requires_provider_journal_validation(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)

    audit = audit_store(engine, blob_store)

    assert not audit.ok
    assert "hash.provider-attempt-journal.v2" not in audit.integrity_checks
    assert any(
        finding.code == "required_integrity_adapter_missing"
        and finding.subject == "database/provider_attempt_journal"
        for finding in audit.findings
    )

    spoofed = RowIntegrityAdapter(
        check_id="hash.provider-attempt-journal.v2",
        table="config_snapshots",
        identity_column="hash",
        finding_code="not_provider_validation",
        validate=_accept_row,
    )
    with pytest.raises(CustodyError, match="built-in integrity adapter"):
        audit_store(engine, blob_store, integrity_adapters=(spoofed,))


def test_whole_store_audit_reports_missing_columns_without_aborting(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    with engine.connect() as connection:
        connection.exec_driver_sql(
            "ALTER TABLE config_snapshots RENAME TO config_snapshots_original"
        )
        connection.exec_driver_sql(
            "CREATE TABLE config_snapshots ("
            "hash VARCHAR(64) NOT NULL PRIMARY KEY, "
            "created_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql("DROP TABLE config_snapshots_original")
        connection.commit()

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "missing_column" and finding.subject == "database/config_snapshots/payload"
        for finding in audit.findings
    )


def test_provider_journal_audit_validates_rows_and_detects_tampering(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)
        session.add(
            ToolCallRow(
                id="custody-provider-trace",
                run_id=start.run_id,
                provider_attempt_id=start.identity.attempt_id,
                tool_id="web_fetch",
                phase="blind",
                input_hash="b" * 64,
                output_hash=None,
                cached=False,
                succeeded=True,
                error=None,
                latency_ms=1,
            )
        )

    valid = _audit_store(engine, blob_store)

    assert valid.ok
    assert "hash.provider-attempt-journal.v2" in valid.integrity_checks

    with engine.connect() as connection:
        connection.exec_driver_sql("DROP TRIGGER trg_provider_attempt_receipts_no_update")
        connection.exec_driver_sql(
            "UPDATE provider_attempt_receipts SET receipt_hash = ? WHERE attempt_id = ?",
            ("f" * 64, start.identity.attempt_id),
        )
        connection.commit()

    tampered = _audit_store(engine, blob_store)
    codes = {finding.code for finding in tampered.findings}

    assert not tampered.ok
    assert "missing_integrity_trigger" in codes
    assert "provider_terminal_integrity_error" in codes


def test_provider_journal_audit_rejects_unapproved_operation_kind(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start, kind=OperationKind.REPLAY)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        _insert_unchecked_provider_start(session, start)
        ProviderAttemptReceiptRepository(session).append_terminal(receipt)
        session.add(
            ToolCallRow(
                id="unchecked-replay-provider-trace",
                run_id=start.run_id,
                provider_attempt_id=start.identity.attempt_id,
                tool_id="web_fetch",
                phase="blind",
                input_hash="e" * 64,
                output_hash=None,
                cached=False,
                succeeded=True,
                error=None,
                latency_ms=1,
            )
        )

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "provider_start_authorization_error"
        and finding.subject == f"provider_attempt/{start.identity.attempt_id}"
        and "cannot authorize paid forecasting work" in finding.detail
        for finding in audit.findings
    )


def test_provider_journal_audit_recomputes_operation_ceilings(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    first, first_receipt = _provider_record()
    second_identity = ProviderAttemptIdentity.from_idempotency_key(
        "custody-provider-call-over-ceiling"
    )
    second = ProviderAttemptStart(
        identity=second_identity,
        owner_operation_id=first.owner_operation_id,
        run_id=first.run_id,
        provider=ProviderName.FIRECRAWL,
        provider_operation=ProviderOperation.SCRAPE,
        authorization=first.authorization,
        authorized_at=first.authorized_at + timedelta(seconds=30),
        started_at=first.started_at + timedelta(seconds=30),
        recorded_at=first.recorded_at + timedelta(seconds=30),
        metadata=first.metadata,
    )
    _authorize_provider_record(
        engine,
        first,
        request_overrides={"firecrawl_scrape_request_ceiling": 1},
    )
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(first)
        repository.append_terminal(first_receipt)
        _insert_unchecked_provider_start(session, second)
        repository.append_terminal(_firecrawl_receipt(second))
        for sequence, start in enumerate((first, second), start=1):
            session.add(
                ToolCallRow(
                    id=f"over-ceiling-provider-trace-{sequence}",
                    run_id=start.run_id,
                    provider_attempt_id=start.identity.attempt_id,
                    tool_id="web_fetch",
                    phase="blind",
                    input_hash=str(sequence) * 64,
                    output_hash=None,
                    cached=False,
                    succeeded=True,
                    error=None,
                    latency_ms=1,
                )
            )

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "provider_operation_ceiling_error"
        and finding.subject == f"operation/{first.owner_operation_id}"
        and "scrape request ceiling" in finding.detail
        for finding in audit.findings
    )


def test_provider_journal_audit_rejects_run_that_was_never_running(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)
        session.add(
            ToolCallRow(
                id="pending-run-provider-trace",
                run_id=start.run_id,
                provider_attempt_id=start.identity.attempt_id,
                tool_id="web_fetch",
                phase="blind",
                input_hash="f" * 64,
                output_hash=None,
                cached=False,
                succeeded=True,
                error=None,
                latency_ms=1,
            )
        )
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE forecast_runs SET status = 'pending' WHERE id = ?",
            (start.run_id,),
        )

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "provider_start_authorization_error" and "never running" in finding.detail
        for finding in audit.findings
    )


def test_custody_health_flags_untraced_attempts_only_after_the_run_ends(
    tmp_path: Path,
) -> None:
    _, engine, _ = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)

    assert custody_health(engine).ok

    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE forecast_runs SET status = 'failed' WHERE id = ?",
            (start.run_id,),
        )

    health = custody_health(engine)
    assert health.quick_check_ok
    assert health.untraced_terminal_attempt_ids == (start.identity.attempt_id,)
    assert not health.ok


def _interrupt_forecast_process(engine: Engine, *, interrupted_at: datetime) -> None:
    """Run the restart recovery ForecastOperationManager.start() performs."""
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        _close_open_provider_starts(session, detected_at=interrupted_at)
        OperationRepository(session).reconcile_interrupted(interrupted_at=interrupted_at)


@pytest.mark.parametrize("record", (_provider_record, _vertex_provider_record))
def test_interrupted_forecast_keeps_custody_audit_and_backups_working(
    tmp_path: Path,
    record: object,
) -> None:
    assert callable(record)
    database, engine, blob_store = _new_store(tmp_path)
    start, receipt = record()
    open_start, _ = _sibling_record(start, "custody-in-flight-call")
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)
        repository.reserve_start(open_start)

    _interrupt_forecast_process(engine, interrupted_at=utc_now())

    audit = _audit_store(engine, blob_store)
    assert audit.ok, [finding.detail for finding in audit.findings]
    assert [finding.code for finding in audit.findings] == [
        "provider_terminal_trace_interrupted"
    ]
    assert custody_health(engine).ok
    backup = create_backup_bundle(
        database,
        blob_store,
        tmp_path / "custody" / "after-interrupt.oracle-backup",
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    assert backup.audit.ok


def test_receipt_finished_after_the_interruption_still_needs_a_trace(tmp_path: Path) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)

    _interrupt_forecast_process(engine, interrupted_at=receipt.finished_at - timedelta(seconds=1))

    audit = _audit_store(engine, blob_store)
    assert not audit.ok
    assert any(
        finding.code == "provider_terminal_trace_missing" for finding in audit.findings
    )


def _sibling_record(
    start: ProviderAttemptStart,
    idempotency_key: str,
) -> tuple[ProviderAttemptStart, ProviderAttemptReceipt]:
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    sibling = start.model_copy(update={"identity": identity})
    return sibling, _firecrawl_receipt(sibling)


def test_provider_journal_audit_rejects_orphaned_and_reused_attempts(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)

    orphaned = _audit_store(engine, blob_store)

    assert not orphaned.ok
    assert any(finding.code == "provider_terminal_trace_missing" for finding in orphaned.findings)

    with session_scope(factory) as session:
        for suffix, tool_id in (("a", "web_search"), ("b", "web_fetch")):
            session.add(
                ToolCallRow(
                    id=f"reused-provider-trace-{suffix}",
                    run_id=start.run_id,
                    provider_attempt_id=start.identity.attempt_id,
                    tool_id=tool_id,
                    phase="blind",
                    input_hash=suffix * 64,
                    output_hash=None,
                    cached=False,
                    succeeded=True,
                    error=None,
                    latency_ms=1,
                )
            )

    reused = _audit_store(engine, blob_store)

    assert not reused.ok
    assert any(finding.code == "provider_trace_reused" for finding in reused.findings)
    assert any(finding.code == "provider_trace_shape_mismatch" for finding in reused.findings)


def test_provider_journal_audit_cross_checks_trace_status_and_usage(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    start, receipt = _vertex_provider_record()
    _authorize_provider_record(engine, start)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        repository.reserve_start(start)
        repository.append_terminal(receipt)
        session.add(
            LLMCallRow(
                run_id=start.run_id,
                sequence=1,
                provider_attempt_id=start.identity.attempt_id,
                prompt_name="custody-trace",
                prompt_version="1",
                provider="vertex-gemini",
                model=GEMINI_MODEL,
                input_hash="c" * 64,
                output_hash="d" * 64,
                latency_ms=1,
                input_tokens=99,
                output_tokens=3,
                retry_count=1,
                provider_request_count=2,
                status="failed",
                error_type="UnexpectedFailure",
                error_message="corrupt cross-record facts",
                raw_artifact_hash=None,
                metadata_json={"provider_thinking_level": "high"},
            )
        )

    audit = _audit_store(engine, blob_store)
    codes = [finding.code for finding in audit.findings]

    assert not audit.ok
    assert "provider_trace_terminal_mismatch" in codes
    assert codes.count("provider_trace_usage_mismatch") == 3


def test_whole_store_audit_rejects_weakened_provider_trigger_with_intact_ledger(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    trigger_name = "trg_provider_attempts_duplicate_conflict"
    with engine.connect() as connection:
        history = tuple(
            connection.exec_driver_sql(
                "SELECT version, name FROM schema_migrations ORDER BY version"
            ).all()
        )
        original = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?",
            (trigger_name,),
        ).scalar_one()
        assert isinstance(original, str)
        weakened = original.replace("BEGIN SELECT", "AND 0 BEGIN SELECT", 1)
        assert weakened != original
        connection.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
        connection.exec_driver_sql(weakened)
        connection.commit()

    audit = _audit_store(engine, blob_store)
    codes = {finding.code for finding in audit.findings}

    assert not audit.ok
    assert audit.schema_version == MIGRATIONS[-1].version
    assert "schema_history_mismatch" not in codes
    assert any(
        finding.code == "integrity_trigger_mismatch"
        and finding.subject == f"database/trigger/{trigger_name}"
        for finding in audit.findings
    )
    with engine.connect() as connection:
        assert (
            tuple(
                connection.exec_driver_sql(
                    "SELECT version, name FROM schema_migrations ORDER BY version"
                ).all()
            )
            == history
        )


def test_whole_store_audit_rejects_noop_terminal_graph_trigger_with_intact_ledger(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    trigger_name = "trg_forecast_runs_terminal_no_update"
    with engine.connect() as connection:
        history = tuple(
            connection.exec_driver_sql(
                "SELECT version, name FROM schema_migrations ORDER BY version"
            ).all()
        )
        connection.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
        connection.exec_driver_sql(
            f"CREATE TRIGGER {trigger_name} BEFORE UPDATE ON forecast_runs "
            "WHEN 0 BEGIN SELECT 1; END"
        )
        connection.commit()

    audit = _audit_store(engine, blob_store)
    codes = {finding.code for finding in audit.findings}

    assert not audit.ok
    assert audit.schema_version == MIGRATIONS[-1].version
    assert "schema_history_mismatch" not in codes
    assert any(
        finding.code == "integrity_trigger_mismatch"
        and finding.subject == f"database/trigger/{trigger_name}"
        for finding in audit.findings
    )
    with engine.connect() as connection:
        assert (
            tuple(
                connection.exec_driver_sql(
                    "SELECT version, name FROM schema_migrations ORDER BY version"
                ).all()
            )
            == history
        )


def test_exact_trigger_comparison_preserves_status_literal_case(tmp_path: Path) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    trigger_name = "trg_forecast_runs_terminal_no_update"
    with engine.begin() as connection:
        original = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?",
            (trigger_name,),
        ).scalar_one()
        assert isinstance(original, str)
        weakened = (
            original.replace("'completed'", "'COMPLETED'")
            .replace("'failed'", "'FAILED'")
            .replace("'invalidated'", "'INVALIDATED'")
        )
        assert normalize_sqlite_ddl(original) != normalize_sqlite_ddl(weakened)
        connection.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
        connection.exec_driver_sql(weakened)

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "integrity_trigger_mismatch"
        and finding.subject == f"database/trigger/{trigger_name}"
        for finding in audit.findings
    )

    with engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 15")
    with pytest.raises(SchemaMigrationError, match="unexpected definition"):
        create_schema(engine)


def test_whole_store_audit_rejects_weakened_legacy_and_unknown_schema(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    trigger_name = "trg_outcomes_no_update"
    with engine.begin() as connection:
        original = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?",
            (trigger_name,),
        ).scalar_one()
        assert isinstance(original, str)
        connection.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
        connection.exec_driver_sql(original.replace("BEGIN", "WHEN 0 BEGIN", 1))
        connection.exec_driver_sql(
            "CREATE TRIGGER trg_unowned_destructive AFTER INSERT ON markets "
            "BEGIN DELETE FROM config_snapshots; END"
        )
        connection.exec_driver_sql("CREATE VIEW unowned_market_view AS SELECT ticker FROM markets")

    audit = _audit_store(engine, blob_store)
    codes = {finding.code for finding in audit.findings}

    assert not audit.ok
    assert "integrity_trigger_mismatch" in codes
    assert "unexpected_integrity_trigger" in codes
    assert "unexpected_executable_schema" in codes


def test_whole_store_audit_rejects_table_collation_changes(tmp_path: Path) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    with engine.begin() as connection:
        original = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'markets'"
        ).scalar_one()
        assert isinstance(original, str)
        changed = original.replace(
            "ticker VARCHAR(128) NOT NULL",
            "ticker VARCHAR(128) COLLATE NOCASE NOT NULL",
            1,
        )
        assert changed != original
        schema_version = connection.exec_driver_sql("PRAGMA schema_version").scalar_one()
        connection.exec_driver_sql("PRAGMA writable_schema=ON")
        connection.exec_driver_sql(
            "UPDATE sqlite_master SET sql = ? WHERE type = 'table' AND name = 'markets'",
            (changed,),
        )
        connection.exec_driver_sql("PRAGMA writable_schema=OFF")
        connection.exec_driver_sql(f"PRAGMA schema_version={schema_version + 1}")

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "table_definition_mismatch" and finding.subject == "database/table/markets"
        for finding in audit.findings
    )


def test_whole_store_audit_accepts_version_sixteen_append_column_ddl(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    _upgrade_real_version_fifteen_trace_tables(engine)

    with engine.connect() as connection:
        definitions = tuple(
            normalize_sqlite_ddl(str(sql))
            for sql in connection.exec_driver_sql(
                "SELECT sql FROM sqlite_master WHERE type = 'table' "
                "AND name IN ('llm_calls', 'tool_calls') ORDER BY name"
            ).scalars()
        )
    assert all(
        "provider_attempt_id varchar(44) references provider_attempts (attempt_id)" in definition
        for definition in definitions
    )

    audit = _audit_store(engine, blob_store)

    assert audit.ok
    assert not any(finding.code == "table_definition_mismatch" for finding in audit.findings)


def test_whole_store_audit_rejects_partial_indexes_and_extra_columns(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    index_name = "uq_operations_retry_of_operation_id"
    with engine.begin() as connection:
        connection.exec_driver_sql(f"DROP INDEX {index_name}")
        connection.exec_driver_sql(
            f"CREATE UNIQUE INDEX {index_name} ON operations (retry_of_operation_id) WHERE 0"
        )
        connection.exec_driver_sql("ALTER TABLE markets ADD COLUMN future_breaker TEXT NOT NULL")

    audit = _audit_store(engine, blob_store)
    codes = {finding.code for finding in audit.findings}

    assert not audit.ok
    assert "index_definition_mismatch" in codes
    assert "unexpected_column" in codes


def test_whole_store_audit_requires_operation_projection_history(tmp_path: Path) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id="operation-with-erased-history",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="operation-with-erased-history",
            request={"limit": 1},
        )
    trigger_name = "trg_operation_events_no_delete"
    with engine.begin() as connection:
        original = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?",
            (trigger_name,),
        ).scalar_one()
        assert isinstance(original, str)
        connection.exec_driver_sql(f"DROP TRIGGER {trigger_name}")
        connection.exec_driver_sql(
            "DELETE FROM operation_events WHERE operation_id = ?",
            ("operation-with-erased-history",),
        )
        connection.exec_driver_sql(original)

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "operation_projection_mismatch"
        and finding.subject == "operation/operation-with-erased-history"
        for finding in audit.findings
    )
    assert not any(
        finding.code in {"missing_integrity_trigger", "integrity_trigger_mismatch"}
        for finding in audit.findings
    )


def test_whole_store_audit_reports_missing_and_unregistered_blobs(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    missing = _register_cache_blob(engine, blob_store, {"missing": True})
    missing_path = blob_store.root / missing[:2] / missing[2:4] / missing
    missing_path.unlink()
    unregistered = "f" * 64
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add(
            CacheEntryRow(
                key="cache:unregistered",
                namespace="test",
                visibility_phase="blind",
                artifact_hash=unregistered,
                created_at=utc_now(),
                expires_at=None,
            )
        )

    audit = _audit_store(engine, blob_store)
    by_code = {finding.code: finding for finding in audit.findings}

    assert not audit.ok
    assert by_code["missing_blob"].severity is FindingSeverity.ERROR
    assert by_code["unregistered_blob_reference"].severity is FindingSeverity.ERROR
    assert audit.referenced_blobs == 2
    assert audit.verified_blobs == 0


def test_whole_store_audit_reports_relational_and_stored_hash_failures(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    with engine.connect() as connection:
        connection.exec_driver_sql("PRAGMA foreign_keys=OFF")
        connection.exec_driver_sql(
            "INSERT INTO market_snapshots ("
            "market_ticker, fetched_at, visibility_phase, raw_artifact_hash, "
            "price_fields, orderbook_artifact_hash"
            ") VALUES (?, ?, ?, ?, ?, ?)",
            ("MISSING", "2026-01-01T00:00:00+00:00", "blind", "a" * 64, "{}", None),
        )
        connection.commit()
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add(
            ConfigSnapshotRow(
                hash="b" * 64,
                payload={"does": "not match"},
                created_at=utc_now(),
            )
        )

    audit = _audit_store(engine, blob_store)
    codes = {finding.code for finding in audit.findings}

    assert "foreign_key_violation" in codes
    assert "config_hash_mismatch" in codes
    assert "unregistered_blob_reference" in codes


def test_whole_store_audit_rejects_an_amputated_foreign_key_schema(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    with engine.connect() as connection:
        connection.exec_driver_sql("PRAGMA foreign_keys=OFF")
        connection.exec_driver_sql(
            "ALTER TABLE market_snapshots RENAME TO market_snapshots_original"
        )
        connection.exec_driver_sql(
            "CREATE TABLE market_snapshots ("
            "id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT, "
            "market_ticker VARCHAR(128) NOT NULL, "
            "fetched_at DATETIME NOT NULL, "
            "visibility_phase VARCHAR(32) NOT NULL, "
            "raw_artifact_hash VARCHAR(64) NOT NULL, "
            "price_fields JSON NOT NULL, "
            "orderbook_artifact_hash VARCHAR(64))"
        )
        connection.exec_driver_sql("DROP TABLE market_snapshots_original")
        connection.commit()

    audit = _audit_store(engine, blob_store)

    assert not audit.ok
    assert any(
        finding.code == "foreign_keys_mismatch" and finding.subject == "database/market_snapshots"
        for finding in audit.findings
    )


def test_whole_store_audit_records_extension_checks_and_trigger_requirements(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    payload: dict[str, JsonValue] = {"marked": True}
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add(
            ConfigSnapshotRow(
                hash=sha256_json(payload),
                payload=payload,
                created_at=utc_now(),
            )
        )
    adapter = RowIntegrityAdapter(
        check_id="test.marked-config",
        table="config_snapshots",
        identity_column="hash",
        finding_code="marked_config_rejected",
        validate=_reject_marked_config,
        required_triggers=(
            TriggerRequirement(
                name="trg_config_snapshots_no_update",
                fragments=("before update on config_snapshots",),
            ),
        ),
    )

    audit = _audit_store(engine, blob_store, adapter)
    codes = {finding.code for finding in audit.findings}

    assert "test.marked-config" in audit.integrity_checks
    assert "marked_config_rejected" in codes
    assert "missing_integrity_trigger" in codes


def test_whole_store_audit_distinguishes_unreferenced_inventory_and_blob_debris(
    tmp_path: Path,
) -> None:
    _, engine, blob_store = _new_store(tmp_path)
    registered = blob_store.put_json({"retained": True})
    debris = blob_store.put_json({"debris": True})
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            registered,
            content_type="application/json",
            created_at=utc_now(),
        )

    audit = _audit_store(engine, blob_store)
    findings = {(finding.code, finding.subject) for finding in audit.findings}

    assert audit.ok
    assert ("unreferenced_artifact", f"artifact/{registered}") in findings
    assert ("unregistered_blob", f"blob/{debris}") in findings
    assert audit.warning_count == 2


def test_backup_bundle_is_complete_validated_and_no_overwrite(
    tmp_path: Path,
) -> None:
    database, engine, blob_store = _new_store(tmp_path)
    digest = _register_cache_blob(engine, blob_store, {"preserved": True})
    blob_store.put_json({"unregistered": "debris"})
    target = tmp_path / "custody" / "snapshot.oracle-backup"
    created_at = datetime(2026, 3, 4, 5, 6, 7, tzinfo=UTC)

    receipt = create_backup_bundle(
        database,
        blob_store,
        target,
        created_at=created_at,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    assert target.is_file()
    assert receipt.created_at == created_at
    assert receipt.artifacts[0].sha256 == digest
    assert receipt.audit.warning_count == 1
    assert (
        validate_backup_bundle(
            target,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
        == receipt
    )
    original = target.read_bytes()
    with pytest.raises(CustodyError, match="already exists"):
        create_backup_bundle(
            database,
            blob_store,
            target,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
    assert target.read_bytes() == original


def test_backup_refuses_failed_store_audit_without_publishing(
    tmp_path: Path,
) -> None:
    database, engine, blob_store = _new_store(tmp_path)
    digest = _register_cache_blob(engine, blob_store, {"missing": True})
    (blob_store.root / digest[:2] / digest[2:4] / digest).unlink()
    target = tmp_path / "custody" / "broken.oracle-backup"

    with pytest.raises(BackupValidationError, match="audit failed"):
        create_backup_bundle(
            database,
            blob_store,
            target,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )

    assert not target.exists()


def test_backup_validation_requires_the_checks_recorded_by_its_receipt(
    tmp_path: Path,
) -> None:
    database, _, blob_store = _new_store(tmp_path)
    target = tmp_path / "adapter.oracle-backup"
    adapter = RowIntegrityAdapter(
        check_id="test.external-records",
        table="config_snapshots",
        identity_column="hash",
        finding_code="external_record_invalid",
        validate=_accept_row,
    )
    receipt = create_backup_bundle(
        database,
        blob_store,
        target,
        integrity_adapters=(_PROVIDER_ADAPTER, adapter),
    )

    with pytest.raises(BackupValidationError, match="audit does not match"):
        validate_backup_bundle(
            target,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
    assert (
        validate_backup_bundle(
            target,
            integrity_adapters=(_PROVIDER_ADAPTER, adapter),
        )
        == receipt
    )


def test_backup_validation_rejects_duplicate_members(tmp_path: Path) -> None:
    database, engine, blob_store = _new_store(tmp_path)
    _register_cache_blob(engine, blob_store, {"preserved": True})
    target = tmp_path / "snapshot.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        target,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    with (
        pytest.warns(UserWarning, match="Duplicate name"),
        zipfile.ZipFile(target, mode="a") as archive,
    ):
        archive.writestr("receipt.json", b"{}")

    with pytest.raises(BackupValidationError, match="exactly one receipt"):
        validate_backup_bundle(
            target,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )


def test_backup_validation_rejects_same_size_database_tampering(tmp_path: Path) -> None:
    database, engine, blob_store = _new_store(tmp_path)
    _register_cache_blob(engine, blob_store, {"preserved": True})
    source = tmp_path / "snapshot.oracle-backup"
    tampered = tmp_path / "tampered.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        source,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    with (
        zipfile.ZipFile(source, mode="r") as input_archive,
        zipfile.ZipFile(tampered, mode="x") as output_archive,
    ):
        for info in input_archive.infolist():
            content = bytearray(input_archive.read(info.filename))
            if info.filename == "database.sqlite3":
                content[-1] ^= 1
            output_archive.writestr(info, content)

    with pytest.raises(BackupValidationError, match="database digest"):
        validate_backup_bundle(
            tampered,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )


@pytest.mark.parametrize(
    ("limits", "message"),
    [
        (BackupValidationLimits(max_archive_bytes=1), "compressed archive byte limit"),
        (BackupValidationLimits(max_members=1), "archive member limit"),
        (
            BackupValidationLimits(max_central_directory_bytes=1),
            "central directory exceeds",
        ),
        (BackupValidationLimits(max_receipt_bytes=1), "uncompressed byte limit"),
        (BackupValidationLimits(max_database_bytes=1), "uncompressed byte limit"),
        (
            BackupValidationLimits(max_total_uncompressed_bytes=1),
            "total uncompressed byte limit",
        ),
        (BackupValidationLimits(max_compression_ratio=1.0), "compression ratio limit"),
    ],
)
def test_backup_validation_enforces_resource_budgets_before_extraction(
    tmp_path: Path,
    limits: BackupValidationLimits,
    message: str,
) -> None:
    database, _, blob_store = _new_store(tmp_path, name="bounded-source")
    bundle = tmp_path / "bounded-source.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        bundle,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    with pytest.raises(BackupValidationError, match=message):
        validate_backup_bundle(
            bundle,
            integrity_adapters=(_PROVIDER_ADAPTER,),
            validation_limits=limits,
        )


def test_backup_validation_recomputes_non_source_findings(tmp_path: Path) -> None:
    database, engine, blob_store = _new_store(tmp_path, name="finding-source")
    digest = blob_store.put_json({"unreferenced": True})
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            digest,
            content_type="application/json",
            created_at=utc_now(),
        )
    source = tmp_path / "finding-source.oracle-backup"
    tampered = tmp_path / "finding-tampered.oracle-backup"
    receipt = create_backup_bundle(
        database,
        blob_store,
        source,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    assert any(finding.code == "unreferenced_artifact" for finding in receipt.audit.findings)

    with (
        zipfile.ZipFile(source, mode="r") as input_archive,
        zipfile.ZipFile(tampered, mode="x") as output_archive,
    ):
        for info in input_archive.infolist():
            content = input_archive.read(info.filename)
            if info.filename == "receipt.json":
                payload = json.loads(content)
                assert isinstance(payload, dict)
                audit = payload["audit"]
                assert isinstance(audit, dict)
                audit["findings"] = []
                audit["warning_count"] = 0
                content = json.dumps(payload).encode("utf-8")
            output_archive.writestr(info, content)

    with pytest.raises(BackupValidationError, match="findings do not match"):
        validate_backup_bundle(
            tampered,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )


def test_backup_restore_publishes_and_independently_audits_an_empty_destination(
    tmp_path: Path,
) -> None:
    database, engine, blob_store = _new_store(tmp_path, name="restore-source")
    digest = _register_cache_blob(engine, blob_store, {"restored": True})
    bundle = tmp_path / "restore-source.oracle-backup"
    receipt = create_backup_bundle(
        database,
        blob_store,
        bundle,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    restored_database = tmp_path / "restored" / "oracle.sqlite3"
    restored_blobs = BlobStore(tmp_path / "restored" / "blobs")

    result = restore_backup_bundle(
        bundle,
        restored_database,
        restored_blobs,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    assert result.receipt == receipt
    assert result.database == restored_database
    assert result.blob_root == restored_blobs.root
    assert result.audit.ok
    assert restored_blobs.get_json(digest) == {"restored": True}
    restored_engine = create_db_engine(f"sqlite+pysqlite:///{restored_database}")
    try:
        assert _audit_store(restored_engine, restored_blobs).ok
    finally:
        restored_engine.dispose()

    database_bytes = restored_database.read_bytes()
    blob_bytes = restored_blobs.get_bytes(digest)
    with pytest.raises(BackupRestoreError) as exc_info:
        restore_backup_bundle(
            bundle,
            restored_database,
            restored_blobs,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
    assert exc_info.value.published_blobs == ()
    assert not exc_info.value.database_published
    assert restored_database.read_bytes() == database_bytes
    assert restored_blobs.get_bytes(digest) == blob_bytes


@pytest.mark.skipif(os.name != "posix", reason="POSIX file modes are required")
def test_backup_restore_publishes_private_database_and_blob_modes(
    tmp_path: Path,
) -> None:
    database, engine, blob_store = _new_store(tmp_path, name="mode-source")
    digest = _register_cache_blob(engine, blob_store, {"private": True})
    bundle = tmp_path / "mode-source.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        bundle,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    restored_database = tmp_path / "mode-restored" / "oracle.sqlite3"
    restored_blobs = BlobStore(tmp_path / "mode-restored" / "blobs")

    restore_backup_bundle(
        bundle,
        restored_database,
        restored_blobs,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )

    restored_blob = restored_blobs.root / digest[:2] / digest[2:4] / digest
    assert stat.S_IMODE(restored_database.stat().st_mode) == 0o600
    assert stat.S_IMODE(restored_blob.stat().st_mode) == 0o600


def test_backup_restore_requires_provider_validation_before_destination_writes(
    tmp_path: Path,
) -> None:
    database, _, blob_store = _new_store(tmp_path, name="adapter-source")
    bundle = tmp_path / "adapter-source.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        bundle,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    restored_database = tmp_path / "adapter-restored" / "oracle.sqlite3"
    restored_blobs = BlobStore(tmp_path / "adapter-restored" / "blobs")

    with pytest.raises(BackupValidationError, match="integrity audit"):
        restore_backup_bundle(bundle, restored_database, restored_blobs)

    assert not restored_database.parent.exists()


@pytest.mark.parametrize(
    "member_name, message",
    [
        ("../escape", "unsafe archive member path"),
        (f"blobs/{'e' * 2}/{'e' * 2}/{'e' * 64}", "members do not match"),
    ],
)
def test_backup_restore_rejects_traversal_and_unregistered_archive_members(
    tmp_path: Path,
    member_name: str,
    message: str,
) -> None:
    database, _, blob_store = _new_store(tmp_path, name="member-source")
    source = tmp_path / "member-source.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        source,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    malicious = tmp_path / f"malicious-{len(member_name)}.oracle-backup"
    malicious.write_bytes(source.read_bytes())
    with zipfile.ZipFile(malicious, mode="a") as archive:
        archive.writestr(member_name, b"not registered")
    restored_database = tmp_path / "member-restored" / "oracle.sqlite3"

    with pytest.raises(BackupValidationError, match=message):
        restore_backup_bundle(
            malicious,
            restored_database,
            BlobStore(tmp_path / "member-restored" / "blobs"),
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )

    assert not restored_database.parent.exists()


def test_backup_restore_rejects_archive_symlinks_and_nonempty_blob_roots(
    tmp_path: Path,
) -> None:
    database, _, blob_store = _new_store(tmp_path, name="symlink-source")
    source = tmp_path / "symlink-source.oracle-backup"
    create_backup_bundle(
        database,
        blob_store,
        source,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    malicious = tmp_path / "symlink-member.oracle-backup"
    malicious.write_bytes(source.read_bytes())
    symlink = zipfile.ZipInfo("unsafe-link")
    symlink.create_system = 3
    symlink.external_attr = (stat.S_IFLNK | 0o777) << 16
    with zipfile.ZipFile(malicious, mode="a") as archive:
        archive.writestr(symlink, b"database.sqlite3")

    with pytest.raises(BackupValidationError, match="non-regular archive member"):
        restore_backup_bundle(
            malicious,
            tmp_path / "symlink-restored" / "oracle.sqlite3",
            BlobStore(tmp_path / "symlink-restored" / "blobs"),
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )

    linked_bundle = tmp_path / "linked-backup.oracle-backup"
    linked_bundle.symlink_to(source)
    with pytest.raises(BackupValidationError, match="regular file, not a link"):
        restore_backup_bundle(
            linked_bundle,
            tmp_path / "linked-restored" / "oracle.sqlite3",
            BlobStore(tmp_path / "linked-restored" / "blobs"),
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )

    restored_root = tmp_path / "occupied-restored"
    occupied_blobs = restored_root / "blobs"
    occupied_blobs.mkdir(parents=True)
    debris = occupied_blobs / "unregistered"
    debris.write_bytes(b"preserve me")
    with pytest.raises(BackupRestoreError, match="must be empty"):
        restore_backup_bundle(
            source,
            restored_root / "oracle.sqlite3",
            BlobStore(occupied_blobs),
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
    assert debris.read_bytes() == b"preserve me"
    assert not (restored_root / "oracle.sqlite3").exists()

    real_blob_root = tmp_path / "real-empty-blobs"
    real_blob_root.mkdir()
    linked_blob_root = tmp_path / "linked-blobs"
    linked_blob_root.symlink_to(real_blob_root, target_is_directory=True)
    with pytest.raises(BackupRestoreError, match="not a link"):
        restore_backup_bundle(
            source,
            tmp_path / "linked-blob-restored.sqlite3",
            BlobStore(linked_blob_root),
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )
    assert not (tmp_path / "linked-blob-restored.sqlite3").exists()


def test_backup_restore_reports_non_atomic_partial_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database, engine, blob_store = _new_store(tmp_path, name="partial-source")
    _register_cache_blob(engine, blob_store, {"blob": 1})
    _register_cache_blob(engine, blob_store, {"blob": 2})
    bundle = tmp_path / "partial-source.oracle-backup"
    receipt = create_backup_bundle(
        database,
        blob_store,
        bundle,
        integrity_adapters=(_PROVIDER_ADAPTER,),
    )
    original_publish = custody._publish_file_without_replacement
    blob_calls = 0

    def fail_during_second_blob(
        source: Path,
        destination: Path,
        *,
        label: str = "backup destination",
    ) -> None:
        nonlocal blob_calls
        if label.startswith("restore blob"):
            blob_calls += 1
            if blob_calls == 2:
                raise CustodyError("injected publication failure")
        original_publish(source, destination, label=label)

    monkeypatch.setattr(
        custody,
        "_publish_file_without_replacement",
        fail_during_second_blob,
    )
    restored_database = tmp_path / "partial-restored" / "oracle.sqlite3"
    restored_blobs = BlobStore(tmp_path / "partial-restored" / "blobs")

    with pytest.raises(BackupRestoreError, match="did not complete") as exc_info:
        restore_backup_bundle(
            bundle,
            restored_database,
            restored_blobs,
            integrity_adapters=(_PROVIDER_ADAPTER,),
        )

    assert exc_info.value.published_blobs == (receipt.artifacts[0].sha256,)
    assert not exc_info.value.database_published
    assert not restored_database.exists()
    assert restored_blobs.get_bytes(receipt.artifacts[0].sha256)


def test_jsonl_and_csv_exports_are_stable_and_schema_ordered(tmp_path: Path) -> None:
    _, engine, _ = _new_store(tmp_path)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add_all(
            [
                MarketRow(
                    ticker="Z-MARKET",
                    event_ticker="EVENT",
                    title="Second",
                    rules=None,
                    settlement_sources=["source-b", "source-a"],
                    category="test",
                    close_time=None,
                    expected_expiration_time=None,
                ),
                MarketRow(
                    ticker="A-MARKET",
                    event_ticker=None,
                    title="First",
                    rules="Binary",
                    settlement_sources=[],
                    category=None,
                    close_time=None,
                    expected_expiration_time=None,
                ),
            ]
        )

    first = io.StringIO()
    second = io.StringIO()
    summary = write_jsonl_export(engine, first)
    write_jsonl_export(engine, second)
    assert first.getvalue() == second.getvalue()
    assert summary.row_count >= 15
    market_rows = [
        json.loads(line)["row"]
        for line in first.getvalue().splitlines()
        if json.loads(line)["table"] == "markets"
    ]
    assert [row["ticker"] for row in market_rows] == ["A-MARKET", "Z-MARKET"]

    output = io.StringIO(newline="")
    count = write_table_csv_export(engine, "markets", output)
    rows = list(csv.reader(io.StringIO(output.getvalue())))
    assert count.rows == 2
    assert rows[0] == [column.name for column in MarketRow.__table__.columns]
    assert [row[0] for row in rows[1:]] == ["A-MARKET", "Z-MARKET"]
    assert json.loads(rows[2][4]) == ["source-b", "source-a"]


def test_csv_export_neutralizes_spreadsheet_formulas_without_changing_jsonl(
    tmp_path: Path,
) -> None:
    _, engine, _ = _new_store(tmp_path)
    titles = {
        "AT": "\t@lookup",
        "EQUALS": "=1+1",
        "MINUS": "  -1",
        "PLUS": " +command",
        "SAFE": "'=@already-text",
    }
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add_all(
            MarketRow(
                ticker=ticker,
                event_ticker=None,
                title=title,
                rules=None,
                settlement_sources=[],
                category=None,
                close_time=None,
                expected_expiration_time=None,
            )
            for ticker, title in titles.items()
        )

    csv_output = io.StringIO(newline="")
    write_table_csv_export(engine, "markets", csv_output)
    csv_rows = {
        row["ticker"]: row["title"] for row in csv.DictReader(io.StringIO(csv_output.getvalue()))
    }
    assert csv_rows == {
        ticker: f"'{title}" if ticker != "SAFE" else title for ticker, title in titles.items()
    }

    jsonl_output = io.StringIO()
    write_jsonl_export(engine, jsonl_output)
    jsonl_rows = {
        parsed["row"]["ticker"]: parsed["row"]["title"]
        for line in jsonl_output.getvalue().splitlines()
        if (parsed := json.loads(line))["table"] == "markets"
    }
    assert jsonl_rows == titles


def test_csv_export_refuses_unknown_table(tmp_path: Path) -> None:
    _, engine, _ = _new_store(tmp_path)

    with pytest.raises(CustodyError, match="unknown export table"):
        write_table_csv_export(engine, "not_a_table", io.StringIO())
