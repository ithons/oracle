from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import String, create_engine, inspect, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session

from oracle.core.types import ForecastPhase, VisibilityPhase
from oracle.llm.provider import LLMCallRecord
from oracle.orchestration.workflow import ForecastRunCheckpoint, RunExecutionMode
from oracle.persistence import migrations
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import MIGRATIONS, SchemaMigrationError
from oracle.persistence.models import (
    LLMCallRow,
    OperationKind,
    ProviderAttemptRow,
    ToolCallRow,
)
from oracle.persistence.repositories import (
    ForecastRunRepository,
    InspectionRepository,
    OperationRepository,
)
from oracle.persistence.session import (
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.tools.schemas import ToolExecutionResult, ToolRequest, ToolResultPayload

_STARTED_AT = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


def test_schema_sixteen_adds_exact_nullable_trace_correlations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The stub provider_attempts table is not a real journal, so stop before the v22 rebuild.
    monkeypatch.setattr(
        migrations,
        "MIGRATIONS",
        tuple(migration for migration in MIGRATIONS if migration.version <= 21),
    )
    engine = _version_fifteen_trace_engine()

    create_schema(engine)

    inspector = inspect(engine)
    for table_name in ("llm_calls", "tool_calls"):
        columns = {
            str(column["name"]): column
            for column in inspector.get_columns(table_name)
        }
        foreign_keys = inspector.get_foreign_keys(table_name)
        indexes = inspector.get_indexes(table_name)

        assert columns["provider_attempt_id"]["nullable"]
        column_type = columns["provider_attempt_id"]["type"]
        assert isinstance(column_type, String)
        assert column_type.length == 44
        assert any(
            foreign_key["constrained_columns"] == ["provider_attempt_id"]
            and foreign_key["referred_table"] == "provider_attempts"
            and foreign_key["referred_columns"] == ["attempt_id"]
            for foreign_key in foreign_keys
        )
        correlation_indexes = [
            index
            for index in indexes
            if "provider_attempt_id" in index["column_names"]
        ]
        assert len(correlation_indexes) == 1
        assert correlation_indexes[0]["name"] == (
            f"ix_{table_name}_provider_attempt_id"
        )
        assert correlation_indexes[0]["column_names"] == ["provider_attempt_id"]
        assert not correlation_indexes[0]["unique"]

    with engine.connect() as connection:
        migration = connection.execute(
            text("SELECT name FROM schema_migrations WHERE version = 16")
        ).scalar_one()
        llm_attempt = connection.exec_driver_sql(
            "SELECT provider_attempt_id FROM llm_calls"
        ).scalar_one()
        tool_attempt = connection.exec_driver_sql(
            "SELECT provider_attempt_id FROM tool_calls"
        ).scalar_one()

    assert migration == "provider_attempt_trace_correlation"
    assert llm_attempt is None
    assert tool_attempt is None


def test_schema_sixteen_rejects_a_preexisting_unbound_trace_column() -> None:
    engine = _version_fifteen_trace_engine(malformed_llm_column=True)

    with pytest.raises(SchemaMigrationError, match="unexpected foreign key"):
        create_schema(engine)


def test_trace_persistence_requires_attempts_from_the_same_run(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    with session_scope(factory) as session:
        first_attempt = _add_run_and_attempt(session, run_id="trace-run-a", hex_digit="a")
        tool_attempt = _add_firecrawl_attempt(
            session,
            run_id="trace-run-a",
            owner_operation_id="trace-operation-a",
            hex_digit="c",
        )
        second_attempt = _add_run_and_attempt(session, run_id="trace-run-b", hex_digit="b")

    with session_scope(factory) as session:
        repository = ForecastRunRepository(session, blob_store)
        with pytest.raises(ValueError, match="belongs to run 'trace-run-b'"):
            repository.save_llm_calls(
                run_id="trace-run-a",
                calls=(_llm_call(second_attempt),),
            )
        with pytest.raises(ValueError, match="unknown provider attempt"):
            repository.save_llm_calls(
                run_id="trace-run-a",
                calls=(_llm_call(f"pat_{'d' * 40}"),),
            )
        with pytest.raises(ValueError, match="belongs to run 'trace-run-b'"):
            repository.mark_failed(
                run_id="trace-run-a",
                failed_at=_STARTED_AT + timedelta(minutes=1),
                error_type="ExpectedFailure",
                error_message="reject cross-run tool trace",
                checkpoint=ForecastRunCheckpoint(
                    execution_mode=RunExecutionMode.LIVE,
                    tool_results=(_tool_result(second_attempt),),
                ),
            )

    with session_scope(factory) as session:
        repository = ForecastRunRepository(session, blob_store)
        repository.save_llm_calls(
            run_id="trace-run-a",
            calls=(_llm_call(first_attempt),),
        )
        repository.mark_failed(
            run_id="trace-run-a",
            failed_at=_STARTED_AT + timedelta(minutes=2),
            error_type="ExpectedFailure",
            error_message="persist correlated traces",
                checkpoint=ForecastRunCheckpoint(
                    execution_mode=RunExecutionMode.LIVE,
                    tool_results=(_tool_result(tool_attempt),),
                ),
            )

    with session_scope(factory) as session:
        llm_call = session.scalar(select(LLMCallRow))
        tool_call = session.scalar(select(ToolCallRow))
        detail = InspectionRepository(session).get_run_detail("trace-run-a")

    assert llm_call is not None
    assert llm_call.provider_attempt_id == first_attempt
    assert tool_call is not None
    assert tool_call.provider_attempt_id == tool_attempt
    assert detail is not None
    llm_payload = detail["llm_calls"]
    tool_payload = detail["tool_calls"]
    assert isinstance(llm_payload, list)
    assert isinstance(llm_payload[0], dict)
    assert llm_payload[0]["provider_attempt_id"] == first_attempt
    assert isinstance(tool_payload, list)
    assert isinstance(tool_payload[0], dict)
    assert tool_payload[0]["provider_attempt_id"] == tool_attempt


def test_trace_persistence_rejects_wrong_surfaces_and_attempt_reuse(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    with session_scope(factory) as session:
        llm_attempt = _add_run_and_attempt(
            session,
            run_id="trace-shape-run",
            hex_digit="e",
        )
        tool_attempt = _add_firecrawl_attempt(
            session,
            run_id="trace-shape-run",
            owner_operation_id="trace-operation-e",
            hex_digit="f",
        )

    with session_scope(factory) as session:
        repository = ForecastRunRepository(session, blob_store)
        with pytest.raises(ValueError, match="cannot correlate to an LLM call"):
            repository.save_llm_calls(
                run_id="trace-shape-run",
                calls=(_llm_call(tool_attempt),),
            )
        repository.save_llm_calls(
            run_id="trace-shape-run",
            calls=(_llm_call(llm_attempt),),
        )
        with pytest.raises(ValueError, match="already correlated"):
            repository.save_llm_calls(
                run_id="trace-shape-run",
                calls=(_llm_call(llm_attempt),),
            )

    with session_scope(factory) as session:
        repository = ForecastRunRepository(session, blob_store)
        with pytest.raises(ValueError, match="cannot correlate to tool 'web_search'"):
            repository.mark_failed(
                run_id="trace-shape-run",
                failed_at=_STARTED_AT + timedelta(minutes=1),
                error_type="ExpectedFailure",
                error_message="reject wrong trace surface",
                checkpoint=ForecastRunCheckpoint(
                    execution_mode=RunExecutionMode.LIVE,
                    tool_results=(_tool_result(llm_attempt),),
                ),
            )
        session.rollback()


def test_terminal_run_graph_still_rejects_correlated_trace_mutation(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        attempt_id = _add_run_and_attempt(
            session,
            run_id="sealed-correlated-run",
            hex_digit="d",
        )
        repository = ForecastRunRepository(session, BlobStore(tmp_path / "blobs"))
        repository.save_llm_calls(
            run_id="sealed-correlated-run",
            calls=(_llm_call(attempt_id),),
        )
        repository.mark_failed(
            run_id="sealed-correlated-run",
            failed_at=_STARTED_AT + timedelta(minutes=1),
            error_type="ExpectedFailure",
            error_message="seal graph",
        )

    with (
        pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
        engine.begin() as connection,
    ):
        connection.exec_driver_sql(
            "UPDATE llm_calls SET provider_attempt_id = NULL "
            "WHERE run_id = 'sealed-correlated-run'"
        )


def _version_fifteen_trace_engine(*, malformed_llm_column: bool = False) -> Engine:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    llm_correlation = (
        ", provider_attempt_id VARCHAR(44)" if malformed_llm_column else ""
    )
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.execute(
            text(
                "INSERT INTO schema_migrations (version, name, applied_at) "
                "VALUES (:version, :name, '2026-07-31 12:00:00')"
            ),
            [
                {"version": migration.version, "name": migration.name}
                for migration in MIGRATIONS
                if migration.version <= 15
            ],
        )
        connection.exec_driver_sql(
            "CREATE TABLE provider_attempts (attempt_id VARCHAR(44) PRIMARY KEY)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER"
            f"{llm_correlation})"
        )
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, run_id VARCHAR(64))"
        )
        connection.exec_driver_sql(
            "INSERT INTO llm_calls (run_id, sequence) VALUES ('legacy-run', 1)"
        )
        connection.exec_driver_sql(
            "INSERT INTO tool_calls (id, run_id) VALUES ('legacy-tool', 'legacy-run')"
        )
    return engine


def _add_run_and_attempt(
    session: Session,
    *,
    run_id: str,
    hex_digit: str,
) -> str:
    repository = ForecastRunRepository(session)
    repository.start_run(
        run_id=run_id,
        requested_market=f"KXTRACE-{hex_digit}",
        config_hash=hex_digit * 64,
        started_at=_STARTED_AT,
        execution_mode=RunExecutionMode.LIVE,
    )
    operation_id = f"trace-operation-{hex_digit}"
    OperationRepository(session).submit(
        operation_id=operation_id,
        kind=OperationKind.FORECAST,
        idempotency_key=f"trace-operation-key-{hex_digit}",
        request={},
        run_id=run_id,
        created_at=_STARTED_AT,
    )
    attempt_id = f"pat_{hex_digit * 40}"
    session.add(
        ProviderAttemptRow(
            attempt_id=attempt_id,
            idempotency_key_hash=hex_digit * 64,
            start_hash=hex_digit * 64,
            schema_version="oracle.provider-attempt.start.v1",
            owner_operation_id=operation_id,
            run_id=run_id,
            provider="vertex",
            model="gemini-3.6-flash",
            provider_operation="generate_content",
            authorization_scope_hash=hex_digit * 64,
            authorized_request_limit=1,
            authorized_firecrawl_credit_estimate=None,
            authorized_firecrawl_credit_limit=None,
            authorized_at=_STARTED_AT,
            started_at=_STARTED_AT,
            recorded_at=_STARTED_AT,
            metadata_json={},
        )
    )
    session.flush()
    return attempt_id


def _llm_call(provider_attempt_id: str) -> LLMCallRecord:
    return LLMCallRecord(
        sequence=1,
        provider_attempt_id=provider_attempt_id,
        prompt_name="trace-correlation",
        prompt_version="1",
        provider="vertex-gemini",
        model="gemini-3.6-flash",
        input_hash="e" * 64,
        output_hash="f" * 64,
        latency_ms=5,
        provider_request_count=1,
        status="completed",
    )


def _add_firecrawl_attempt(
    session: Session,
    *,
    run_id: str,
    owner_operation_id: str,
    hex_digit: str,
) -> str:
    attempt_id = f"pat_{hex_digit * 40}"
    session.add(
        ProviderAttemptRow(
            attempt_id=attempt_id,
            idempotency_key_hash=hex_digit * 64,
            start_hash=hex_digit * 64,
            schema_version="oracle.provider-attempt.start.v1",
            owner_operation_id=owner_operation_id,
            run_id=run_id,
            provider="firecrawl",
            model=None,
            provider_operation="search",
            authorization_scope_hash=hex_digit * 64,
            authorized_request_limit=1,
            authorized_firecrawl_credit_estimate=2,
            authorized_firecrawl_credit_limit=2,
            authorized_at=_STARTED_AT,
            started_at=_STARTED_AT,
            recorded_at=_STARTED_AT,
            metadata_json={"tool_id": "web_search"},
        )
    )
    session.flush()
    return attempt_id


def _tool_result(provider_attempt_id: str) -> ToolExecutionResult:
    return ToolExecutionResult(
        request=ToolRequest(
            request_id="trace-search",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="trace correlation",
        ),
        provider_attempt_id=provider_attempt_id,
        visibility=VisibilityPhase.BLIND,
        cache_key="trace-search-cache",
        cached=False,
        latency_ms=7,
        artifact_hash=None,
        payload=ToolResultPayload(raw_output={"provider": "firecrawl"}),
    )
