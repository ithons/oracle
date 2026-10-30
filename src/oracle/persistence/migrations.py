from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from sqlalchemy import (
    Column,
    Connection,
    Integer,
    MetaData,
    String,
    Table,
    func,
    inspect,
    select,
)
from sqlalchemy.schema import CreateIndex, CreateTable

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_iso_or_none, utc_now
from oracle.core.types import JsonValue, StageStatus
from oracle.persistence.datetime_type import UTCDateTime
from oracle.persistence.integrity import build_operation_event_hash
from oracle.persistence.models import (
    Base,
    OperationEventKind,
    OperationKind,
    OperationStatus,
)

_MIGRATION_METADATA = MetaData()
_SCHEMA_MIGRATIONS = Table(
    "schema_migrations",
    _MIGRATION_METADATA,
    Column("version", Integer, primary_key=True),
    Column("name", String(128), nullable=False, unique=True),
    Column("applied_at", UTCDateTime(), nullable=False),
)


class SchemaMigrationError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    upgrade: Callable[[Connection], None]


@dataclass(frozen=True, slots=True)
class SQLiteTriggerDefinition:
    name: str
    sql: str


@dataclass(slots=True)
class _LegacyOperationReplay:
    status: OperationStatus
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None
    cancel_requested_at: datetime | None = None
    acknowledged_at: datetime | None = None
    error_type: str | None = None
    error_message: str | None = None
    current_stage: str | None = None
    retry_of_operation_id: str | None = None
    retried_by_operation_id: str | None = None
    run_id: str | None = None
    run_id_bound: bool = False
    result_hash: str | None = None
    result_hash_bound: bool = False


def _create_initial_schema(connection: Connection) -> None:
    Base.metadata.create_all(connection)


def _add_market_reveal_purpose(connection: Connection) -> None:
    inspector = inspect(connection)
    if "market_reveals" not in inspector.get_table_names():
        raise SchemaMigrationError("market_reveals is missing from a version 1 database")
    column_names = {column["name"] for column in inspector.get_columns("market_reveals")}
    if "purpose" in column_names:
        return
    connection.exec_driver_sql(
        "ALTER TABLE market_reveals ADD COLUMN purpose VARCHAR(32) NOT NULL DEFAULT 'forecast'"
    )


def _add_durable_operations_and_research_coverage(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "research_tasks" not in table_names:
        raise SchemaMigrationError("research_tasks is missing from a version 2 database")

    research_columns = {str(column["name"]) for column in inspector.get_columns("research_tasks")}
    if "coverage_json" not in research_columns:
        connection.exec_driver_sql("ALTER TABLE research_tasks ADD COLUMN coverage_json JSON")

    Base.metadata.tables["operations"].create(connection, checkfirst=True)
    Base.metadata.tables["operation_events"].create(connection, checkfirst=True)


def _add_truthful_execution_provenance(connection: Connection) -> None:
    inspector = inspect(connection)
    required_tables = {"forecast_runs", "agent_runs", "critiques", "llm_calls", "agents"}
    table_names = set(inspector.get_table_names())
    missing_tables = required_tables - table_names
    if missing_tables:
        missing = ", ".join(sorted(missing_tables))
        raise SchemaMigrationError(f"version 3 database is missing provenance tables: {missing}")

    additions = {
        "forecast_runs": ("execution_mode VARCHAR(32) NOT NULL DEFAULT 'unspecified'",),
        "agent_runs": (
            "generation_mode VARCHAR(32) NOT NULL DEFAULT 'unknown'",
            "llm_call_sequence INTEGER",
            "agent_spec_hash VARCHAR(64)",
        ),
        "critiques": (
            "generation_mode VARCHAR(32) NOT NULL DEFAULT 'unknown'",
            "llm_call_sequence INTEGER",
        ),
        "llm_calls": ("metadata_json JSON NOT NULL DEFAULT '{}'",),
    }
    for table_name, definitions in additions.items():
        columns = {str(column["name"]) for column in inspector.get_columns(table_name)}
        for definition in definitions:
            column_name = definition.split(maxsplit=1)[0]
            if column_name not in columns:
                connection.exec_driver_sql(f"ALTER TABLE {table_name} ADD COLUMN {definition}")

    connection.exec_driver_sql(
        "UPDATE agent_runs SET model = NULL, latency_ms = NULL "
        "WHERE generation_mode = 'unknown' AND model = 'deterministic' AND latency_ms = 0"
    )
    connection.exec_driver_sql(
        "UPDATE agents SET version = 'unknown' WHERE version = 'deterministic-v1'"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_forecast_runs_execution_mode "
        "ON forecast_runs (execution_mode)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_agent_runs_generation_mode ON agent_runs (generation_mode)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_critiques_generation_mode ON critiques (generation_mode)"
    )


def _add_research_quality_truth_gate(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "forecast_runs" not in table_names:
        raise SchemaMigrationError("forecast_runs is missing from a version 4 database")

    Base.metadata.tables["research_quality_reports"].create(connection, checkfirst=True)

    if "evidence_claims" in table_names:
        claim_columns = {str(column["name"]) for column in inspector.get_columns("evidence_claims")}
        additions = {
            "supporting_excerpt": "TEXT NOT NULL DEFAULT ''",
            "excerpt_verified": "INTEGER NOT NULL DEFAULT 0",
            "provenance_issue": "VARCHAR(32)",
        }
        for column_name, definition in additions.items():
            if column_name not in claim_columns:
                connection.exec_driver_sql(
                    f"ALTER TABLE evidence_claims ADD COLUMN {column_name} {definition}"
                )
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS ix_evidence_claims_provenance_issue "
            "ON evidence_claims (provenance_issue)"
        )

    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_research_quality_reports_status "
        "ON research_quality_reports (status)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_research_quality_reports_generated_at "
        "ON research_quality_reports (generated_at)"
    )


def _add_operation_lifecycle(connection: Connection) -> None:
    inspector = inspect(connection)
    if "operations" not in inspector.get_table_names():
        raise SchemaMigrationError("operations is missing from a version 5 database")

    columns = {str(column["name"]) for column in inspector.get_columns("operations")}
    if "acknowledged_at" not in columns:
        connection.exec_driver_sql("ALTER TABLE operations ADD COLUMN acknowledged_at DATETIME")
    if "retry_of_operation_id" not in columns:
        connection.exec_driver_sql(
            "ALTER TABLE operations ADD COLUMN retry_of_operation_id VARCHAR(64) "
            "REFERENCES operations(id)"
        )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_operations_acknowledged_at ON operations (acknowledged_at)"
    )
    connection.exec_driver_sql(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_operations_retry_of_operation_id "
        "ON operations (retry_of_operation_id)"
    )


def _add_outcome_observation_history(connection: Connection) -> None:
    inspector = inspect(connection)
    if "outcomes" not in inspector.get_table_names():
        raise SchemaMigrationError("outcomes is missing from a version 6 database")

    Base.metadata.tables["outcome_observations"].create(connection, checkfirst=True)
    outcome_columns = {str(column["name"]): column for column in inspector.get_columns("outcomes")}
    check_names = {
        str(check["name"])
        for check in inspector.get_check_constraints("outcomes")
        if check.get("name") is not None
    }
    schema_is_current = (
        "accepted_observation_id" in outcome_columns
        and not bool(outcome_columns["accepted_observation_id"]["nullable"])
        and "accepted_at" in outcome_columns
        and not bool(outcome_columns["accepted_at"]["nullable"])
        and "ck_outcome_binary" in check_names
    )

    migrated_at = utc_now()
    migrated_at_storage = migrated_at.isoformat()
    if not schema_is_current:
        legacy_rows = connection.exec_driver_sql(
            "SELECT market_ticker, outcome, resolved_at, settlement_payload "
            "FROM outcomes ORDER BY market_ticker"
        ).all()
        normalized_rows: list[tuple[str, int, datetime, object, str]] = []
        for market_ticker, raw_outcome, raw_resolved_at, settlement_payload in legacy_rows:
            if type(raw_outcome) is not int or raw_outcome not in {0, 1}:
                raise SchemaMigrationError(
                    f"legacy outcome for {market_ticker!r} is not exactly binary: {raw_outcome!r}"
                )
            outcome = raw_outcome
            resolved_at = _migration_datetime(raw_resolved_at)
            if resolved_at > migrated_at:
                raise SchemaMigrationError(
                    f"legacy outcome for {market_ticker!r} resolves after migration time"
                )
            ticker = str(market_ticker)
            observation_id = f"legacy:{ticker}"
            normalized_rows.append(
                (ticker, outcome, resolved_at, settlement_payload, observation_id)
            )
            connection.exec_driver_sql(
                "INSERT INTO outcome_observations ("
                "id, operation_id, market_ticker, payload_ticker, provider, "
                "endpoint_tier, attempted_at, fetched_at, http_status, fetch_status, "
                "provider_status, observed_outcome, provider_resolved_at, "
                "payload_artifact_hash, disposition, issue"
                ") VALUES (?, NULL, ?, ?, NULL, NULL, ?, ?, NULL, NULL, "
                "'legacy_import', ?, ?, NULL, 'accepted', NULL)",
                (
                    observation_id,
                    ticker,
                    ticker,
                    migrated_at_storage,
                    migrated_at_storage,
                    outcome,
                    resolved_at.isoformat(),
                ),
            )

        connection.exec_driver_sql("DROP TABLE IF EXISTS outcomes_v7")
        connection.exec_driver_sql(
            "CREATE TABLE outcomes_v7 ("
            "market_ticker VARCHAR(128) NOT NULL PRIMARY KEY "
            "REFERENCES markets(ticker), "
            "resolved_at DATETIME NOT NULL, "
            "outcome INTEGER NOT NULL, "
            "accepted_observation_id VARCHAR(160) NOT NULL "
            "REFERENCES outcome_observations(id), "
            "accepted_at DATETIME NOT NULL, "
            "settlement_payload JSON NOT NULL, "
            "CONSTRAINT ck_outcome_binary CHECK (outcome IN (0, 1)))"
        )
        for ticker, outcome, resolved_at, settlement_payload, observation_id in normalized_rows:
            connection.exec_driver_sql(
                "INSERT INTO outcomes_v7 ("
                "market_ticker, resolved_at, outcome, accepted_observation_id, "
                "accepted_at, settlement_payload"
                ") VALUES (?, ?, ?, ?, ?, ?)",
                (
                    ticker,
                    resolved_at.isoformat(),
                    outcome,
                    observation_id,
                    migrated_at_storage,
                    settlement_payload if settlement_payload is not None else "{}",
                ),
            )
        connection.exec_driver_sql("DROP TABLE outcomes")
        connection.exec_driver_sql("ALTER TABLE outcomes_v7 RENAME TO outcomes")

    connection.exec_driver_sql(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_outcomes_accepted_observation_id "
        "ON outcomes (accepted_observation_id)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_outcomes_resolved_at ON outcomes (resolved_at)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_outcomes_accepted_at ON outcomes (accepted_at)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_outcome_observations_market_attempted "
        "ON outcome_observations (market_ticker, attempted_at)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_outcome_observations_disposition "
        "ON outcome_observations (disposition)"
    )
    for table in ("outcome_observations", "outcomes"):
        connection.exec_driver_sql(
            f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_update "
            f"BEFORE UPDATE ON {table} BEGIN "
            f"SELECT RAISE(ABORT, '{table} is append-only'); END"
        )
        connection.exec_driver_sql(
            f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_delete "
            f"BEFORE DELETE ON {table} BEGIN "
            f"SELECT RAISE(ABORT, '{table} is append-only'); END"
        )


def _migration_datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise SchemaMigrationError(
                f"legacy outcome has an invalid resolution timestamp: {value!r}"
            ) from exc
    else:
        raise SchemaMigrationError(f"legacy outcome has an invalid resolution timestamp: {value!r}")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _add_append_only_evaluation_records(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "aggregations" in table_names:
        aggregation_columns = {
            str(column["name"]) for column in inspector.get_columns("aggregations")
        }
        if "payload" not in aggregation_columns:
            connection.exec_driver_sql("ALTER TABLE aggregations ADD COLUMN payload JSON")

    Base.metadata.tables["evaluation_records"].create(connection, checkfirst=True)
    if connection.dialect.name != "sqlite":
        return

    table_names = set(inspect(connection).get_table_names())
    if "evaluations" in table_names:
        for operation in ("INSERT", "UPDATE", "DELETE"):
            suffix = operation.casefold()
            connection.exec_driver_sql(
                f"CREATE TRIGGER IF NOT EXISTS trg_evaluations_no_{suffix} "
                f"BEFORE {operation} ON evaluations BEGIN "
                "SELECT RAISE(ABORT, 'legacy evaluations are read-only'); END"
            )
    for table in {"evaluation_records", "policy_evaluations"} & table_names:
        for operation in ("UPDATE", "DELETE"):
            suffix = operation.casefold()
            connection.exec_driver_sql(
                f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_{suffix} "
                f"BEFORE {operation} ON {table} BEGIN "
                f"SELECT RAISE(ABORT, '{table} is append-only'); END"
            )


def _add_operation_result_integrity(connection: Connection) -> None:
    inspector = inspect(connection)
    if "operations" not in inspector.get_table_names():
        raise SchemaMigrationError("operations is missing from a version 8 database")
    columns = {str(column["name"]) for column in inspector.get_columns("operations")}
    if "result_hash" not in columns:
        connection.exec_driver_sql("ALTER TABLE operations ADD COLUMN result_hash VARCHAR(64)")
    if "result_payload" not in columns:
        return
    operations = Base.metadata.tables["operations"]
    rows = connection.execute(
        select(operations.c.id, operations.c.result_payload).where(
            operations.c.result_payload.is_not(None)
        )
    )
    for operation_id, result_payload in rows:
        if not isinstance(result_payload, dict):
            raise SchemaMigrationError(
                f"operation {operation_id!r} has a non-object result payload"
            )
        connection.execute(
            operations.update()
            .where(operations.c.id == operation_id)
            .values(result_hash=sha256_json(result_payload))
        )


def _add_hash_chained_operation_events(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "operations" not in table_names:
        raise SchemaMigrationError("operations is missing from a version 9 database")
    if "operation_events" not in table_names:
        operations = Base.metadata.tables["operations"]
        operation_count = connection.execute(
            select(func.count()).select_from(operations)
        ).scalar_one()
        if operation_count:
            raise SchemaMigrationError(
                "operation_events is missing from a non-empty version 9 database"
            )
        Base.metadata.tables["operation_events"].create(connection)
        inspector = inspect(connection)
    columns = {str(column["name"]) for column in inspector.get_columns("operation_events")}
    if "previous_hash" not in columns:
        connection.exec_driver_sql(
            "ALTER TABLE operation_events ADD COLUMN previous_hash VARCHAR(64)"
        )
    if "event_hash" not in columns:
        connection.exec_driver_sql("ALTER TABLE operation_events ADD COLUMN event_hash VARCHAR(64)")

    events = Base.metadata.tables["operation_events"]
    rows = connection.execute(
        select(
            events.c.operation_id,
            events.c.sequence,
            events.c.event_kind,
            events.c.operation_status,
            events.c.stage_name,
            events.c.stage_status,
            events.c.payload,
            events.c.created_at,
        ).order_by(events.c.operation_id, events.c.sequence)
    ).all()
    previous_operation_id: str | None = None
    previous_hash: str | None = None
    expected_sequence = 1
    for row in rows:
        operation_id = str(row.operation_id)
        sequence = int(row.sequence)
        if operation_id != previous_operation_id:
            previous_operation_id = operation_id
            previous_hash = None
            expected_sequence = 1
        if sequence != expected_sequence:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event history has a sequence gap"
            )
        if not isinstance(row.payload, dict):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has a non-object payload"
            )
        if not isinstance(row.created_at, datetime):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid timestamp"
            )
        event_hash = build_operation_event_hash(
            operation_id=operation_id,
            sequence=sequence,
            event_kind=str(row.event_kind),
            operation_status=(
                str(row.operation_status) if row.operation_status is not None else None
            ),
            stage_name=str(row.stage_name) if row.stage_name is not None else None,
            stage_status=str(row.stage_status) if row.stage_status is not None else None,
            payload={str(key): value for key, value in row.payload.items()},
            created_at=row.created_at,
            previous_hash=previous_hash,
        )
        connection.execute(
            events.update()
            .where(
                events.c.operation_id == operation_id,
                events.c.sequence == sequence,
            )
            .values(previous_hash=previous_hash, event_hash=event_hash)
        )
        previous_hash = event_hash
        expected_sequence += 1

    if connection.dialect.name != "sqlite":
        return
    connection.exec_driver_sql(
        "CREATE TRIGGER IF NOT EXISTS trg_operation_events_no_update "
        "BEFORE UPDATE ON operation_events BEGIN "
        "SELECT RAISE(ABORT, 'operation_events is append-only'); END"
    )
    connection.exec_driver_sql(
        "CREATE TRIGGER IF NOT EXISTS trg_operation_events_no_delete "
        "BEFORE DELETE ON operation_events BEGIN "
        "SELECT RAISE(ABORT, 'operation_events is append-only'); END"
    )
    connection.exec_driver_sql(
        "CREATE TRIGGER IF NOT EXISTS trg_operation_events_linear_insert "
        "BEFORE INSERT ON operation_events WHEN "
        "NEW.sequence != COALESCE((SELECT MAX(sequence) + 1 FROM operation_events "
        "WHERE operation_id = NEW.operation_id), 1) OR "
        "NEW.previous_hash IS NOT (SELECT event_hash FROM operation_events "
        "WHERE operation_id = NEW.operation_id AND sequence = NEW.sequence - 1) OR "
        "NEW.event_hash IS NULL OR length(NEW.event_hash) != 64 "
        "BEGIN SELECT RAISE(ABORT, 'operation event chain is invalid'); END"
    )


def _add_durable_tool_call_payloads(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "tool_calls" not in table_names:
        raise SchemaMigrationError("tool_calls is missing from a version 10 database")
    if "llm_calls" not in table_names:
        raise SchemaMigrationError("llm_calls is missing from a version 10 database")
    legacy_tool_calls = connection.exec_driver_sql("SELECT COUNT(*) FROM tool_calls").scalar_one()
    if legacy_tool_calls:
        raise SchemaMigrationError(
            "version 10 tool-call hashes have no guaranteed durable payloads; "
            "initialize a fresh database before upgrading"
        )
    tool_columns = {str(column["name"]) for column in inspector.get_columns("tool_calls")}
    if "cached" not in tool_columns:
        connection.exec_driver_sql(
            "ALTER TABLE tool_calls ADD COLUMN cached INTEGER NOT NULL DEFAULT 0"
        )
    if "succeeded" not in tool_columns:
        connection.exec_driver_sql(
            "ALTER TABLE tool_calls ADD COLUMN succeeded INTEGER NOT NULL DEFAULT 1"
        )
    llm_columns = {str(column["name"]) for column in inspector.get_columns("llm_calls")}
    if "provider_request_count" not in llm_columns:
        connection.exec_driver_sql(
            "ALTER TABLE llm_calls ADD COLUMN provider_request_count INTEGER "
            "CHECK (provider_request_count IS NULL OR provider_request_count >= 0)"
        )


def _revalidate_legacy_outcomes(connection: Connection) -> None:
    table_names = set(inspect(connection).get_table_names())
    required_tables = {"outcome_observations", "outcomes"}
    missing_tables = required_tables - table_names
    if missing_tables:
        missing = ", ".join(sorted(missing_tables))
        raise SchemaMigrationError(f"version 11 database is missing outcome tables: {missing}")

    sqlite = connection.dialect.name == "sqlite"
    if sqlite:
        for table in ("outcome_observations", "outcomes"):
            connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS trg_{table}_no_update")
            connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS trg_{table}_no_delete")
        for table in ("evaluation_records", "policy_evaluations", "evaluations"):
            if table in table_names:
                connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS trg_{table}_no_delete")

    legacy_filter = (
        "id = 'legacy:' || market_ticker "
        "AND operation_id IS NULL "
        "AND payload_ticker = market_ticker "
        "AND provider IS NULL "
        "AND endpoint_tier IS NULL "
        "AND http_status IS NULL "
        "AND fetch_status IS NULL "
        "AND provider_status = 'legacy_import' "
        "AND payload_artifact_hash IS NULL "
        "AND disposition = 'accepted' "
        "AND issue IS NULL"
    )
    legacy_observation_ids = f"SELECT id FROM outcome_observations WHERE {legacy_filter}"
    legacy_market_tickers = f"SELECT market_ticker FROM outcome_observations WHERE {legacy_filter}"
    if "evaluation_records" in table_names:
        evaluation_count = connection.exec_driver_sql(
            "SELECT COUNT(*) FROM evaluation_records WHERE outcome_observation_id IN ("
            f"{legacy_observation_ids})"
        ).scalar_one()
        if evaluation_count:
            connection.exec_driver_sql(
                "DELETE FROM evaluation_records WHERE outcome_observation_id IN ("
                f"{legacy_observation_ids})"
            )
    if "policy_evaluations" in table_names:
        policy_count = connection.exec_driver_sql(
            "SELECT COUNT(*) FROM policy_evaluations WHERE market_ticker IN ("
            f"{legacy_market_tickers})"
        ).scalar_one()
        if policy_count:
            connection.exec_driver_sql(
                f"DELETE FROM policy_evaluations WHERE market_ticker IN ({legacy_market_tickers})"
            )
    if "evaluations" in table_names and "forecast_runs" in table_names:
        legacy_evaluation_count = connection.exec_driver_sql(
            "SELECT COUNT(*) FROM evaluations WHERE run_id IN ("
            "SELECT id FROM forecast_runs WHERE market_ticker IN ("
            f"{legacy_market_tickers}))"
        ).scalar_one()
        if legacy_evaluation_count:
            connection.exec_driver_sql(
                "DELETE FROM evaluations WHERE run_id IN ("
                "SELECT id FROM forecast_runs WHERE market_ticker IN ("
                f"{legacy_market_tickers}))"
            )
    connection.exec_driver_sql(
        f"DELETE FROM outcomes WHERE accepted_observation_id IN ({legacy_observation_ids})"
    )
    connection.exec_driver_sql(
        "UPDATE outcome_observations SET "
        "payload_ticker = NULL, fetched_at = NULL, observed_outcome = NULL, "
        "provider_resolved_at = NULL, disposition = 'rejected', "
        "issue = 'invalid_payload' WHERE "
        f"{legacy_filter}"
    )

    if sqlite:
        for table in ("outcome_observations", "outcomes"):
            connection.exec_driver_sql(
                f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_update "
                f"BEFORE UPDATE ON {table} BEGIN "
                f"SELECT RAISE(ABORT, '{table} is append-only'); END"
            )
            connection.exec_driver_sql(
                f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_delete "
                f"BEFORE DELETE ON {table} BEGIN "
                f"SELECT RAISE(ABORT, '{table} is append-only'); END"
            )
        for table in ("evaluation_records", "policy_evaluations"):
            if table in table_names:
                connection.exec_driver_sql(
                    f"CREATE TRIGGER IF NOT EXISTS trg_{table}_no_delete "
                    f"BEFORE DELETE ON {table} BEGIN "
                    f"SELECT RAISE(ABORT, '{table} is append-only'); END"
                )
        if "evaluations" in table_names:
            connection.exec_driver_sql(
                "CREATE TRIGGER IF NOT EXISTS trg_evaluations_no_delete "
                "BEFORE DELETE ON evaluations BEGIN "
                "SELECT RAISE(ABORT, 'legacy evaluations are read-only'); END"
            )


def _add_canonical_operation_projections(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    required_tables = {"operations", "operation_events"}
    missing_tables = required_tables - table_names
    if missing_tables:
        missing = ", ".join(sorted(missing_tables))
        raise SchemaMigrationError(f"version 12 database is missing operation tables: {missing}")

    required_operation_columns = {
        "id",
        "kind",
        "status",
        "idempotency_key",
        "request_hash",
        "request_payload",
        "result_hash",
        "result_payload",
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
    }
    operation_columns = {str(column["name"]) for column in inspector.get_columns("operations")}
    missing_operation_columns = required_operation_columns - operation_columns
    if missing_operation_columns:
        missing = ", ".join(sorted(missing_operation_columns))
        raise SchemaMigrationError(f"version 12 operations table is missing columns: {missing}")

    required_event_columns = {
        "operation_id",
        "sequence",
        "event_kind",
        "operation_status",
        "stage_name",
        "stage_status",
        "payload",
        "created_at",
        "previous_hash",
        "event_hash",
    }
    event_columns = {str(column["name"]) for column in inspector.get_columns("operation_events")}
    missing_event_columns = required_event_columns - event_columns
    if missing_event_columns:
        missing = ", ".join(sorted(missing_event_columns))
        raise SchemaMigrationError(
            f"version 12 operation_events table is missing columns: {missing}"
        )

    operations = Base.metadata.tables["operations"]
    events = Base.metadata.tables["operation_events"]
    operation_rows = (
        connection.execute(select(operations).order_by(operations.c.id)).mappings().all()
    )
    operation_by_id: dict[str, dict[str, object]] = {
        str(row["id"]): dict(row) for row in operation_rows
    }

    children_by_parent: dict[str, list[str]] = {}
    for operation_id, row in operation_by_id.items():
        retry_parent = _migration_optional_string(
            row,
            "retry_of_operation_id",
            operation_id=operation_id,
        )
        if retry_parent is None:
            continue
        if retry_parent == operation_id or retry_parent not in operation_by_id:
            raise SchemaMigrationError(f"operation {operation_id!r} has an invalid retry parent")
        children_by_parent.setdefault(retry_parent, []).append(operation_id)
    for operation_id, children in children_by_parent.items():
        if len(children) != 1:
            raise SchemaMigrationError(f"operation {operation_id!r} has multiple retry successors")
    _validate_retry_ancestry(operation_by_id)

    event_tails: dict[str, tuple[int, str]] = {}
    retry_markers: dict[str, list[str]] = {}
    legacy_replays: dict[str, _LegacyOperationReplay] = {}
    previous_operation_id: str | None = None
    previous_hash: str | None = None
    expected_sequence = 1
    event_rows = connection.execute(
        select(events).order_by(events.c.operation_id, events.c.sequence)
    ).mappings()
    for event_row in event_rows:
        operation_id = str(event_row["operation_id"])
        if operation_id not in operation_by_id:
            raise SchemaMigrationError(
                f"operation event history references unknown operation {operation_id!r}"
            )
        if operation_id != previous_operation_id:
            previous_operation_id = operation_id
            previous_hash = None
            expected_sequence = 1
        sequence = event_row["sequence"]
        if not isinstance(sequence, int) or sequence != expected_sequence:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event history has a sequence gap"
            )
        payload = event_row["payload"]
        if not isinstance(payload, dict):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has a non-object payload"
            )
        event_payload = cast(dict[str, JsonValue], payload)
        if event_payload.get("action") == "projection_snapshot":
            raise SchemaMigrationError(
                f"operation {operation_id!r} already has a projection snapshot"
            )
        created_at = event_row["created_at"]
        if not isinstance(created_at, datetime):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid timestamp"
            )
        stored_previous_hash = event_row["previous_hash"]
        stored_event_hash = event_row["event_hash"]
        if stored_previous_hash != previous_hash or not isinstance(
            stored_event_hash,
            str,
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} failed its hash chain"
            )
        expected_hash = build_operation_event_hash(
            operation_id=operation_id,
            sequence=sequence,
            event_kind=str(event_row["event_kind"]),
            operation_status=(
                str(event_row["operation_status"])
                if event_row["operation_status"] is not None
                else None
            ),
            stage_name=(
                str(event_row["stage_name"]) if event_row["stage_name"] is not None else None
            ),
            stage_status=(
                str(event_row["stage_status"]) if event_row["stage_status"] is not None else None
            ),
            payload=event_payload,
            created_at=created_at,
            previous_hash=previous_hash,
        )
        if stored_event_hash != expected_hash:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} failed its hash chain"
            )
        legacy_replays[operation_id] = _replay_legacy_operation_event(
            operation_id=operation_id,
            prior=legacy_replays.get(operation_id),
            event_row=dict(event_row),
            payload=event_payload,
        )
        if event_payload.get("action") == "retried":
            successor_id = event_payload.get("retried_by_operation_id")
            if not isinstance(successor_id, str) or not successor_id:
                raise SchemaMigrationError(
                    f"operation {operation_id!r} has an invalid historical retry marker"
                )
            retry_markers.setdefault(operation_id, []).append(successor_id)
        previous_hash = stored_event_hash
        event_tails[operation_id] = (sequence, stored_event_hash)
        expected_sequence += 1

    for operation_id in operation_by_id:
        if operation_id not in event_tails:
            raise SchemaMigrationError(f"operation {operation_id!r} has no event history")
        _validate_legacy_operation_replay(
            operation_id=operation_id,
            row=operation_by_id[operation_id],
            replay=legacy_replays[operation_id],
        )
        children = children_by_parent.get(operation_id, [])
        markers = retry_markers.get(operation_id, [])
        if markers != children:
            raise SchemaMigrationError(
                f"operation {operation_id!r} historical retry marker disagrees "
                "with its retry successor"
            )

    snapshot_at = utc_now()
    for operation_id, row in operation_by_id.items():
        children = children_by_parent.get(operation_id, [])
        successor_id = children[0] if children else None
        payload = _migration_operation_projection_payload(
            row,
            retried_by_operation_id=successor_id,
        )
        previous_sequence, previous_event_hash = event_tails[operation_id]
        sequence = previous_sequence + 1
        operation_status = str(row["status"])
        event_hash = build_operation_event_hash(
            operation_id=operation_id,
            sequence=sequence,
            event_kind="status",
            operation_status=operation_status,
            stage_name=None,
            stage_status=None,
            payload=payload,
            created_at=snapshot_at,
            previous_hash=previous_event_hash,
        )
        connection.execute(
            events.insert().values(
                operation_id=operation_id,
                sequence=sequence,
                event_kind="status",
                operation_status=operation_status,
                stage_name=None,
                stage_status=None,
                payload=payload,
                created_at=snapshot_at,
                previous_hash=previous_event_hash,
                event_hash=event_hash,
            )
        )


def _replay_legacy_operation_event(
    *,
    operation_id: str,
    prior: _LegacyOperationReplay | None,
    event_row: Mapping[str, object],
    payload: Mapping[str, JsonValue],
) -> _LegacyOperationReplay:
    sequence = event_row["sequence"]
    raw_event_kind = event_row["event_kind"]
    raw_event_status = event_row["operation_status"]
    if not isinstance(raw_event_kind, str) or not isinstance(raw_event_status, str):
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid event identity"
        )
    try:
        event_kind = OperationEventKind(raw_event_kind)
        event_status = OperationStatus(raw_event_status)
    except ValueError as exc:
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid event identity"
        ) from exc
    created_at = _legacy_event_datetime(
        event_row["created_at"],
        operation_id=operation_id,
        sequence=sequence,
    )

    if event_kind is OperationEventKind.STAGE:
        if prior is None:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event history does not begin queued"
            )
        stage_name = event_row["stage_name"]
        stage_status = event_row["stage_status"]
        if not isinstance(stage_status, str):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid stage status"
            )
        try:
            parsed_stage_status = StageStatus(stage_status)
        except ValueError as exc:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid stage status"
            ) from exc
        if (
            not isinstance(stage_name, str)
            or not stage_name
            or event_status is not prior.status
            or prior.status not in {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED}
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid stage shape"
            )
        del parsed_stage_status
        prior.current_stage = stage_name
        return prior

    if event_row["stage_name"] is not None or event_row["stage_status"] is not None:
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid status shape"
        )
    if prior is None:
        if event_status is not OperationStatus.QUEUED:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event history does not begin queued"
            )
        _validate_legacy_event_keys(
            operation_id=operation_id,
            sequence=sequence,
            payload=payload,
            allowed={"retry_of_operation_id"},
        )
        retry_parent: str | None = None
        if "retry_of_operation_id" in payload:
            raw_retry_parent = payload["retry_of_operation_id"]
            if not isinstance(raw_retry_parent, str) or not raw_retry_parent:
                raise SchemaMigrationError(
                    f"operation {operation_id!r} has an invalid historical retry parent"
                )
            retry_parent = raw_retry_parent
        return _LegacyOperationReplay(
            status=OperationStatus.QUEUED,
            created_at=created_at,
            retry_of_operation_id=retry_parent,
        )

    action = payload.get("action")
    if action == "run_linked":
        _validate_legacy_event_keys(
            operation_id=operation_id,
            sequence=sequence,
            payload=payload,
            allowed={"action", "run_id"},
            required={"action", "run_id"},
        )
        run_id = payload["run_id"]
        if (
            event_status is not prior.status
            or prior.status not in {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED}
            or not isinstance(run_id, str)
            or not run_id
            or prior.run_id_bound
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid run link"
            )
        prior.run_id = run_id
        prior.run_id_bound = True
        return prior
    if action == "acknowledged":
        _validate_legacy_event_keys(
            operation_id=operation_id,
            sequence=sequence,
            payload=payload,
            allowed={"action"},
            required={"action"},
        )
        if (
            event_status is not prior.status
            or not prior.status.is_terminal
            or prior.acknowledged_at is not None
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid acknowledgement"
            )
        prior.acknowledged_at = created_at
        return prior
    if action == "retried":
        _validate_legacy_event_keys(
            operation_id=operation_id,
            sequence=sequence,
            payload=payload,
            allowed={"action", "retried_by_operation_id"},
            required={"action", "retried_by_operation_id"},
        )
        successor_id = payload["retried_by_operation_id"]
        if (
            event_status is not prior.status
            or not prior.status.is_terminal
            or not isinstance(successor_id, str)
            or not successor_id
            or prior.retried_by_operation_id is not None
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid retry marker"
            )
        prior.retried_by_operation_id = successor_id
        return prior
    if action is not None:
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an unknown historical action"
        )
    return _replay_legacy_lifecycle_event(
        operation_id=operation_id,
        sequence=sequence,
        prior=prior,
        next_status=event_status,
        created_at=created_at,
        payload=payload,
    )


def _replay_legacy_lifecycle_event(
    *,
    operation_id: str,
    sequence: object,
    prior: _LegacyOperationReplay,
    next_status: OperationStatus,
    created_at: datetime,
    payload: Mapping[str, JsonValue],
) -> _LegacyOperationReplay:
    allowed_transitions = {
        OperationStatus.QUEUED: {
            OperationStatus.RUNNING,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
        OperationStatus.RUNNING: {
            OperationStatus.CANCEL_REQUESTED,
            OperationStatus.SUCCEEDED,
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
        OperationStatus.CANCEL_REQUESTED: {
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
    }
    if next_status not in allowed_transitions.get(prior.status, set()):
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid lifecycle transition"
        )

    allowed_keys: set[str] = set()
    required_keys: set[str] = set()
    if next_status in {
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
    }:
        allowed_keys.add("result_hash")
    if next_status in {OperationStatus.FAILED, OperationStatus.INTERRUPTED}:
        allowed_keys.update({"error_type", "error_message"})
        required_keys.update({"error_type", "error_message"})
    _validate_legacy_event_keys(
        operation_id=operation_id,
        sequence=sequence,
        payload=payload,
        allowed=allowed_keys,
        required=required_keys,
    )

    if next_status is OperationStatus.RUNNING:
        prior.started_at = created_at
    elif next_status is OperationStatus.CANCEL_REQUESTED or (
        next_status is OperationStatus.CANCELLED and prior.status is OperationStatus.QUEUED
    ):
        prior.cancel_requested_at = created_at

    if next_status.is_terminal:
        prior.completed_at = created_at
        prior.error_type = None
        prior.error_message = None
    if next_status in {OperationStatus.FAILED, OperationStatus.INTERRUPTED}:
        error_type = payload["error_type"]
        error_message = payload["error_message"]
        if (
            not isinstance(error_type, str)
            or not error_type
            or not isinstance(error_message, str)
            or not error_message
        ):
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} has an invalid failure payload"
            )
        prior.error_type = error_type
        prior.error_message = error_message
    if "result_hash" in payload:
        if prior.result_hash_bound:
            raise SchemaMigrationError(
                f"operation {operation_id!r} event {sequence} repeats its result binding"
            )
        prior.result_hash = _migration_hash(
            payload["result_hash"],
            operation_id=operation_id,
            label="historical result hash",
            required=False,
        )
        prior.result_hash_bound = True
    prior.status = next_status
    return prior


def _validate_legacy_event_keys(
    *,
    operation_id: str,
    sequence: object,
    payload: Mapping[str, JsonValue],
    allowed: set[str],
    required: set[str] | None = None,
) -> None:
    keys = set(payload)
    if not keys <= allowed or not (required or set()) <= keys:
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid payload shape"
        )


def _legacy_event_datetime(
    value: object,
    *,
    operation_id: str,
    sequence: object,
) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise SchemaMigrationError(
            f"operation {operation_id!r} event {sequence} has an invalid timestamp"
        )
    return value.astimezone(UTC)


def _validate_legacy_operation_replay(
    *,
    operation_id: str,
    row: Mapping[str, object],
    replay: _LegacyOperationReplay,
) -> None:
    try:
        stored_status = OperationStatus(
            _migration_required_string(row, "status", operation_id=operation_id)
        )
    except ValueError as exc:
        raise SchemaMigrationError(
            f"operation {operation_id!r} has an invalid stored lifecycle status"
        ) from exc
    created_at = _projection_migration_datetime(
        row,
        "created_at",
        operation_id=operation_id,
        required=True,
    )
    assert created_at is not None
    stored_lifecycle = (
        stored_status,
        _migration_utc_datetime(created_at, operation_id=operation_id, label="created_at"),
        _migration_optional_utc_datetime(row, "started_at", operation_id=operation_id),
        _migration_optional_utc_datetime(row, "completed_at", operation_id=operation_id),
        _migration_optional_utc_datetime(
            row,
            "cancel_requested_at",
            operation_id=operation_id,
        ),
        _migration_optional_utc_datetime(
            row,
            "acknowledged_at",
            operation_id=operation_id,
        ),
        _migration_optional_string(row, "error_type", operation_id=operation_id),
        _migration_optional_string(row, "error_message", operation_id=operation_id),
        _migration_optional_string(row, "current_stage", operation_id=operation_id),
        _migration_optional_string(
            row,
            "retry_of_operation_id",
            operation_id=operation_id,
        ),
    )
    replayed_lifecycle = (
        replay.status,
        replay.created_at,
        replay.started_at,
        replay.completed_at,
        replay.cancel_requested_at,
        replay.acknowledged_at,
        replay.error_type,
        replay.error_message,
        replay.current_stage,
        replay.retry_of_operation_id,
    )
    if stored_lifecycle != replayed_lifecycle:
        raise SchemaMigrationError(
            f"operation {operation_id!r} lifecycle history disagrees with its stored projection"
        )
    if (
        replay.run_id_bound
        and _migration_optional_string(
            row,
            "run_id",
            operation_id=operation_id,
        )
        != replay.run_id
    ):
        raise SchemaMigrationError(
            f"operation {operation_id!r} run-link history disagrees with its stored projection"
        )
    if (
        replay.result_hash_bound
        and _migration_hash(
            row["result_hash"],
            operation_id=operation_id,
            label="result hash",
            required=False,
        )
        != replay.result_hash
    ):
        raise SchemaMigrationError(
            f"operation {operation_id!r} result history disagrees with its stored projection"
        )


def _migration_optional_utc_datetime(
    row: Mapping[str, object],
    key: str,
    *,
    operation_id: str,
) -> datetime | None:
    value = _projection_migration_datetime(
        row,
        key,
        operation_id=operation_id,
    )
    return (
        _migration_utc_datetime(value, operation_id=operation_id, label=key)
        if value is not None
        else None
    )


def _migration_utc_datetime(
    value: datetime,
    *,
    operation_id: str,
    label: str,
) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise SchemaMigrationError(f"operation {operation_id!r} has an invalid {label}")
    return value.astimezone(UTC)


def _validate_retry_ancestry(
    operation_by_id: Mapping[str, Mapping[str, object]],
) -> None:
    for operation_id in operation_by_id:
        visited = {operation_id}
        current_id = operation_id
        while True:
            parent_id = _migration_optional_string(
                operation_by_id[current_id],
                "retry_of_operation_id",
                operation_id=current_id,
            )
            if parent_id is None:
                break
            if parent_id in visited or parent_id not in operation_by_id:
                raise SchemaMigrationError("operation retry lineage is invalid")
            visited.add(parent_id)
            current_id = parent_id


def _migration_operation_projection_payload(
    row: Mapping[str, object],
    *,
    retried_by_operation_id: str | None,
) -> dict[str, JsonValue]:
    operation_id = _migration_required_string(row, "id", operation_id="unknown")
    try:
        kind = OperationKind(_migration_required_string(row, "kind", operation_id=operation_id))
        status = OperationStatus(
            _migration_required_string(row, "status", operation_id=operation_id)
        )
    except ValueError as exc:
        raise SchemaMigrationError(
            f"operation {operation_id!r} has an invalid projection identity"
        ) from exc
    idempotency_key = _migration_required_string(
        row,
        "idempotency_key",
        operation_id=operation_id,
    )
    request_hash = _migration_hash(
        row["request_hash"],
        operation_id=operation_id,
        label="request hash",
        required=True,
    )
    assert request_hash is not None
    result_hash = _migration_hash(
        row["result_hash"],
        operation_id=operation_id,
        label="result hash",
        required=False,
    )
    request_payload = row["request_payload"]
    result_payload = row["result_payload"]
    if not isinstance(request_payload, dict) or (
        result_payload is not None and not isinstance(result_payload, dict)
    ):
        raise SchemaMigrationError(f"operation {operation_id!r} has a non-object stored payload")
    error_type = _migration_optional_string(
        row,
        "error_type",
        operation_id=operation_id,
    )
    error_message = _migration_optional_string(
        row,
        "error_message",
        operation_id=operation_id,
    )
    quarantined = status is OperationStatus.FAILED and error_type == "OperationIntegrityError"
    if not quarantined:
        typed_request = cast(dict[str, JsonValue], request_payload)
        typed_result = cast(dict[str, JsonValue] | None, result_payload)
        if sha256_json(typed_request) != request_hash:
            raise SchemaMigrationError(
                f"operation {operation_id!r} request payload failed its integrity check"
            )
        if typed_result is None:
            result_matches = result_hash is None
        else:
            result_matches = sha256_json(typed_result) == result_hash
        if not result_matches:
            raise SchemaMigrationError(
                f"operation {operation_id!r} result payload failed its integrity check"
            )

    run_id = _migration_optional_string(row, "run_id", operation_id=operation_id)
    current_stage = _migration_optional_string(
        row,
        "current_stage",
        operation_id=operation_id,
    )
    retry_parent = _migration_optional_string(
        row,
        "retry_of_operation_id",
        operation_id=operation_id,
    )
    created_at = _projection_migration_datetime(
        row,
        "created_at",
        operation_id=operation_id,
        required=True,
    )
    assert created_at is not None
    started_at = _projection_migration_datetime(
        row,
        "started_at",
        operation_id=operation_id,
    )
    completed_at = _projection_migration_datetime(
        row,
        "completed_at",
        operation_id=operation_id,
    )
    cancel_requested_at = _projection_migration_datetime(
        row,
        "cancel_requested_at",
        operation_id=operation_id,
    )
    acknowledged_at = _projection_migration_datetime(
        row,
        "acknowledged_at",
        operation_id=operation_id,
    )
    _validate_migration_projection_lifecycle(
        operation_id=operation_id,
        status=status,
        result_hash=result_hash,
        started_at=started_at,
        completed_at=completed_at,
        cancel_requested_at=cancel_requested_at,
        acknowledged_at=acknowledged_at,
        error_type=error_type,
        error_message=error_message,
    )
    projection: dict[str, JsonValue] = {
        "kind": kind.value,
        "idempotency_key": idempotency_key,
        "request_hash": request_hash,
        "result_hash": result_hash,
        "status": status.value,
        "run_id": run_id,
        "current_stage": current_stage,
        "created_at": utc_iso_or_none(created_at),
        "started_at": utc_iso_or_none(started_at),
        "completed_at": utc_iso_or_none(completed_at),
        "cancel_requested_at": utc_iso_or_none(cancel_requested_at),
        "error_type": error_type,
        "error_message": error_message,
        "acknowledged_at": utc_iso_or_none(acknowledged_at),
        "retry_of_operation_id": retry_parent,
        "retried_by_operation_id": retried_by_operation_id,
    }
    return {"action": "projection_snapshot", "projection": projection}


def _validate_migration_projection_lifecycle(
    *,
    operation_id: str,
    status: OperationStatus,
    result_hash: str | None,
    started_at: datetime | None,
    completed_at: datetime | None,
    cancel_requested_at: datetime | None,
    acknowledged_at: datetime | None,
    error_type: str | None,
    error_message: str | None,
) -> None:
    if status is OperationStatus.QUEUED:
        valid = (
            result_hash is None
            and started_at is None
            and completed_at is None
            and cancel_requested_at is None
            and acknowledged_at is None
            and error_type is None
            and error_message is None
        )
    elif status is OperationStatus.RUNNING:
        valid = (
            result_hash is None
            and started_at is not None
            and completed_at is None
            and cancel_requested_at is None
            and acknowledged_at is None
            and error_type is None
            and error_message is None
        )
    elif status is OperationStatus.CANCEL_REQUESTED:
        valid = (
            result_hash is None
            and started_at is not None
            and completed_at is None
            and cancel_requested_at is not None
            and acknowledged_at is None
            and error_type is None
            and error_message is None
        )
    else:
        has_failure = status in {
            OperationStatus.FAILED,
            OperationStatus.INTERRUPTED,
        }
        valid = (
            completed_at is not None
            and (
                status
                in {
                    OperationStatus.SUCCEEDED,
                    OperationStatus.FAILED,
                    OperationStatus.CANCELLED,
                }
                or result_hash is None
            )
            and ((error_type is not None) == has_failure)
            and ((error_message is not None) == has_failure)
        )
    if not valid:
        raise SchemaMigrationError(
            f"operation {operation_id!r} has an invalid lifecycle projection"
        )


def _migration_required_string(
    row: Mapping[str, object],
    key: str,
    *,
    operation_id: str,
) -> str:
    value = row[key]
    if not isinstance(value, str) or not value:
        raise SchemaMigrationError(f"operation {operation_id!r} has an invalid {key}")
    return value


def _migration_optional_string(
    row: Mapping[str, object],
    key: str,
    *,
    operation_id: str,
) -> str | None:
    value = row[key]
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise SchemaMigrationError(f"operation {operation_id!r} has an invalid {key}")
    return value


def _migration_hash(
    value: object,
    *,
    operation_id: str,
    label: str,
    required: bool,
) -> str | None:
    if value is None and not required:
        return None
    if (
        not isinstance(value, str)
        or len(value) != 64
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise SchemaMigrationError(f"operation {operation_id!r} has an invalid {label}")
    return value


def _projection_migration_datetime(
    row: Mapping[str, object],
    key: str,
    *,
    operation_id: str,
    required: bool = False,
) -> datetime | None:
    value = row[key]
    if value is None and not required:
        return None
    if not isinstance(value, datetime):
        raise SchemaMigrationError(f"operation {operation_id!r} has an invalid {key}")
    return value


def _add_append_only_provider_attempt_journal(connection: Connection) -> None:
    attempt_table = Base.metadata.tables["provider_attempts"]
    receipt_table = Base.metadata.tables["provider_attempt_receipts"]
    attempt_table.create(connection, checkfirst=True)
    receipt_table.create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        _require_exact_sqlite_table(connection, attempt_table)
        _require_exact_sqlite_table(connection, receipt_table)
    _require_migration_columns(
        connection,
        table_name=attempt_table.name,
        required_columns={
            "attempt_id",
            "idempotency_key_hash",
            "start_hash",
            "schema_version",
            "owner_operation_id",
            "run_id",
            "provider",
            "model",
            "provider_operation",
            "authorization_scope_hash",
            "authorized_request_limit",
            "authorized_firecrawl_credit_estimate",
            "authorized_firecrawl_credit_limit",
            "authorized_at",
            "started_at",
            "recorded_at",
            "metadata_json",
        },
    )
    _require_migration_columns(
        connection,
        table_name=receipt_table.name,
        required_columns={
            "attempt_id",
            "receipt_hash",
            "schema_version",
            "start_hash",
            "authorization_scope_hash",
            "terminal_status",
            "usage_status",
            "observed_request_count_min",
            "observed_request_count_max",
            "gemini_prompt_tokens",
            "gemini_thought_tokens",
            "gemini_output_tokens",
            "gemini_total_tokens",
            "gemini_cache_tokens",
            "gemini_tool_tokens",
            "firecrawl_reported_credits",
            "firecrawl_estimated_credits",
            "firecrawl_unresolved_credits_min",
            "firecrawl_unresolved_credits_max",
            "finished_at",
            "recorded_at",
            "terminal_error_code",
            "metadata_json",
        },
    )
    if connection.dialect.name != "sqlite":
        return

    for definition in provider_journal_sqlite_trigger_definitions():
        _install_validated_sqlite_trigger(connection, definition)


def _require_exact_sqlite_table(connection: Connection, table: Table) -> None:
    issue = _sqlite_table_shape_issue(connection, table)
    if issue is not None:
        raise SchemaMigrationError(issue)


def _sqlite_table_shape_issue(connection: Connection, table: Table) -> str | None:
    existing_table_sql = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table.name,),
    ).scalar_one_or_none()
    expected_table_sql = str(CreateTable(table).compile(dialect=connection.dialect))
    if not isinstance(existing_table_sql, str) or normalize_sqlite_ddl(
        existing_table_sql
    ) != normalize_sqlite_ddl(expected_table_sql):
        return f"SQLite table {table.name!r} has an unexpected definition"

    existing_indexes = _named_sqlite_indexes(connection, table.name)
    expected_indexes = {
        str(index.name): str(CreateIndex(index).compile(dialect=connection.dialect))
        for index in table.indexes
    }
    if set(existing_indexes) != set(expected_indexes):
        return f"SQLite table {table.name!r} has an unexpected index set"
    for name, expected_sql in expected_indexes.items():
        if normalize_sqlite_ddl(existing_indexes[name]) != normalize_sqlite_ddl(expected_sql):
            return f"SQLite index {name!r} has an unexpected definition"
    return None


def _named_sqlite_indexes(connection: Connection, table_name: str) -> dict[str, str]:
    return {
        str(name): str(sql)
        for name, sql in connection.exec_driver_sql(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'index' AND tbl_name = ? AND sql IS NOT NULL",
            (table_name,),
        )
    }


def _require_migration_columns(
    connection: Connection,
    *,
    table_name: str,
    required_columns: set[str],
) -> None:
    columns = {str(column["name"]) for column in inspect(connection).get_columns(table_name)}
    missing_columns = required_columns - columns
    if missing_columns:
        missing = ", ".join(sorted(missing_columns))
        raise SchemaMigrationError(f"{table_name} is missing required columns: {missing}")


def _immutable_trigger_sql(table_name: str, operation: str) -> str:
    suffix = operation.casefold()
    return (
        f"CREATE TRIGGER trg_{table_name}_no_{suffix} "
        f"BEFORE {operation} ON {table_name} BEGIN "
        f"SELECT RAISE(ABORT, '{table_name} is append-only'); END"
    )


def _duplicate_guard_trigger_sql(
    *,
    table_name: str,
    unique_columns: tuple[str, ...],
    all_columns: tuple[str, ...],
) -> tuple[str, str]:
    collision = " OR ".join(f"stored.{column} IS NEW.{column}" for column in unique_columns)
    identical = " AND ".join(f"stored.{column} IS NEW.{column}" for column in all_columns)
    conflict_name = f"trg_{table_name}_duplicate_conflict"
    identical_name = f"trg_{table_name}_duplicate_identical"
    conflict = (
        f"CREATE TRIGGER {conflict_name} BEFORE INSERT ON {table_name} WHEN "
        f"EXISTS (SELECT 1 FROM {table_name} AS stored WHERE {collision}) "
        f"AND NOT EXISTS (SELECT 1 FROM {table_name} AS stored WHERE {identical}) "
        f"BEGIN SELECT RAISE(ABORT, '{table_name} duplicate differs'); END"
    )
    ignore = (
        f"CREATE TRIGGER {identical_name} BEFORE INSERT ON {table_name} WHEN "
        f"EXISTS (SELECT 1 FROM {table_name} AS stored WHERE {identical}) "
        "BEGIN SELECT RAISE(IGNORE); END"
    )
    return conflict, ignore


def provider_journal_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    attempt_table = Base.metadata.tables["provider_attempts"]
    receipt_table = Base.metadata.tables["provider_attempt_receipts"]
    sql = (
        _immutable_trigger_sql("provider_attempts", "UPDATE"),
        _immutable_trigger_sql("provider_attempts", "DELETE"),
        *_duplicate_guard_trigger_sql(
            table_name="provider_attempts",
            unique_columns=("attempt_id", "idempotency_key_hash", "start_hash"),
            all_columns=tuple(column.name for column in attempt_table.columns),
        ),
        _immutable_trigger_sql("provider_attempt_receipts", "UPDATE"),
        _immutable_trigger_sql("provider_attempt_receipts", "DELETE"),
        *_duplicate_guard_trigger_sql(
            table_name="provider_attempt_receipts",
            unique_columns=("attempt_id", "receipt_hash"),
            all_columns=tuple(column.name for column in receipt_table.columns),
        ),
    )
    return tuple(_sqlite_trigger_definition(statement) for statement in sql)


_PROVIDER_ATTEMPT_TRACE_TABLES = ("llm_calls", "tool_calls")


def _add_provider_attempt_trace_correlation(connection: Connection) -> None:
    table_names = set(inspect(connection).get_table_names())
    required_tables = {"provider_attempts", *_PROVIDER_ATTEMPT_TRACE_TABLES}
    missing_tables = required_tables - table_names
    if missing_tables:
        missing = ", ".join(sorted(missing_tables))
        raise SchemaMigrationError(
            f"version 15 database is missing provider trace tables: {missing}"
        )

    for table_name in _PROVIDER_ATTEMPT_TRACE_TABLES:
        columns = {str(column["name"]) for column in inspect(connection).get_columns(table_name)}
        if "provider_attempt_id" not in columns:
            connection.exec_driver_sql(
                f"ALTER TABLE {table_name} ADD COLUMN provider_attempt_id "
                "VARCHAR(44) REFERENCES provider_attempts (attempt_id)"
            )
        _require_exact_provider_attempt_trace_column(connection, table_name)
        _create_provider_attempt_trace_index_if_missing(connection, table_name)
        _require_exact_provider_attempt_trace_index(connection, table_name)


def _require_exact_provider_attempt_trace_column(
    connection: Connection,
    table_name: str,
) -> None:
    columns = {
        str(column["name"]): column for column in inspect(connection).get_columns(table_name)
    }
    column = columns.get("provider_attempt_id")
    if column is None:
        raise SchemaMigrationError(f"{table_name} is missing required column: provider_attempt_id")
    column_type = column["type"]
    if (
        not bool(column.get("nullable"))
        or column.get("default") is not None
        or not isinstance(column_type, String)
        or column_type.length != 44
    ):
        raise SchemaMigrationError(f"{table_name}.provider_attempt_id has an unexpected definition")

    foreign_keys = [
        foreign_key
        for foreign_key in inspect(connection).get_foreign_keys(table_name)
        if "provider_attempt_id" in foreign_key.get("constrained_columns", ())
    ]
    if len(foreign_keys) != 1:
        raise SchemaMigrationError(
            f"{table_name}.provider_attempt_id has an unexpected foreign key"
        )
    foreign_key = foreign_keys[0]
    if (
        foreign_key.get("constrained_columns") != ["provider_attempt_id"]
        or foreign_key.get("referred_table") != "provider_attempts"
        or foreign_key.get("referred_columns") != ["attempt_id"]
    ):
        raise SchemaMigrationError(
            f"{table_name}.provider_attempt_id has an unexpected foreign key"
        )


def _create_provider_attempt_trace_index_if_missing(
    connection: Connection,
    table_name: str,
) -> None:
    expected_name = f"ix_{table_name}_provider_attempt_id"
    indexes = {str(index["name"]): index for index in inspect(connection).get_indexes(table_name)}
    if expected_name in indexes:
        return
    table = Base.metadata.tables[table_name]
    expected_index = next(
        (index for index in table.indexes if index.name == expected_name),
        None,
    )
    if expected_index is None:
        raise SchemaMigrationError(
            f"model metadata is missing provider trace index {expected_name!r}"
        )
    connection.execute(CreateIndex(expected_index))


def _require_exact_provider_attempt_trace_index(
    connection: Connection,
    table_name: str,
) -> None:
    expected_name = f"ix_{table_name}_provider_attempt_id"
    correlation_indexes = [
        index
        for index in inspect(connection).get_indexes(table_name)
        if "provider_attempt_id" in index.get("column_names", ())
    ]
    if (
        len(correlation_indexes) != 1
        or correlation_indexes[0].get("name") != expected_name
        or correlation_indexes[0].get("column_names") != ["provider_attempt_id"]
        or bool(correlation_indexes[0].get("unique"))
    ):
        raise SchemaMigrationError(f"{table_name}.provider_attempt_id has an unexpected index")
    if connection.dialect.name != "sqlite":
        return
    table = Base.metadata.tables[table_name]
    expected_index = next(index for index in table.indexes if index.name == expected_name)
    existing_sql = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
        (expected_name,),
    ).scalar_one_or_none()
    expected_sql = str(CreateIndex(expected_index).compile(dialect=connection.dialect))
    if not isinstance(existing_sql, str) or normalize_sqlite_ddl(
        existing_sql
    ) != normalize_sqlite_ddl(expected_sql):
        raise SchemaMigrationError(f"SQLite index {expected_name!r} has an unexpected definition")


def core_integrity_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    statements = (
        _immutable_trigger_sql("outcome_observations", "UPDATE"),
        _immutable_trigger_sql("outcome_observations", "DELETE"),
        _immutable_trigger_sql("outcomes", "UPDATE"),
        _immutable_trigger_sql("outcomes", "DELETE"),
        "CREATE TRIGGER trg_evaluations_no_insert BEFORE INSERT ON evaluations "
        "BEGIN SELECT RAISE(ABORT, 'legacy evaluations are read-only'); END",
        "CREATE TRIGGER trg_evaluations_no_update BEFORE UPDATE ON evaluations "
        "BEGIN SELECT RAISE(ABORT, 'legacy evaluations are read-only'); END",
        "CREATE TRIGGER trg_evaluations_no_delete BEFORE DELETE ON evaluations "
        "BEGIN SELECT RAISE(ABORT, 'legacy evaluations are read-only'); END",
        _immutable_trigger_sql("evaluation_records", "UPDATE"),
        _immutable_trigger_sql("evaluation_records", "DELETE"),
        _immutable_trigger_sql("policy_evaluations", "UPDATE"),
        _immutable_trigger_sql("policy_evaluations", "DELETE"),
        _immutable_trigger_sql("operation_events", "UPDATE"),
        _immutable_trigger_sql("operation_events", "DELETE"),
        "CREATE TRIGGER trg_operation_events_linear_insert "
        "BEFORE INSERT ON operation_events WHEN "
        "NEW.sequence != COALESCE((SELECT MAX(sequence) + 1 FROM operation_events "
        "WHERE operation_id = NEW.operation_id), 1) OR "
        "NEW.previous_hash IS NOT (SELECT event_hash FROM operation_events "
        "WHERE operation_id = NEW.operation_id AND sequence = NEW.sequence - 1) OR "
        "NEW.event_hash IS NULL OR length(NEW.event_hash) != 64 "
        "BEGIN SELECT RAISE(ABORT, 'operation event chain is invalid'); END",
    )
    return (
        *(tuple(_sqlite_trigger_definition(statement) for statement in statements)),
        *trading_integrity_sqlite_trigger_definitions(),
        *campaign_integrity_sqlite_trigger_definitions(),
        *campaign_lifecycle_sqlite_trigger_definitions(),
        *portfolio_equity_mark_sqlite_trigger_definitions(),
        *portfolio_risk_halt_sqlite_trigger_definitions(),
        *forecast_validation_sqlite_trigger_definitions(),
        *maker_sqlite_trigger_definitions(),
        *favorite_scan_sqlite_trigger_definitions(),
        *markout_attempt_sqlite_trigger_definitions(),
    )


def markout_attempt_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("forecast_markout_attempts", operation))
        for operation in ("UPDATE", "DELETE")
    )


def _add_markout_attempts(connection: Connection) -> None:
    Base.metadata.tables["forecast_markout_attempts"].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in markout_attempt_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def favorite_scan_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("favorite_scan_signals", operation))
        for operation in ("UPDATE", "DELETE")
    )


def _add_favorite_scan_signals(connection: Connection) -> None:
    Base.metadata.tables["favorite_scan_signals"].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in favorite_scan_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


_MAKER_TABLES = ("market_trade_prints", "maker_quotes", "maker_fill_sources")


def maker_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql(table_name, operation))
        for table_name in _MAKER_TABLES
        for operation in ("UPDATE", "DELETE")
    )


def _add_paper_maker_tables(connection: Connection) -> None:
    for table_name in _MAKER_TABLES:
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in maker_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


_FORECAST_VALIDATION_TABLES = (
    "forecast_triage_results",
    "forecast_job_selections",
    "forecast_job_rule_risks",
    "position_rule_risks",
    "forecast_markouts",
    "decision_recent_moves",
)


def forecast_validation_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql(table_name, operation))
        for table_name in _FORECAST_VALIDATION_TABLES
        for operation in ("UPDATE", "DELETE")
    )


def _add_forecast_validation_records(connection: Connection) -> None:
    for table_name in _FORECAST_VALIDATION_TABLES:
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in forecast_validation_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def portfolio_equity_mark_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("portfolio_equity_marks", operation))
        for operation in ("UPDATE", "DELETE")
    )


def portfolio_risk_halt_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("portfolio_risk_halts", operation))
        for operation in ("UPDATE", "DELETE")
    )


_DISPATCH_GENERATION_COLUMNS = (
    ("forecast_jobs", "dispatch_generation", "INTEGER NOT NULL DEFAULT '0'"),
    ("forecast_jobs", "dispatched_at", "DATETIME"),
    ("forecast_jobs", "retry_after", "DATETIME"),
)


def _add_portfolio_halts(connection: Connection) -> None:
    for table_name, column, ddl in _DISPATCH_GENERATION_COLUMNS:
        columns = {item["name"] for item in inspect(connection).get_columns(table_name)}
        if column not in columns:
            connection.exec_driver_sql(f"ALTER TABLE {table_name} ADD COLUMN {column} {ddl}")
    Base.metadata.tables["portfolio_risk_halts"].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in portfolio_risk_halt_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)
    _localize_legacy_drawdown_halts(connection)


def _localize_legacy_drawdown_halts(connection: Connection) -> None:
    """Move the old global drawdown latch onto the portfolio that tripped it.

    Before this migration a drawdown halt set the runtime-wide flag, which stopped
    sibling strategies and every later mandate. Each latch wrote a drawdown_halt
    alert naming its risk decision, which identifies the portfolio.
    """
    connection.exec_driver_sql(
        "INSERT INTO portfolio_risk_halts "
        "(portfolio_id, mandate_id, strategy, halted_at, risk_decision_id, detail) "
        "SELECT 'portfolio_' || plans.mandate_id || '_' || plans.strategy, plans.mandate_id, "
        "plans.strategy, MIN(alerts.created_at), MIN(decisions.id), "
        "'drawdown halt carried over from the global runtime latch' "
        "FROM trading_alerts AS alerts "
        "JOIN risk_decisions AS decisions ON decisions.id = alerts.related_id "
        "JOIN allocation_plans AS plans ON plans.id = decisions.allocation_plan_id "
        "WHERE alerts.code = 'drawdown_halt' AND alerts.related_type = 'risk_decision' "
        "AND 'portfolio_' || plans.mandate_id || '_' || plans.strategy NOT IN "
        "(SELECT portfolio_id FROM portfolio_risk_halts) "
        "GROUP BY plans.mandate_id, plans.strategy"
    )
    # An emergency stop sets both flags and stays global; only a bare latch is cleared.
    connection.exec_driver_sql(
        "UPDATE trading_runtime_state SET risk_halted = FALSE "
        "WHERE risk_halted = TRUE AND emergency_stopped = FALSE"
    )


def _add_portfolio_equity_marks(connection: Connection) -> None:
    Base.metadata.tables["portfolio_equity_marks"].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in portfolio_equity_mark_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


_IMMUTABLE_TRADING_TABLES = (
    "campaign_mandates",
    "contract_versions",
    "universe_decisions",
    "alpha_signals",
    "allocation_plans",
    "risk_decisions",
    "order_intents",
    "order_events",
    "fills",
    "ledger_postings",
    "ledger_transactions",
    "valuations",
    "settlement_versions",
    "reconciliation_runs",
    "trading_alerts",
)

_IMMUTABLE_CAMPAIGN_TABLES = (
    "universe_observations",
    "provider_budget_reservations",
    "provider_budget_finalizations",
)


def trading_integrity_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    statements = [
        *(
            _immutable_trigger_sql(table_name, operation)
            for table_name in _IMMUTABLE_TRADING_TABLES
            for operation in ("UPDATE", "DELETE")
        ),
        "CREATE TRIGGER trg_order_events_linear_insert BEFORE INSERT ON order_events "
        "WHEN NEW.sequence != COALESCE((SELECT MAX(sequence) + 1 FROM order_events "
        "WHERE order_intent_id = NEW.order_intent_id), 1) OR "
        "NEW.previous_hash IS NOT (SELECT event_hash FROM order_events "
        "WHERE order_intent_id = NEW.order_intent_id AND sequence = NEW.sequence - 1) OR "
        "NEW.event_hash IS NULL OR length(NEW.event_hash) != 64 "
        "BEGIN SELECT RAISE(ABORT, 'order event chain is invalid'); END",
        "CREATE TRIGGER trg_ledger_postings_header_absent BEFORE INSERT ON ledger_postings "
        "WHEN EXISTS (SELECT 1 FROM ledger_transactions WHERE id = NEW.transaction_id) "
        "BEGIN SELECT RAISE(ABORT, 'ledger transaction is already sealed'); END",
        "CREATE TRIGGER trg_ledger_transactions_balanced_insert BEFORE INSERT ON "
        "ledger_transactions WHEN "
        "(SELECT COUNT(*) FROM ledger_postings WHERE transaction_id = NEW.id) < 2 OR "
        "COALESCE((SELECT SUM(amount_microdollars) FROM ledger_postings "
        "WHERE transaction_id = NEW.id), 1) != 0 OR "
        "NEW.sequence != COALESCE((SELECT MAX(sequence) + 1 FROM ledger_transactions "
        "WHERE portfolio_id = NEW.portfolio_id), 1) OR "
        "NEW.previous_hash IS NOT (SELECT transaction_hash FROM ledger_transactions "
        "WHERE portfolio_id = NEW.portfolio_id AND sequence = NEW.sequence - 1) OR "
        "NEW.transaction_hash IS NULL OR length(NEW.transaction_hash) != 64 "
        "BEGIN SELECT RAISE(ABORT, 'ledger transaction is unbalanced or out of sequence'); END",
    ]
    return tuple(_sqlite_trigger_definition(statement) for statement in statements)


def campaign_integrity_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql(table_name, operation))
        for table_name in _IMMUTABLE_CAMPAIGN_TABLES
        for operation in ("UPDATE", "DELETE")
    )


def campaign_lifecycle_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("campaign_mandate_endings", operation))
        for operation in ("UPDATE", "DELETE")
    )


def _add_trading_foundations(connection: Connection) -> None:
    table_names = (
        "campaign_mandates",
        "trading_runtime_state",
        "contract_versions",
        "universe_decisions",
        "alpha_signals",
        "allocation_plans",
        "risk_decisions",
        "order_intents",
        "order_events",
        "fills",
        "ledger_transactions",
        "ledger_postings",
        "positions",
        "valuations",
        "settlement_versions",
        "reconciliation_runs",
        "trading_alerts",
    )
    for table_name in table_names:
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in trading_integrity_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def _add_campaign_universe_engine(connection: Connection) -> None:
    for table_name in (
        "universe_scans",
        "universe_observations",
        "provider_budget_reservations",
        "provider_budget_finalizations",
        "forecast_jobs",
    ):
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in campaign_integrity_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def _add_durable_trading_browser_events(connection: Connection) -> None:
    for table_name in ("browser_action_receipts", "trading_events"):
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name != "sqlite":
        return
    for definition in trading_browser_event_sqlite_trigger_definitions():
        _install_validated_sqlite_trigger(connection, definition)


def _add_trading_promotion_evidence(connection: Connection) -> None:
    table_names = (
        "trading_cohorts",
        "campaign_evaluation_snapshots",
        "promotion_reports",
        "promotion_certificates",
    )
    for table_name in table_names:
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name != "sqlite":
        return
    for definition in trading_promotion_sqlite_trigger_definitions():
        _install_validated_sqlite_trigger(connection, definition)


def _add_immutable_provider_rate_cards(connection: Connection) -> None:
    Base.metadata.tables["provider_rate_cards"].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in provider_rate_card_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def _add_live_kalshi_contract_layer(connection: Connection) -> None:
    columns = {column["name"] for column in inspect(connection).get_columns("universe_scans")}
    if "funnel" not in columns:
        connection.exec_driver_sql("ALTER TABLE universe_scans ADD COLUMN funnel JSON")
    _admit_scalar_settlements(connection)


_CAMPAIGN_LIFECYCLE_COLUMNS = (
    ("forecast_jobs", "attempts", "INTEGER NOT NULL DEFAULT '0'"),
    ("forecast_jobs", "last_error", "TEXT"),
    ("forecast_jobs", "research_quality", "VARCHAR(16)"),
    ("positions", "research_quality", "VARCHAR(16)"),
    ("provider_budget_finalizations", "credit_microdollars", "BIGINT"),
)


def _add_campaign_lifecycle(connection: Connection) -> None:
    for table_name, column, ddl in _CAMPAIGN_LIFECYCLE_COLUMNS:
        columns = {item["name"] for item in inspect(connection).get_columns(table_name)}
        if column not in columns:
            connection.exec_driver_sql(f"ALTER TABLE {table_name} ADD COLUMN {column} {ddl}")
    for table_name in ("campaign_mandate_endings", "campaign_supervisor_state"):
        Base.metadata.tables[table_name].create(connection, checkfirst=True)
    if connection.dialect.name == "sqlite":
        for definition in campaign_lifecycle_sqlite_trigger_definitions():
            _install_validated_sqlite_trigger(connection, definition)


def _add_forecast_job_trade_cutoff(connection: Connection) -> None:
    columns = {item["name"] for item in inspect(connection).get_columns("forecast_jobs")}
    if "trade_cutoff_at" not in columns:
        connection.exec_driver_sql("ALTER TABLE forecast_jobs ADD COLUMN trade_cutoff_at DATETIME")


def _admit_scalar_settlements(connection: Connection) -> None:
    table = "settlement_versions"
    if connection.dialect.name != "sqlite":
        connection.exec_driver_sql(f"ALTER TABLE {table} DROP CONSTRAINT ck_settlement_result")
        connection.exec_driver_sql(
            f"ALTER TABLE {table} ADD CONSTRAINT ck_settlement_result "
            "CHECK (result IN ('yes', 'no', 'void', 'scalar'))"
        )
        return
    current = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).scalar_one()
    if "'scalar'" in str(current):
        return
    legacy = f"{table}_v21"
    for operation in ("update", "delete"):
        connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS trg_{table}_no_{operation}")
    connection.exec_driver_sql(f"ALTER TABLE {table} RENAME TO {legacy}")
    index_names = (
        connection.exec_driver_sql(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ? "
            "AND sql IS NOT NULL",
            (legacy,),
        )
        .scalars()
        .all()
    )
    for index_name in index_names:
        connection.exec_driver_sql(f'DROP INDEX "{index_name}"')
    Base.metadata.tables[table].create(connection)
    column_list = (
        "id, contract_version_id, version, result, payout_price_units, "
        "settled_at, observed_at, supersedes_id, source_hash"
    )
    connection.exec_driver_sql(
        f"INSERT INTO {table} ({column_list}) "
        f"SELECT {column_list} FROM {legacy} ORDER BY contract_version_id, version"
    )
    connection.exec_driver_sql(f"DROP TABLE {legacy}")
    for operation in ("UPDATE", "DELETE"):
        _install_validated_sqlite_trigger(
            connection,
            _sqlite_trigger_definition(_immutable_trigger_sql(table, operation)),
        )


def provider_rate_card_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql("provider_rate_cards", operation))
        for operation in ("UPDATE", "DELETE")
    )


def trading_promotion_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql(table_name, operation))
        for table_name in (
            "trading_cohorts",
            "campaign_evaluation_snapshots",
            "promotion_reports",
            "promotion_certificates",
        )
        for operation in ("UPDATE", "DELETE")
    )


def trading_browser_event_sqlite_trigger_definitions() -> tuple[SQLiteTriggerDefinition, ...]:
    return tuple(
        _sqlite_trigger_definition(_immutable_trigger_sql(table_name, operation))
        for table_name in ("browser_action_receipts", "trading_events")
        for operation in ("UPDATE", "DELETE")
    )


_TERMINAL_RUN_GRAPH_TABLES = (
    "run_stages",
    "source_fetches",
    "research_tasks",
    "evidence_claims",
    "research_quality_reports",
    "evidence_edges",
    "agent_runs",
    "forecasts",
    "critiques",
    "llm_calls",
    "provider_attempts",
    "aggregations",
    "market_reveals",
    "recommendations",
    "policy_decisions",
    "tool_calls",
)


def _add_immutable_terminal_forecast_run_graphs(connection: Connection) -> None:
    _require_migration_columns(
        connection,
        table_name="forecast_runs",
        required_columns={
            "id",
            "requested_market",
            "market_ticker",
            "status",
            "execution_mode",
            "config_hash",
            "created_at",
            "completed_at",
            "error_type",
            "error_message",
        },
    )
    if connection.dialect.name != "sqlite":
        return
    for definition in terminal_forecast_run_graph_sqlite_trigger_definitions(connection):
        _install_validated_sqlite_trigger(connection, definition)


def terminal_forecast_run_graph_sqlite_trigger_definitions(
    connection: Connection | None = None,
) -> tuple[SQLiteTriggerDefinition, ...]:
    table = Base.metadata.tables["forecast_runs"]
    terminal_statuses = "'completed', 'failed', 'invalidated'"
    terminal_row = f"stored.status IN ({terminal_statuses})"
    identical = " AND ".join(
        f"stored.{column.name} IS NEW.{column.name}" for column in table.columns
    )
    message = "terminal forecast runs are immutable"
    statements: list[str] = [
        "CREATE TRIGGER trg_forecast_runs_terminal_no_update "
        "BEFORE UPDATE ON forecast_runs "
        f"WHEN OLD.status IN ({terminal_statuses}) "
        f"BEGIN SELECT RAISE(ABORT, '{message}'); END",
        "CREATE TRIGGER trg_forecast_runs_terminal_no_delete "
        "BEFORE DELETE ON forecast_runs "
        f"WHEN OLD.status IN ({terminal_statuses}) "
        f"BEGIN SELECT RAISE(ABORT, '{message}'); END",
        "CREATE TRIGGER trg_forecast_runs_terminal_duplicate_conflict "
        "BEFORE INSERT ON forecast_runs WHEN "
        "EXISTS (SELECT 1 FROM forecast_runs AS stored "
        f"WHERE stored.id IS NEW.id AND {terminal_row}) "
        "AND NOT EXISTS (SELECT 1 FROM forecast_runs AS stored "
        f"WHERE {identical}) "
        f"BEGIN SELECT RAISE(ABORT, '{message}'); END",
        "CREATE TRIGGER trg_forecast_runs_terminal_duplicate_identical "
        "BEFORE INSERT ON forecast_runs WHEN "
        "EXISTS (SELECT 1 FROM forecast_runs AS stored "
        f"WHERE stored.id IS NEW.id AND {terminal_row} AND {identical}) "
        "BEGIN SELECT RAISE(IGNORE); END",
    ]
    child_tables = _terminal_run_graph_tables_for_connection(connection)
    for table_name in child_tables:
        statements.extend(
            _terminal_run_graph_child_trigger_sql(
                table_name,
                terminal_statuses=terminal_statuses,
                message=message,
            )
        )
    return tuple(_sqlite_trigger_definition(statement) for statement in statements)


def _terminal_run_graph_tables_for_connection(
    connection: Connection | None,
) -> tuple[str, ...]:
    if connection is None:
        return _TERMINAL_RUN_GRAPH_TABLES
    inspector = inspect(connection)
    existing_tables = set(inspector.get_table_names())
    guarded: list[str] = []
    for table_name in _TERMINAL_RUN_GRAPH_TABLES:
        if table_name not in existing_tables:
            continue
        columns = {str(column["name"]) for column in inspector.get_columns(table_name)}
        if "run_id" in columns:
            guarded.append(table_name)
    return tuple(guarded)


def _terminal_run_graph_child_trigger_sql(
    table_name: str,
    *,
    terminal_statuses: str,
    message: str,
) -> tuple[str, str, str]:
    prefix = f"trg_{table_name}_terminal_parent_no"
    terminal_new = (
        "EXISTS (SELECT 1 FROM forecast_runs AS parent "
        f"WHERE parent.id IS NEW.run_id AND parent.status IN ({terminal_statuses}))"
    )
    terminal_old = (
        "EXISTS (SELECT 1 FROM forecast_runs AS parent "
        f"WHERE parent.id IS OLD.run_id AND parent.status IN ({terminal_statuses}))"
    )
    return (
        f"CREATE TRIGGER {prefix}_insert BEFORE INSERT ON {table_name} "
        f"WHEN {terminal_new} BEGIN SELECT RAISE(ABORT, '{message}'); END",
        f"CREATE TRIGGER {prefix}_update BEFORE UPDATE ON {table_name} "
        f"WHEN {terminal_old} OR {terminal_new} "
        f"BEGIN SELECT RAISE(ABORT, '{message}'); END",
        f"CREATE TRIGGER {prefix}_delete BEFORE DELETE ON {table_name} "
        f"WHEN {terminal_old} BEGIN SELECT RAISE(ABORT, '{message}'); END",
    )


def _sqlite_trigger_definition(sql: str) -> SQLiteTriggerDefinition:
    words = sql.split()
    if len(words) < 3 or words[0:2] != ["CREATE", "TRIGGER"]:
        raise SchemaMigrationError("SQLite trigger definition is invalid")
    return SQLiteTriggerDefinition(name=words[2], sql=sql)


def _install_validated_sqlite_trigger(
    connection: Connection,
    definition: SQLiteTriggerDefinition,
) -> None:
    existing = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?",
        (definition.name,),
    ).scalar_one_or_none()
    if existing is None:
        connection.exec_driver_sql(definition.sql)
        return
    if not isinstance(existing, str) or normalize_sqlite_ddl(existing) != (
        normalize_sqlite_ddl(definition.sql)
    ):
        raise SchemaMigrationError(
            f"SQLite trigger {definition.name!r} has an unexpected definition"
        )


def normalize_sqlite_ddl(sql: str) -> str:
    source = sql.rstrip()
    if source.endswith(";"):
        source = source[:-1].rstrip()
    normalized: list[str] = []
    pending_space = False
    index = 0
    while index < len(source):
        character = source[index]
        if character.isspace():
            pending_space = bool(normalized)
            index += 1
            continue
        if pending_space:
            normalized.append(" ")
            pending_space = False
        if character not in {"'", '"', "`", "["}:
            normalized.append(character.casefold())
            index += 1
            continue

        closing = "]" if character == "[" else character
        normalized.append(character)
        index += 1
        while index < len(source):
            quoted = source[index]
            normalized.append(quoted)
            index += 1
            if quoted != closing:
                continue
            if index < len(source) and source[index] == closing:
                normalized.append(source[index])
                index += 1
                continue
            break
    return "".join(normalized)


_PROVIDER_ATTEMPT_CHILD_TABLES = ("provider_attempt_receipts", *_PROVIDER_ATTEMPT_TRACE_TABLES)


def _relax_provider_attempt_constants(connection: Connection) -> None:
    """Rebuild provider_attempts so its CHECK admits every authorized Gemini model."""

    if connection.dialect.name != "sqlite":
        return
    table = Base.metadata.tables["provider_attempts"]
    if _sqlite_table_shape_issue(connection, table) is None:
        return
    if connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one() != 0:
        raise SchemaMigrationError(
            "provider_attempts rebuild must run through create_schema with foreign keys off"
        )
    _require_migration_columns(
        connection,
        table_name=table.name,
        required_columns={column.name for column in table.columns},
    )
    triggers = tuple(
        (str(name), str(sql))
        for name, sql in connection.exec_driver_sql(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'trigger' AND tbl_name = 'provider_attempts' ORDER BY name"
        )
    )
    for name, _ in triggers:
        connection.exec_driver_sql(f'DROP TRIGGER "{name}"')
    for name in _named_sqlite_indexes(connection, table.name):
        connection.exec_driver_sql(f'DROP INDEX "{name}"')
    legacy_name = "_provider_attempts_before_v22"
    # Legacy rename keeps child foreign keys pointing at "provider_attempts", and
    # creating the replacement from metadata keeps its DDL identical to a fresh build.
    connection.exec_driver_sql("PRAGMA legacy_alter_table=ON")
    try:
        connection.exec_driver_sql(f"ALTER TABLE provider_attempts RENAME TO {legacy_name}")
    finally:
        connection.exec_driver_sql("PRAGMA legacy_alter_table=OFF")
    table.create(connection)
    columns = ", ".join(column.name for column in table.columns)
    connection.exec_driver_sql(
        f"INSERT INTO provider_attempts ({columns}) SELECT {columns} FROM {legacy_name}"
    )
    connection.exec_driver_sql(f"DROP TABLE {legacy_name}")
    for _, sql in triggers:
        connection.exec_driver_sql(sql)
    _require_exact_sqlite_table(connection, table)
    _require_provider_attempt_children_resolve(connection)


def _realign_forecast_job_defaults(connection: Connection) -> None:
    """Rebuild forecast_jobs where v24 and v27 wrote integer defaults unlike a fresh build.

    Custody compares every table with a fresh schema, so the mismatch refused backups.
    """
    if connection.dialect.name != "sqlite":
        return
    table = Base.metadata.tables["forecast_jobs"]
    if _sqlite_table_shape_issue(connection, table) is None:
        return
    if connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one() != 0:
        raise SchemaMigrationError(
            "forecast_jobs rebuild must run through create_schema with foreign keys off"
        )
    _require_migration_columns(
        connection,
        table_name=table.name,
        required_columns={column.name for column in table.columns},
    )
    triggers = tuple(
        (str(name), str(sql))
        for name, sql in connection.exec_driver_sql(
            "SELECT name, sql FROM sqlite_master "
            "WHERE type = 'trigger' AND tbl_name = 'forecast_jobs' ORDER BY name"
        )
    )
    for name, _ in triggers:
        connection.exec_driver_sql(f'DROP TRIGGER "{name}"')
    for name in _named_sqlite_indexes(connection, table.name):
        connection.exec_driver_sql(f'DROP INDEX "{name}"')
    legacy_name = "_forecast_jobs_before_v28"
    connection.exec_driver_sql("PRAGMA legacy_alter_table=ON")
    try:
        connection.exec_driver_sql(f"ALTER TABLE forecast_jobs RENAME TO {legacy_name}")
    finally:
        connection.exec_driver_sql("PRAGMA legacy_alter_table=OFF")
    table.create(connection)
    columns = ", ".join(column.name for column in table.columns)
    connection.exec_driver_sql(
        f"INSERT INTO forecast_jobs ({columns}) SELECT {columns} FROM {legacy_name}"
    )
    connection.exec_driver_sql(f"DROP TABLE {legacy_name}")
    for _, sql in triggers:
        connection.exec_driver_sql(sql)
    _require_exact_sqlite_table(connection, table)
    if connection.exec_driver_sql("PRAGMA foreign_key_check(forecast_jobs)").first():
        raise SchemaMigrationError("forecast_jobs rebuild orphaned rows")


def _require_provider_attempt_children_resolve(connection: Connection) -> None:
    for child in ("provider_attempts", *_PROVIDER_ATTEMPT_CHILD_TABLES):
        if connection.exec_driver_sql(f"PRAGMA foreign_key_check({child})").first():
            raise SchemaMigrationError(f"provider_attempts rebuild orphaned rows in {child}")


MIGRATIONS = (
    Migration(1, "initial_runtime_schema", _create_initial_schema),
    Migration(2, "market_reveal_purpose", _add_market_reveal_purpose),
    Migration(
        3,
        "durable_operations_and_research_coverage",
        _add_durable_operations_and_research_coverage,
    ),
    Migration(4, "truthful_execution_provenance", _add_truthful_execution_provenance),
    Migration(5, "research_quality_truth_gate", _add_research_quality_truth_gate),
    Migration(6, "durable_operation_lifecycle", _add_operation_lifecycle),
    Migration(7, "immutable_outcome_observations", _add_outcome_observation_history),
    Migration(8, "append_only_evaluation_records", _add_append_only_evaluation_records),
    Migration(9, "operation_result_integrity", _add_operation_result_integrity),
    Migration(10, "hash_chained_operation_events", _add_hash_chained_operation_events),
    Migration(11, "durable_tool_call_payloads", _add_durable_tool_call_payloads),
    Migration(12, "revalidate_legacy_outcomes", _revalidate_legacy_outcomes),
    Migration(
        13,
        "canonical_operation_projections",
        _add_canonical_operation_projections,
    ),
    Migration(
        14,
        "append_only_provider_attempt_journal",
        _add_append_only_provider_attempt_journal,
    ),
    Migration(
        15,
        "immutable_terminal_forecast_run_graphs",
        _add_immutable_terminal_forecast_run_graphs,
    ),
    Migration(
        16,
        "provider_attempt_trace_correlation",
        _add_provider_attempt_trace_correlation,
    ),
    Migration(17, "trading_foundations", _add_trading_foundations),
    Migration(18, "campaign_universe_engine", _add_campaign_universe_engine),
    Migration(19, "durable_trading_browser_events", _add_durable_trading_browser_events),
    Migration(20, "immutable_trading_promotion_evidence", _add_trading_promotion_evidence),
    Migration(21, "immutable_provider_rate_cards", _add_immutable_provider_rate_cards),
    Migration(22, "live_kalshi_contract_layer", _add_live_kalshi_contract_layer),
    Migration(
        23,
        "authorized_gemini_model_allowlist",
        _relax_provider_attempt_constants,
    ),
    Migration(24, "campaign_lifecycle", _add_campaign_lifecycle),
    Migration(25, "portfolio_equity_high_water_marks", _add_portfolio_equity_marks),
    Migration(26, "forecast_job_trade_cutoff", _add_forecast_job_trade_cutoff),
    Migration(27, "per_portfolio_halts_and_dispatch_generations", _add_portfolio_halts),
    Migration(28, "forecast_job_default_alignment", _realign_forecast_job_defaults),
    Migration(29, "forecast_validation_records", _add_forecast_validation_records),
    Migration(30, "paper_maker_trade_prints_and_quotes", _add_paper_maker_tables),
    Migration(31, "favorite_baseline_scan_signals", _add_favorite_scan_signals),
    Migration(32, "forecast_markout_attempts", _add_markout_attempts),
)


def migrate_schema(connection: Connection) -> None:
    """Apply pending schema migrations on a fresh or already-versioned database."""
    table_names = set(inspect(connection).get_table_names())
    if _SCHEMA_MIGRATIONS.name not in table_names:
        if table_names:
            tables = ", ".join(sorted(table_names))
            raise SchemaMigrationError(
                f"refusing to adopt an unversioned non-empty database; found tables: {tables}"
            )
        _MIGRATION_METADATA.create_all(connection)

    applied = {
        int(row.version): str(row.name)
        for row in connection.execute(
            select(_SCHEMA_MIGRATIONS.c.version, _SCHEMA_MIGRATIONS.c.name)
        )
    }
    unversioned_tables = table_names - {_SCHEMA_MIGRATIONS.name}
    if not applied and unversioned_tables:
        tables = ", ".join(sorted(unversioned_tables))
        raise SchemaMigrationError(
            f"refusing to adopt an unversioned non-empty database; found tables: {tables}"
        )
    _validate_applied_migrations(applied)
    for migration in MIGRATIONS:
        if migration.version in applied:
            continue
        migration.upgrade(connection)
        connection.execute(
            _SCHEMA_MIGRATIONS.insert().values(
                version=migration.version,
                name=migration.name,
                applied_at=utc_now(),
            )
        )


def has_pending_migrations(connection: Connection) -> bool:
    if _SCHEMA_MIGRATIONS.name not in inspect(connection).get_table_names():
        return True
    applied = set(connection.execute(select(_SCHEMA_MIGRATIONS.c.version)).scalars())
    return any(migration.version not in applied for migration in MIGRATIONS)


def current_schema_version(connection: Connection) -> int:
    if _SCHEMA_MIGRATIONS.name not in inspect(connection).get_table_names():
        return 0
    version = connection.execute(select(_SCHEMA_MIGRATIONS.c.version)).scalars().all()
    return max((int(item) for item in version), default=0)


def _validate_applied_migrations(applied: dict[int, str]) -> None:
    known = {migration.version: migration.name for migration in MIGRATIONS}
    unknown = sorted(set(applied) - set(known))
    if unknown:
        raise SchemaMigrationError(f"database has unknown schema versions: {unknown}")

    for version, name in applied.items():
        if known[version] != name:
            raise SchemaMigrationError(
                f"schema migration {version} is named {name!r}; expected {known[version]!r}"
            )

    # Versions absent from MIGRATIONS are numbering gaps reserved by concurrent work, not
    # missing history; every defined version below the newest applied one must be present.
    newest = max(applied, default=0)
    expected_prefix = {version for version in known if version <= newest}
    missing = sorted(expected_prefix - set(applied))
    if missing:
        raise SchemaMigrationError(f"database schema history has gaps: {missing}")
