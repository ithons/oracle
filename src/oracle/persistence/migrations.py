from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy import (
    Column,
    Connection,
    DateTime,
    Integer,
    MetaData,
    String,
    Table,
    inspect,
    select,
)

from oracle.core.time import utc_now
from oracle.persistence.models import Base

_MIGRATION_METADATA = MetaData()
_SCHEMA_MIGRATIONS = Table(
    "schema_migrations",
    _MIGRATION_METADATA,
    Column("version", Integer, primary_key=True),
    Column("name", String(128), nullable=False, unique=True),
    Column("applied_at", DateTime(timezone=True), nullable=False),
)


class SchemaMigrationError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class Migration:
    version: int
    name: str
    upgrade: Callable[[Connection], None]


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
        "ALTER TABLE market_reveals "
        "ADD COLUMN purpose VARCHAR(32) NOT NULL DEFAULT 'forecast'"
    )


def _add_durable_operations_and_research_coverage(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "research_tasks" not in table_names:
        raise SchemaMigrationError("research_tasks is missing from a version 2 database")

    research_columns = {
        str(column["name"]) for column in inspector.get_columns("research_tasks")
    }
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
        "forecast_runs": (
            "execution_mode VARCHAR(32) NOT NULL DEFAULT 'unspecified'",
        ),
        "agent_runs": (
            "generation_mode VARCHAR(32) NOT NULL DEFAULT 'unknown'",
            "llm_call_sequence INTEGER",
            "agent_spec_hash VARCHAR(64)",
        ),
        "critiques": (
            "generation_mode VARCHAR(32) NOT NULL DEFAULT 'unknown'",
            "llm_call_sequence INTEGER",
        ),
        "llm_calls": (
            "metadata_json JSON NOT NULL DEFAULT '{}'",
        ),
    }
    for table_name, definitions in additions.items():
        columns = {str(column["name"]) for column in inspector.get_columns(table_name)}
        for definition in definitions:
            column_name = definition.split(maxsplit=1)[0]
            if column_name not in columns:
                connection.exec_driver_sql(
                    f"ALTER TABLE {table_name} ADD COLUMN {definition}"
                )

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
        "CREATE INDEX IF NOT EXISTS ix_agent_runs_generation_mode "
        "ON agent_runs (generation_mode)"
    )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_critiques_generation_mode "
        "ON critiques (generation_mode)"
    )


def _add_research_quality_truth_gate(connection: Connection) -> None:
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    if "forecast_runs" not in table_names:
        raise SchemaMigrationError("forecast_runs is missing from a version 4 database")

    Base.metadata.tables["research_quality_reports"].create(connection, checkfirst=True)

    if "evidence_claims" in table_names:
        claim_columns = {
            str(column["name"]) for column in inspector.get_columns("evidence_claims")
        }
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
        connection.exec_driver_sql(
            "ALTER TABLE operations ADD COLUMN acknowledged_at DATETIME"
        )
    if "retry_of_operation_id" not in columns:
        connection.exec_driver_sql(
            "ALTER TABLE operations ADD COLUMN retry_of_operation_id VARCHAR(64) "
            "REFERENCES operations(id)"
        )
    connection.exec_driver_sql(
        "CREATE INDEX IF NOT EXISTS ix_operations_acknowledged_at "
        "ON operations (acknowledged_at)"
    )
    connection.exec_driver_sql(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_operations_retry_of_operation_id "
        "ON operations (retry_of_operation_id)"
    )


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

    expected_prefix = set(range(1, max(applied, default=0) + 1))
    missing = sorted(expected_prefix - set(applied))
    if missing:
        raise SchemaMigrationError(f"database schema history has gaps: {missing}")
