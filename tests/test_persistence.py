from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import Table, create_engine, func, inspect, select, text
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DatabaseError

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import (
    ForecastPhase,
    JsonValue,
    RecommendationAction,
    RunStatus,
    VisibilityPhase,
)
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.llm.provider import LLMCallRecord
from oracle.market.ingestion import MarketIngestionService
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobIntegrityError, BlobStore
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.migrations import MIGRATIONS, SchemaMigrationError, current_schema_version
from oracle.persistence.models import (
    AggregationRow,
    ArtifactRow,
    Base,
    CacheEntryRow,
    ConfigSnapshotRow,
    CritiqueRow,
    EvidenceClaimRow,
    ForecastRow,
    ForecastRunRow,
    LLMCallRow,
    MarketRevealRow,
    MarketRow,
    MarketSnapshotRow,
    OperationKind,
    PolicyDecisionRow,
    RecommendationRow,
    ResearchQualityReportRow,
    ResearchTaskRow,
    RunStageRow,
    SourceFetchRow,
    ToolCallRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
    InspectionRepository,
    MarketSnapshotRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
    build_config_hash,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.recommendation.schemas import MarketReveal
from oracle.research.quality import (
    ResearchQualityIssue,
    ResearchQualityIssueCode,
    ResearchQualityMetrics,
    ResearchQualityReport,
    ResearchQualityStatus,
)
from oracle.research.source_cache import SourceCache
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolExecutionResult, ToolRequest, ToolResultPayload
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus, PriceSnapshot
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine
from tests.support.research_tool import SyntheticResearchTool


def test_create_db_engine_creates_sqlite_parent_directory(tmp_path: Path) -> None:
    db_path = tmp_path / "nested" / "oracle.sqlite3"

    engine = create_db_engine(f"sqlite+pysqlite:///{db_path}")
    create_schema(engine)
    engine.dispose()

    assert db_path.exists()


def test_forecast_persistence_rechecks_pre_registered_artifact_bytes(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    digest = blob_store.put_json({"trusted": True})
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            digest,
            content_type="application/json",
            created_at=utc_now(),
        )
    blob_store._path_for(digest).write_text('{"trusted": false}', encoding="utf-8")

    with (
        session_scope(factory) as session,
        pytest.raises(BlobIntegrityError, match="content integrity"),
    ):
        ForecastRunRepository(session, blob_store)._save_artifact_if_available(
            digest,
            "application/json",
        )


def test_per_portfolio_halt_migration_upgrades_a_version_26_database() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        # Rewind to the version 26 shape: no halt table and no dispatch columns.
        connection.exec_driver_sql("DROP TABLE portfolio_risk_halts")
        for column in ("dispatch_generation", "dispatched_at", "retry_after"):
            connection.exec_driver_sql(f"ALTER TABLE forecast_jobs DROP COLUMN {column}")
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 27")

    create_schema(engine)

    columns = {column["name"] for column in inspect(engine).get_columns("forecast_jobs")}
    assert {"dispatch_generation", "dispatched_at", "retry_after"} <= columns
    assert "portfolio_risk_halts" in inspect(engine).get_table_names()
    with engine.connect() as connection:
        triggers = set(
            connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' "
                "AND tbl_name = 'portfolio_risk_halts'"
            ).scalars()
        )
    assert len(triggers) == 2


def test_create_schema_records_version_and_is_idempotent() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")

    create_schema(engine)
    with engine.connect() as connection:
        first = connection.execute(
            text("SELECT version, name FROM schema_migrations ORDER BY version")
        ).all()
    create_schema(engine)
    with engine.connect() as connection:
        second = connection.execute(
            text("SELECT version, name FROM schema_migrations ORDER BY version")
        ).all()

    assert first == second
    assert [(row.version, row.name) for row in first] == [
        (1, "initial_runtime_schema"),
        (2, "market_reveal_purpose"),
        (3, "durable_operations_and_research_coverage"),
        (4, "truthful_execution_provenance"),
        (5, "research_quality_truth_gate"),
        (6, "durable_operation_lifecycle"),
        (7, "immutable_outcome_observations"),
        (8, "append_only_evaluation_records"),
        (9, "operation_result_integrity"),
        (10, "hash_chained_operation_events"),
        (11, "durable_tool_call_payloads"),
        (12, "revalidate_legacy_outcomes"),
        (13, "canonical_operation_projections"),
        (14, "append_only_provider_attempt_journal"),
        (15, "immutable_terminal_forecast_run_graphs"),
        (16, "provider_attempt_trace_correlation"),
        (17, "trading_foundations"),
        (18, "campaign_universe_engine"),
        (19, "durable_trading_browser_events"),
        (20, "immutable_trading_promotion_evidence"),
        (21, "immutable_provider_rate_cards"),
        (22, "live_kalshi_contract_layer"),
        (23, "authorized_gemini_model_allowlist"),
        (24, "campaign_lifecycle"),
        (25, "portfolio_equity_high_water_marks"),
        (26, "forecast_job_trade_cutoff"),
        (27, "per_portfolio_halts_and_dispatch_generations"),
        (28, "forecast_job_default_alignment"),
        (29, "forecast_validation_records"),
        (30, "paper_maker_trade_prints_and_quotes"),
        (31, "favorite_baseline_scan_signals"),
        (32, "forecast_markout_attempts"),
    ]
    assert [row.version for row in first] == [migration.version for migration in MIGRATIONS]


def test_trading_browser_receipts_and_events_are_append_only() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO browser_action_receipts VALUES "
            "('receipt-1', 'emergency_stop', ?, ?, 2, 200, '{}', ?)",
            ("a" * 64, "b" * 64, "2026-07-31 00:00:00"),
        )
        connection.exec_driver_sql(
            "INSERT INTO trading_events "
            "(topic, resource_type, resource_id, resource_version, payload, created_at, "
            "previous_hash, event_hash) VALUES ('runtime.changed', 'runtime', '1', 2, '{}', "
            "?, NULL, ?)",
            ("2026-07-31 00:00:00", "c" * 64),
        )

    for table_name in ("browser_action_receipts", "trading_events"):
        with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
            connection.exec_driver_sql(f"UPDATE {table_name} SET rowid = rowid")
        with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
            connection.exec_driver_sql(f"DELETE FROM {table_name}")


def test_trading_promotion_evidence_tables_are_append_only() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO campaign_mandates VALUES ('mandate-1', 1, ?, ?, ?, 1000000000, ?, '{}')",
            (
                "2026-07-31 00:00:00",
                "2026-07-31 00:00:00",
                "2026-09-25 00:00:00",
                "a" * 64,
            ),
        )
        connection.exec_driver_sql(
            "INSERT INTO trading_cohorts VALUES "
            "('cohort-1', 'mandate-1', ?, 'blind', ?, ?, ?, '{}')",
            (
                "a" * 64,
                "b" * 64,
                "2026-07-31 00:00:00",
                "2026-07-31 00:00:00",
            ),
        )

    with engine.connect() as connection:
        trigger_names = {
            name
            for (name,) in connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type = 'trigger'"
            )
        }
    for table_name in (
        "trading_cohorts",
        "campaign_evaluation_snapshots",
        "promotion_reports",
        "promotion_certificates",
    ):
        assert f"trg_{table_name}_no_update" in trigger_names
        assert f"trg_{table_name}_no_delete" in trigger_names

    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql("UPDATE trading_cohorts SET strategy = 'price_aware'")
    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM trading_cohorts")


def test_create_schema_migrates_existing_market_reveals_to_forecast_purpose() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations (version, name, applied_at) "
            "VALUES (1, 'initial_runtime_schema', '2026-01-01 00:00:00')"
        )
        connection.exec_driver_sql(
            "CREATE TABLE market_reveals (id INTEGER PRIMARY KEY AUTOINCREMENT)"
        )
        connection.exec_driver_sql("INSERT INTO market_reveals DEFAULT VALUES")
        connection.exec_driver_sql(
            "CREATE TABLE research_tasks ("
            "run_id VARCHAR(64) NOT NULL, id VARCHAR(64) NOT NULL, question TEXT NOT NULL, "
            "tool_policy JSON NOT NULL, status VARCHAR(32) NOT NULL, "
            "result_artifact_hash VARCHAR(64), PRIMARY KEY (run_id, id))"
        )
        Base.metadata.tables["forecast_runs"].create(connection)
        connection.exec_driver_sql(
            "CREATE TABLE agents (id VARCHAR(64) PRIMARY KEY, version VARCHAR(64) NOT NULL)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE agent_runs (run_id VARCHAR(64), id VARCHAR(64), "
            "model VARCHAR(128), latency_ms INTEGER)"
        )
        connection.exec_driver_sql("CREATE TABLE critiques (id VARCHAR(64) PRIMARY KEY)")
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, error TEXT)"
        )
        connection.exec_driver_sql("CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )

    create_schema(engine)

    with engine.connect() as connection:
        purpose = connection.exec_driver_sql("SELECT purpose FROM market_reveals").scalar_one()
        migration = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 2"
        ).scalar_one()
        operation_migration = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 3"
        ).scalar_one()
        table_names = set(inspect(connection).get_table_names())
        research_columns = {
            column["name"] for column in inspect(connection).get_columns("research_tasks")
        }

    assert purpose == "forecast"
    assert migration == "market_reveal_purpose"
    assert operation_migration == "durable_operations_and_research_coverage"
    assert {"operations", "operation_events"} <= table_names
    assert "coverage_json" in research_columns


def test_create_schema_adds_research_quality_truth_columns_to_version_four() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations VALUES "
            "(1, 'initial_runtime_schema', '2026-01-01'), "
            "(2, 'market_reveal_purpose', '2026-01-01'), "
            "(3, 'durable_operations_and_research_coverage', '2026-01-01'), "
            "(4, 'truthful_execution_provenance', '2026-01-01')"
        )
        Base.metadata.tables["forecast_runs"].create(connection)
        connection.exec_driver_sql(
            "CREATE TABLE evidence_claims ("
            "run_id VARCHAR(64) NOT NULL, id VARCHAR(64) NOT NULL, text TEXT NOT NULL, "
            "PRIMARY KEY (run_id, id))"
        )
        connection.exec_driver_sql(
            "INSERT INTO evidence_claims VALUES ('run-1', 'claim-1', 'legacy claim')"
        )
        connection.exec_driver_sql(
            "CREATE TABLE operations ("
            "id VARCHAR(64) PRIMARY KEY, kind VARCHAR(32) NOT NULL, "
            "status VARCHAR(32) NOT NULL, idempotency_key VARCHAR(128) NOT NULL UNIQUE, "
            "request_hash VARCHAR(64) NOT NULL, request_payload JSON NOT NULL, "
            "result_payload JSON, run_id VARCHAR(64), current_stage VARCHAR(128), "
            "created_at DATETIME NOT NULL, started_at DATETIME, completed_at DATETIME, "
            "cancel_requested_at DATETIME, error_type VARCHAR(256), error_message TEXT)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE operation_events ("
            "operation_id VARCHAR(64) NOT NULL, sequence INTEGER NOT NULL, "
            "event_kind VARCHAR(32) NOT NULL, operation_status VARCHAR(32), "
            "stage_name VARCHAR(128), stage_status VARCHAR(32), payload JSON NOT NULL, "
            "created_at DATETIME NOT NULL, PRIMARY KEY (operation_id, sequence))"
        )
        connection.exec_driver_sql("CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, error TEXT)"
        )
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")

    create_schema(engine)
    create_schema(engine)

    with engine.connect() as connection:
        claim_columns = {
            column["name"] for column in inspect(connection).get_columns("evidence_claims")
        }
        migrated_claim = connection.exec_driver_sql(
            "SELECT supporting_excerpt, excerpt_verified, provenance_issue "
            "FROM evidence_claims WHERE id = 'claim-1'"
        ).one()
        migration_name = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 5"
        ).scalar_one()
        table_names = set(inspect(connection).get_table_names())

    assert {
        "supporting_excerpt",
        "excerpt_verified",
        "provenance_issue",
    } <= claim_columns
    assert tuple(migrated_claim) == ("", 0, None)
    assert "research_quality_reports" in table_names
    assert migration_name == "research_quality_truth_gate"


def test_create_schema_adds_operation_lifecycle_to_version_five() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations VALUES "
            "(1, 'initial_runtime_schema', '2026-01-01'), "
            "(2, 'market_reveal_purpose', '2026-01-01'), "
            "(3, 'durable_operations_and_research_coverage', '2026-01-01'), "
            "(4, 'truthful_execution_provenance', '2026-01-01'), "
            "(5, 'research_quality_truth_gate', '2026-01-01')"
        )
        connection.exec_driver_sql(
            "CREATE TABLE operations ("
            "id VARCHAR(64) PRIMARY KEY, kind VARCHAR(32) NOT NULL, "
            "status VARCHAR(32) NOT NULL, idempotency_key VARCHAR(128) NOT NULL UNIQUE, "
            "request_hash VARCHAR(64) NOT NULL, request_payload JSON NOT NULL, "
            "result_payload JSON, run_id VARCHAR(64), current_stage VARCHAR(128), "
            "created_at DATETIME NOT NULL, started_at DATETIME, completed_at DATETIME, "
            "cancel_requested_at DATETIME, error_type VARCHAR(256), error_message TEXT)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE operation_events ("
            "operation_id VARCHAR(64) NOT NULL, sequence INTEGER NOT NULL, "
            "event_kind VARCHAR(32) NOT NULL, operation_status VARCHAR(32), "
            "stage_name VARCHAR(128), stage_status VARCHAR(32), payload JSON NOT NULL, "
            "created_at DATETIME NOT NULL, PRIMARY KEY (operation_id, sequence))"
        )
        request: dict[str, JsonValue] = {"market": "KXLEGACY"}
        connection.execute(
            text(
                "INSERT INTO operations ("
                "id, kind, status, idempotency_key, request_hash, request_payload, created_at"
                ") VALUES ("
                "'legacy-operation', 'forecast', 'queued', 'legacy-key', :request_hash, "
                "'{\"market\":\"KXLEGACY\"}', '2026-01-01')"
            ),
            {"request_hash": sha256_json(request)},
        )
        connection.exec_driver_sql(
            "INSERT INTO operation_events VALUES ("
            "'legacy-operation', 1, 'status', 'queued', NULL, NULL, '{}', '2026-01-01')"
        )
        connection.exec_driver_sql("CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)")
        Base.metadata.tables["forecast_runs"].create(connection)
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, error TEXT)"
        )
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")

    create_schema(engine)
    create_schema(engine)

    with engine.connect() as connection:
        operation_columns = {
            column["name"] for column in inspect(connection).get_columns("operations")
        }
        migrated = connection.exec_driver_sql(
            "SELECT acknowledged_at, retry_of_operation_id FROM operations "
            "WHERE id = 'legacy-operation'"
        ).one()
        migration_name = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 6"
        ).scalar_one()
        indexes = {index["name"] for index in inspect(connection).get_indexes("operations")}

    assert {"acknowledged_at", "retry_of_operation_id"} <= operation_columns
    assert tuple(migrated) == (None, None)
    assert "ix_operations_acknowledged_at" in indexes
    assert "uq_operations_retry_of_operation_id" in indexes
    assert migration_name == "durable_operation_lifecycle"


def test_schema_ten_hash_chains_existing_operation_events() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.execute(
            text(
                "INSERT INTO schema_migrations (version, name, applied_at) "
                "VALUES (:version, :name, '2026-01-01')"
            ),
            [
                {"version": migration.version, "name": migration.name}
                for migration in MIGRATIONS
                if migration.version <= 9
            ],
        )
        operations = Base.metadata.tables["operations"]
        operations.create(connection)
        connection.exec_driver_sql(
            "CREATE TABLE operation_events ("
            "operation_id VARCHAR(64) NOT NULL REFERENCES operations(id), "
            "sequence INTEGER NOT NULL, event_kind VARCHAR(32) NOT NULL, "
            "operation_status VARCHAR(32), stage_name VARCHAR(128), "
            "stage_status VARCHAR(32), payload JSON NOT NULL, "
            "created_at DATETIME NOT NULL, "
            "PRIMARY KEY (operation_id, sequence))"
        )
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls ("
            "id VARCHAR(64) PRIMARY KEY, run_id VARCHAR(64) NOT NULL, "
            "tool_id VARCHAR(128) NOT NULL, phase VARCHAR(64) NOT NULL, "
            "input_hash VARCHAR(64) NOT NULL, output_hash VARCHAR(64), "
            "error TEXT, latency_ms INTEGER)"
        )
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")
        for table_name in ("markets", "artifacts", "outcome_observations", "outcomes"):
            Base.metadata.tables[table_name].create(connection)
        Base.metadata.tables["forecast_runs"].create(connection)
        request: dict[str, JsonValue] = {"catalog_id": "legacy"}
        connection.execute(
            operations.insert().values(
                id="legacy-operation",
                kind="replay",
                status="running",
                idempotency_key="legacy-operation-key",
                request_hash=sha256_json(request),
                request_payload=request,
                result_hash=None,
                result_payload=None,
                run_id=None,
                current_stage=None,
                created_at=datetime(2026, 1, 1, tzinfo=UTC),
                started_at=datetime(2026, 1, 1, 0, 0, 1, tzinfo=UTC),
                completed_at=None,
                cancel_requested_at=None,
                error_type=None,
                error_message=None,
                acknowledged_at=None,
                retry_of_operation_id=None,
            )
        )
        connection.exec_driver_sql(
            "INSERT INTO operation_events VALUES "
            "('legacy-operation', 1, 'status', 'queued', NULL, NULL, '{}', "
            "'2026-01-01 00:00:00'), "
            "('legacy-operation', 2, 'status', 'running', NULL, NULL, '{}', "
            "'2026-01-01 00:00:01')"
        )

    create_schema(engine)

    with engine.connect() as connection:
        columns = {column["name"] for column in inspect(connection).get_columns("operation_events")}
        rows = connection.execute(
            text(
                "SELECT sequence, previous_hash, event_hash FROM operation_events ORDER BY sequence"
            )
        ).all()
        version = connection.execute(
            text("SELECT MAX(version) FROM schema_migrations")
        ).scalar_one()

    assert {"previous_hash", "event_hash"} <= columns
    assert version == MIGRATIONS[-1].version
    assert "provider_request_count" in {
        column["name"] for column in inspect(engine).get_columns("llm_calls")
    }
    assert rows[0].previous_hash is None
    assert len(rows[0].event_hash) == 64
    assert rows[1].previous_hash == rows[0].event_hash
    assert len(rows[1].event_hash) == 64
    assert rows[2].previous_hash == rows[1].event_hash
    assert len(rows[2].event_hash) == 64

    with (
        pytest.raises(DatabaseError, match="CHECK constraint failed"),
        engine.begin() as connection,
    ):
        connection.exec_driver_sql(
            "INSERT INTO llm_calls (run_id, sequence, provider_request_count) "
            "VALUES ('negative-provider-count', 1, -1)"
        )

    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE operation_events SET payload = '{\"tampered\": true}' "
            "WHERE operation_id = 'legacy-operation' AND sequence = 1"
        )
    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql(
            "DELETE FROM operation_events WHERE operation_id = 'legacy-operation' AND sequence = 1"
        )


def test_schema_thirteen_appends_canonical_operation_projection_snapshots() -> None:
    engine = _version_twelve_operation_engine()

    create_schema(engine)

    events = Base.metadata.tables["operation_events"]
    with engine.connect() as connection:
        version = connection.execute(
            text("SELECT MAX(version) FROM schema_migrations")
        ).scalar_one()
        rows = (
            connection.execute(select(events).order_by(events.c.operation_id, events.c.sequence))
            .mappings()
            .all()
        )
    grouped = {
        operation_id: [row for row in rows if row["operation_id"] == operation_id]
        for operation_id in {str(row["operation_id"]) for row in rows}
    }
    snapshots = {
        operation_id: [
            row for row in operation_events if row["payload"].get("action") == "projection_snapshot"
        ]
        for operation_id, operation_events in grouped.items()
    }

    assert version == MIGRATIONS[-1].version
    assert {operation_id: len(rows) for operation_id, rows in snapshots.items()} == {
        "retry-operation": 1,
        "retry-source": 1,
    }
    source_snapshot = snapshots["retry-source"][0]
    retry_snapshot = snapshots["retry-operation"][0]
    assert source_snapshot["sequence"] == 5
    assert source_snapshot["previous_hash"] == grouped["retry-source"][-2]["event_hash"]
    assert retry_snapshot["sequence"] == 2
    assert retry_snapshot["previous_hash"] == grouped["retry-operation"][-2]["event_hash"]
    projection_keys = {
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
        "retried_by_operation_id",
    }
    source_projection = source_snapshot["payload"]["projection"]
    retry_projection = retry_snapshot["payload"]["projection"]
    assert set(source_projection) == projection_keys
    assert source_projection["retried_by_operation_id"] == "retry-operation"
    assert retry_projection["retry_of_operation_id"] == "retry-source"

    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        source = OperationRepository(session).get_detail("retry-source")
        retry = OperationRepository(session).get_detail("retry-operation")

    assert source is not None
    assert source.lineage.retried_by_operation_id == "retry-operation"
    assert retry is not None
    assert retry.lineage.root_operation_id == "retry-source"

    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE operation_events SET payload = '{}' "
            "WHERE operation_id = 'retry-source' AND sequence = 5"
        )


def test_schema_thirteen_rejects_a_tampered_operation_event_chain() -> None:
    engine = _version_twelve_operation_engine()
    with engine.begin() as connection:
        connection.exec_driver_sql("DROP TRIGGER trg_operation_events_no_update")
        connection.exec_driver_sql(
            "UPDATE operation_events SET payload = '{\"tampered\": true}' "
            "WHERE operation_id = 'retry-source' AND sequence = 1"
        )

    with pytest.raises(SchemaMigrationError, match="failed its hash chain"):
        create_schema(engine)


def test_schema_thirteen_rejects_disagreeing_retry_history() -> None:
    engine = _version_twelve_operation_engine(retry_marker_successor="missing-successor")

    with pytest.raises(SchemaMigrationError, match="retry marker disagrees"):
        create_schema(engine)


def test_schema_thirteen_rejects_a_row_lifecycle_that_disagrees_with_events() -> None:
    engine = _version_twelve_operation_engine()
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE operations SET status = 'succeeded', "
            "error_type = NULL, error_message = NULL WHERE id = 'retry-source'"
        )

    with pytest.raises(SchemaMigrationError, match="lifecycle history disagrees"):
        create_schema(engine)


def test_schema_thirteen_preserves_legacy_run_and_result_without_event_bindings() -> None:
    engine = _version_twelve_operation_engine()
    result: dict[str, JsonValue] = {"legacy": "receipt"}
    operations = Base.metadata.tables["operations"]
    with engine.begin() as connection:
        connection.execute(
            operations.update()
            .where(operations.c.id == "retry-source")
            .values(
                result_payload=result,
                result_hash=sha256_json(result),
                run_id="legacy-run-link",
            )
        )

    create_schema(engine)

    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        operation = OperationRepository(session).get("retry-source")
    assert operation is not None
    assert operation.run_id == "legacy-run-link"
    assert operation.result == result


def test_schema_thirteen_rejects_operations_without_events() -> None:
    engine = _version_twelve_operation_engine()
    with engine.begin() as connection:
        connection.exec_driver_sql("DROP TRIGGER trg_operation_events_no_delete")
        connection.exec_driver_sql(
            "DELETE FROM operation_events WHERE operation_id = 'retry-source'"
        )

    with pytest.raises(SchemaMigrationError, match="has no event history"):
        create_schema(engine)


def _version_twelve_operation_engine(
    *,
    retry_marker_successor: str = "retry-operation",
) -> Engine:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    created_at = datetime(2026, 1, 1, tzinfo=UTC)
    request: dict[str, JsonValue] = {"catalog_id": "legacy"}
    operations = Base.metadata.tables["operations"]
    events = Base.metadata.tables["operation_events"]
    with engine.begin() as connection:
        Base.metadata.create_all(connection)
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.execute(
            text(
                "INSERT INTO schema_migrations (version, name, applied_at) "
                "VALUES (:version, :name, '2026-01-01')"
            ),
            [
                {"version": migration.version, "name": migration.name}
                for migration in MIGRATIONS
                if migration.version <= 12
            ],
        )
        connection.execute(
            operations.insert(),
            (
                {
                    "id": "retry-source",
                    "kind": "replay",
                    "status": "failed",
                    "idempotency_key": "retry-source-key",
                    "request_hash": sha256_json(request),
                    "request_payload": request,
                    "result_hash": None,
                    "result_payload": None,
                    "run_id": None,
                    "current_stage": None,
                    "created_at": created_at,
                    "started_at": created_at + timedelta(seconds=1),
                    "completed_at": created_at + timedelta(seconds=2),
                    "cancel_requested_at": None,
                    "error_type": "RetryableFailure",
                    "error_message": "retry this operation",
                    "acknowledged_at": None,
                    "retry_of_operation_id": None,
                },
                {
                    "id": "retry-operation",
                    "kind": "replay",
                    "status": "queued",
                    "idempotency_key": "retry-operation-key",
                    "request_hash": sha256_json(request),
                    "request_payload": request,
                    "result_hash": None,
                    "result_payload": None,
                    "run_id": None,
                    "current_stage": None,
                    "created_at": created_at + timedelta(seconds=3),
                    "started_at": None,
                    "completed_at": None,
                    "cancel_requested_at": None,
                    "error_type": None,
                    "error_message": None,
                    "acknowledged_at": None,
                    "retry_of_operation_id": "retry-source",
                },
            ),
        )
        connection.execute(
            events.insert(),
            (
                _legacy_operation_event(
                    operation_id="retry-source",
                    sequence=1,
                    status="queued",
                    payload={},
                    created_at=created_at,
                ),
                _legacy_operation_event(
                    operation_id="retry-source",
                    sequence=2,
                    status="running",
                    payload={},
                    created_at=created_at + timedelta(seconds=1),
                ),
                _legacy_operation_event(
                    operation_id="retry-source",
                    sequence=3,
                    status="failed",
                    payload={
                        "error_type": "RetryableFailure",
                        "error_message": "retry this operation",
                    },
                    created_at=created_at + timedelta(seconds=2),
                ),
                _legacy_operation_event(
                    operation_id="retry-source",
                    sequence=4,
                    status="failed",
                    payload={
                        "action": "retried",
                        "retried_by_operation_id": retry_marker_successor,
                    },
                    created_at=created_at + timedelta(seconds=3),
                ),
                _legacy_operation_event(
                    operation_id="retry-operation",
                    sequence=1,
                    status="queued",
                    payload={"retry_of_operation_id": "retry-source"},
                    created_at=created_at + timedelta(seconds=3),
                ),
            ),
        )
        next(migration for migration in MIGRATIONS if migration.version == 10).upgrade(connection)
    return engine


def _legacy_operation_event(
    *,
    operation_id: str,
    sequence: int,
    status: str,
    payload: dict[str, JsonValue],
    created_at: datetime,
) -> dict[str, object]:
    return {
        "operation_id": operation_id,
        "sequence": sequence,
        "event_kind": "status",
        "operation_status": status,
        "stage_name": None,
        "stage_status": None,
        "payload": payload,
        "created_at": created_at,
        "previous_hash": None,
        "event_hash": "0" * 64,
    }


def test_schema_ten_rejects_missing_history_for_existing_operations() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.execute(
            text(
                "INSERT INTO schema_migrations (version, name, applied_at) "
                "VALUES (:version, :name, '2026-01-01')"
            ),
            [
                {"version": migration.version, "name": migration.name}
                for migration in MIGRATIONS
                if migration.version <= 9
            ],
        )
        connection.exec_driver_sql("CREATE TABLE operations (id VARCHAR(64) PRIMARY KEY)")
        connection.exec_driver_sql("INSERT INTO operations VALUES ('orphaned-operation')")

    with pytest.raises(
        SchemaMigrationError,
        match="operation_events is missing from a non-empty version 9 database",
    ):
        create_schema(engine)


def test_schema_eleven_rejects_legacy_nondurable_tool_calls() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.execute(
            text(
                "INSERT INTO schema_migrations (version, name, applied_at) "
                "VALUES (:version, :name, '2026-01-01')"
            ),
            [
                {"version": migration.version, "name": migration.name}
                for migration in MIGRATIONS
                if migration.version <= 10
            ],
        )
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls ("
            "id VARCHAR(64) PRIMARY KEY, run_id VARCHAR(64) NOT NULL, "
            "tool_id VARCHAR(128) NOT NULL, phase VARCHAR(64) NOT NULL, "
            "input_hash VARCHAR(64) NOT NULL, output_hash VARCHAR(64), "
            "error TEXT, latency_ms INTEGER)"
        )
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")
        connection.exec_driver_sql(
            "INSERT INTO tool_calls VALUES "
            "('ok', 'run', 'web_search', 'blind', 'input', 'output', NULL, 1), "
            "('failed', 'run', 'web_fetch', 'blind', 'input', 'output', 'failed', 1)"
        )

    with pytest.raises(SchemaMigrationError, match="no guaranteed durable payloads"):
        create_schema(engine)


def test_create_schema_rejects_unversioned_nonempty_database() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE legacy_state (id INTEGER PRIMARY KEY)")

    with pytest.raises(SchemaMigrationError, match="unversioned non-empty database"):
        create_schema(engine)


def test_sqlite_foreign_keys_are_enabled_on_each_connection(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}")
    create_schema(engine)

    with engine.connect() as first:
        assert first.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1
    engine.dispose()
    with engine.connect() as second:
        assert second.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1


def test_repository_persists_research_quality_from_failed_checkpoint() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    generated_at = utc_now()
    report = ResearchQualityReport(
        status=ResearchQualityStatus.DEGRADED,
        issues=(
            ResearchQualityIssue(
                code=ResearchQualityIssueCode.INSUFFICIENT_PUBLISHER_DIVERSITY,
                severity=ResearchQualityStatus.DEGRADED,
                detail="Only one independent publisher was available.",
            ),
        ),
        metrics=ResearchQualityMetrics(
            task_count=2,
            covered_task_count=2,
            claim_count=2,
            verified_claim_count=2,
            eligible_claim_count=2,
            independent_publisher_count=1,
        ),
        generated_at=generated_at,
    )

    with session_scope(factory) as session:
        repository = ForecastRunRepository(session)
        repository.start_run(
            run_id="quality-checkpoint",
            requested_market="KXABC-26DEC31-T1",
            config_hash=sha256_json({"test": True}),
            started_at=generated_at,
            execution_mode=RunExecutionMode.SMOKE,
        )
        repository.mark_failed(
            run_id="quality-checkpoint",
            failed_at=generated_at,
            error_type="ExpectedFailure",
            error_message="test failure after quality evaluation",
            checkpoint=ForecastRunCheckpoint(
                execution_mode=RunExecutionMode.SMOKE,
                research_quality=report,
            ),
        )

    with session_scope(factory) as session:
        row = session.get(ResearchQualityReportRow, "quality-checkpoint")
        inspection = InspectionRepository(session)
        detail = inspection.get_run_detail("quality-checkpoint")
        summary = inspection.list_runs()[0]

    assert row is not None
    assert row.version == 1
    assert row.status == ResearchQualityStatus.DEGRADED.value
    assert row.issues_json[0]["code"] == "INSUFFICIENT_PUBLISHER_DIVERSITY"
    assert row.metrics_json == report.metrics.model_dump(mode="json")
    assert detail is not None
    assert detail["research_quality"] == {
        "version": 1,
        "status": "DEGRADED",
        "issues": report.model_dump(mode="json")["issues"],
        "metrics": report.metrics.model_dump(mode="json"),
        "generated_at": row.generated_at.isoformat(),
    }
    assert summary["research_quality_status"] == "DEGRADED"


async def test_repository_persists_workflow_result() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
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
    run_id = "test-run"

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, run_id)
        aggregations = session.scalars(select(AggregationRow)).all()
        recommendations = session.scalars(select(RecommendationRow)).all()
        policy_decisions = session.scalars(select(PolicyDecisionRow)).all()
        research_tasks = session.scalars(select(ResearchTaskRow).order_by(ResearchTaskRow.id)).all()
        quality = session.get(ResearchQualityReportRow, run_id)
        evidence_claims = session.scalars(
            select(EvidenceClaimRow).where(EvidenceClaimRow.run_id == run_id)
        ).all()
        detail = InspectionRepository(session).get_run_detail(run_id)

    assert run is not None
    assert run.market_ticker == "KXABC-26DEC31-T1"
    assert len(aggregations) == 2
    assert len(recommendations) == 1
    assert "edge_audit" in recommendations[0].diagnostics
    assert "shadow_policies" in recommendations[0].diagnostics
    assert {decision.source for decision in policy_decisions} >= {"production", "shadow"}
    assert "production_conservative" in {decision.policy_id for decision in policy_decisions}
    assert "current_conservative" in {decision.policy_id for decision in policy_decisions}
    coverage = result.evidence.research_coverage
    assert coverage is not None
    expected_coverage = {task.task_id: task.model_dump(mode="json") for task in coverage.tasks}
    assert {task.id: task.status for task in research_tasks} == {
        task.task_id: task.status.value for task in coverage.tasks
    }
    assert {task.id: task.coverage_json for task in research_tasks} == expected_coverage
    assert quality is not None
    assert quality.status == result.research_quality.status.value
    assert quality.metrics_json == result.research_quality.metrics.model_dump(mode="json")
    claims_by_id = {claim.claim_id: claim for claim in result.evidence.claims}
    assert {
        claim.id: (
            claim.supporting_excerpt,
            bool(claim.excerpt_verified),
            claim.provenance_issue,
        )
        for claim in evidence_claims
    } == {
        claim_id: (
            claim.supporting_excerpt,
            claim.excerpt_verified,
            claim.provenance_issue.value if claim.provenance_issue is not None else None,
        )
        for claim_id, claim in claims_by_id.items()
    }
    assert detail is not None
    detail_claims = cast(list[dict[str, JsonValue]], detail["evidence_claims"])
    assert all("supporting_excerpt" in claim for claim in detail_claims)
    assert all("excerpt_verified" in claim for claim in detail_claims)
    assert all("provenance_issue" in claim for claim in detail_claims)


async def test_repository_persists_decision_reveal_timestamp_and_selected_fee() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await OracleWorkflow(
        market_client=RefreshingMarketClient(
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
    assert result.decision_market_reveal is not None
    assert result.recommendation.action is RecommendationAction.BUY_YES

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id="decision-reveal-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        reveals = session.scalars(
            select(MarketRevealRow)
            .where(MarketRevealRow.run_id == "decision-reveal-run")
            .order_by(MarketRevealRow.id)
        ).all()
        production = session.scalar(
            select(PolicyDecisionRow).where(
                PolicyDecisionRow.run_id == "decision-reveal-run",
                PolicyDecisionRow.source == "production",
            )
        )
        refresh_stage = session.scalar(
            select(RunStageRow).where(
                RunStageRow.run_id == "decision-reveal-run",
                RunStageRow.name == "recommendation_market_refresh",
            )
        )

    audit = cast(dict[str, JsonValue], result.recommendation.diagnostics["edge_audit"])
    yes_audit = cast(dict[str, JsonValue], audit["yes"])
    assert [reveal.purpose for reveal in reveals] == ["forecast", "decision"]
    assert production is not None
    assert production.decided_at == result.decision_market_reveal.revealed_at
    assert production.fee_per_contract == yes_audit["fee_per_contract"]
    assert production.fee_per_contract != result.decision_market_reveal.fee_per_contract
    assert refresh_stage is not None
    assert refresh_stage.output_hash is not None


async def test_repository_keeps_identical_results_complete_across_runs() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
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
    run_ids = ("repeat-run-a", "repeat-run-b")

    with session_scope(factory) as session:
        for run_id in run_ids:
            ForecastRunRepository(session).save_result(
                run_id=run_id,
                config_hash=sha256_json({"test": True}),
                result=result,
            )

    with (
        session_scope(factory) as session,
        pytest.raises(ValueError, match="run traces are immutable"),
    ):
        ForecastRunRepository(session).save_result(
            run_id=run_ids[0],
            config_hash=sha256_json({"test": False}),
            result=result,
        )

    expected_forecasts = (
        len(result.blind_forecasts)
        + len(result.blind_revisions)
        + len(result.market_aware_revisions)
    )
    with session_scope(factory) as session:
        for run_id in run_ids:
            assert session.scalar(
                select(func.count())
                .select_from(ResearchTaskRow)
                .where(ResearchTaskRow.run_id == run_id)
            ) == len(result.research_plan.tasks)
            assert session.scalar(
                select(func.count())
                .select_from(SourceFetchRow)
                .where(SourceFetchRow.run_id == run_id)
            ) == len(result.evidence.fetches)
            assert session.scalar(
                select(func.count())
                .select_from(EvidenceClaimRow)
                .where(EvidenceClaimRow.run_id == run_id)
            ) == len(result.evidence.claims)
            assert (
                session.scalar(
                    select(func.count())
                    .select_from(ForecastRow)
                    .where(ForecastRow.run_id == run_id)
                )
                == expected_forecasts
            )
            assert session.scalar(
                select(func.count()).select_from(CritiqueRow).where(CritiqueRow.run_id == run_id)
            ) == len(result.critiques)

        forecasts_by_run = {
            run_id: {
                row.id
                for row in session.scalars(select(ForecastRow).where(ForecastRow.run_id == run_id))
            }
            for run_id in run_ids
        }
        fetch_keys = {(row.run_id, row.id) for row in session.scalars(select(SourceFetchRow))}
        claims = session.scalars(select(EvidenceClaimRow)).all()

    assert forecasts_by_run[run_ids[0]] == forecasts_by_run[run_ids[1]]
    assert all(
        claim.fetch_id is None or (claim.run_id, claim.fetch_id) in fetch_keys for claim in claims
    )


@pytest.mark.parametrize(
    "status",
    (RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.INVALIDATED),
)
def test_terminal_forecast_run_rows_are_database_immutable(status: RunStatus) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    timestamp = utc_now()
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        session.add(
            ForecastRunRow(
                id=f"immutable-{status.value}",
                requested_market="KXIMMUTABLE",
                market_ticker=None,
                status=status.value,
                execution_mode=RunExecutionMode.SMOKE.value,
                config_hash="a" * 64,
                created_at=timestamp,
                completed_at=timestamp,
                error_type=("ExpectedFailure" if status is RunStatus.FAILED else None),
                error_message=("terminal test run" if status is RunStatus.FAILED else None),
            )
        )

    with (
        pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
        engine.begin() as connection,
    ):
        connection.execute(
            text("UPDATE forecast_runs SET config_hash = :digest WHERE id = :run_id"),
            {"digest": "b" * 64, "run_id": f"immutable-{status.value}"},
        )
    with (
        pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
        engine.begin() as connection,
    ):
        connection.execute(
            text("DELETE FROM forecast_runs WHERE id = :run_id"),
            {"run_id": f"immutable-{status.value}"},
        )

    table = cast(Table, ForecastRunRow.__table__)
    with engine.begin() as connection:
        stored = dict(
            connection.execute(select(table).where(table.c.id == f"immutable-{status.value}"))
            .mappings()
            .one()
        )
        connection.execute(sqlite_insert(table).values(**stored).prefix_with("OR REPLACE"))
    changed = {**stored, "config_hash": "c" * 64}
    with (
        pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
        engine.begin() as connection,
    ):
        connection.execute(sqlite_insert(table).values(**changed).prefix_with("OR REPLACE"))

    with engine.connect() as connection:
        digest = connection.scalar(
            select(table.c.config_hash).where(table.c.id == f"immutable-{status.value}")
        )
    assert digest == "a" * 64


def test_terminal_forecast_run_trigger_definition_is_revalidated() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 15")
        connection.exec_driver_sql("DROP TRIGGER trg_forecast_runs_terminal_no_update")
        connection.exec_driver_sql(
            "CREATE TRIGGER trg_forecast_runs_terminal_no_update "
            "BEFORE UPDATE ON forecast_runs BEGIN SELECT 1; END"
        )

    with pytest.raises(SchemaMigrationError, match="unexpected definition"):
        create_schema(engine)


def test_stale_session_cannot_append_to_a_terminal_run_graph(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'terminal-race.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    timestamp = utc_now()
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="terminal-race-run",
            requested_market="KXTERMINALRACE",
            config_hash="a" * 64,
            started_at=timestamp,
            execution_mode=RunExecutionMode.SMOKE,
        )

    stale_session = factory()
    try:
        cached = stale_session.get(ForecastRunRow, "terminal-race-run")
        assert cached is not None
        assert cached.status == RunStatus.RUNNING.value
        with session_scope(factory) as terminal_session:
            ForecastRunRepository(terminal_session).mark_failed(
                run_id="terminal-race-run",
                failed_at=timestamp + timedelta(seconds=1),
                error_type="ExpectedFailure",
                error_message="terminalized by a competing session",
            )

        call = LLMCallRecord(
            sequence=1,
            prompt_name="race",
            prompt_version="1",
            provider="vertex-gemini",
            model="gemini-3.6-flash",
            input_hash="b" * 64,
            output_hash="c" * 64,
            latency_ms=1,
            retry_count=0,
            provider_request_count=1,
            status="completed",
        )
        with pytest.raises(DatabaseError, match="terminal forecast runs are immutable"):
            ForecastRunRepository(stale_session).save_llm_calls(
                run_id="terminal-race-run",
                calls=(call,),
            )
        stale_session.rollback()
    finally:
        stale_session.close()

    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(LLMCallRow)) == 0
    engine.dispose()


@pytest.mark.parametrize(
    "statement",
    (
        "UPDATE llm_calls SET latency_ms = latency_ms WHERE run_id = 'sealed-child-run'",
        "DELETE FROM llm_calls WHERE run_id = 'sealed-child-run'",
    ),
)
def test_terminal_run_graph_rejects_child_mutation(statement: str) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    timestamp = utc_now()
    factory = create_session_factory(engine)
    call = LLMCallRecord(
        sequence=1,
        prompt_name="sealed",
        prompt_version="1",
        provider="vertex-gemini",
        model="gemini-3.6-flash",
        input_hash="d" * 64,
        output_hash="e" * 64,
        latency_ms=1,
        retry_count=0,
        provider_request_count=1,
        status="completed",
    )
    with session_scope(factory) as session:
        repository = ForecastRunRepository(session)
        repository.start_run(
            run_id="sealed-child-run",
            requested_market="KXSEALED",
            config_hash="a" * 64,
            started_at=timestamp,
            execution_mode=RunExecutionMode.SMOKE,
        )
        repository.save_llm_calls(run_id="sealed-child-run", calls=(call,))
    with session_scope(factory) as session:
        ForecastRunRepository(session).mark_failed(
            run_id="sealed-child-run",
            failed_at=timestamp + timedelta(seconds=1),
            error_type="ExpectedFailure",
            error_message="seal child graph",
        )

    with (
        engine.begin() as connection,
        pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
    ):
        connection.exec_driver_sql(statement)


async def test_repository_persists_real_stage_and_llm_provenance() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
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
    llm_call = LLMCallRecord(
        sequence=1,
        prompt_name="forecast",
        prompt_version="v1",
        provider="test-provider",
        model="test-model",
        input_hash="a" * 64,
        output_hash="b" * 64,
        latency_ms=25,
        token_input=10,
        token_output=4,
        retry_count=1,
        provider_request_count=2,
        status="completed",
        raw_artifact_hash="c" * 64,
    )
    result = result.model_copy(update={"llm_calls": (llm_call,)})

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id="provenance-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    terminal_events = {
        event.stage_name: event for event in result.stage_events if event.status != "started"
    }
    with session_scope(factory) as session:
        stages = session.scalars(
            select(RunStageRow).where(RunStageRow.run_id == "provenance-run")
        ).all()
        stored_call = session.get(LLMCallRow, ("provenance-run", 1))

    assert {stage.name for stage in stages} == set(terminal_events)
    assert all(stage.started_at == terminal_events[stage.name].started_at for stage in stages)
    for stage in stages:
        completed_at = terminal_events[stage.name].completed_at
        assert completed_at is not None
        assert stage.completed_at == completed_at
    assert stored_call is not None
    assert stored_call.input_tokens == 10
    assert stored_call.output_tokens == 4
    assert stored_call.retry_count == 1
    assert stored_call.provider_request_count == 2
    assert stored_call.raw_artifact_hash == "c" * 64


async def test_inspection_repository_returns_ordered_truth_ledger(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    tool_spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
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
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store),
            tool_executor=ToolExecutor(
                registry=ToolRegistry((tool_spec,)),
                tools=(SyntheticResearchTool(tool_spec),),
                cache=LocalToolCache(
                    root=tmp_path / "tool-cache",
                    blob_store=blob_store,
                ),
            ),
        ),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")
    result = result.model_copy(
        update={
            "llm_calls": (
                LLMCallRecord(
                    sequence=1,
                    prompt_name="forecast",
                    prompt_version="v1",
                    provider="test-provider",
                    model="test-model",
                    input_hash="a" * 64,
                    output_hash="b" * 64,
                    latency_ms=25,
                    status="completed",
                ),
            )
        }
    )
    run_id = "inspection-run"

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
        run_repository = ForecastRunRepository(session, blob_store)
        run_repository.start_run(
            run_id=run_id,
            requested_market=result.question.market_ticker,
            config_hash=config_hash,
            started_at=min(event.started_at for event in result.stage_events),
            execution_mode=result.execution_mode,
        )
        session.add(
            ResearchTaskRow(
                run_id=run_id,
                id="failed-task",
                question="Unreachable source",
                tool_policy={},
                status="failed",
                result_artifact_hash=None,
            )
        )
        session.add(
            ToolCallRow(
                id="failed-tool-call",
                run_id=run_id,
                tool_id="web_search",
                phase="blind",
                input_hash="c" * 64,
                output_hash=None,
                error="timeout",
                latency_ms=100,
            )
        )
        session.flush()
        run_repository.save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
        last_stage_at = max(
            event.completed_at for event in result.stage_events if event.completed_at is not None
        )
        fetched_at = last_stage_at + timedelta(days=2)
        outcome_payload: dict[str, JsonValue] = {
            "market": {
                "ticker": "KXABC-26DEC31-T1",
                "status": "finalized",
                "result": "no",
                "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
            }
        }
        artifact_hash = blob_store.put_json(outcome_payload)
        OperationRepository(session).submit(
            operation_id="inspection-outcome-sync",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="inspection-outcome-sync",
            request={"limit": 1},
        )
        ArtifactRepository(session, blob_store).register_blob(
            artifact_hash,
            content_type="application/json",
            created_at=fetched_at,
        )
        outcomes = OutcomeRepository(session, blob_store)
        observation = outcomes.append_observation(
            OutcomeObservationInput(
                observation_id="inspection-outcome-observation",
                operation_id="inspection-outcome-sync",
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
        outcomes.accept_outcome(
            observation.observation_id,
            market_ticker="KXABC-26DEC31-T1",
            accepted_at=fetched_at,
        )
        EvaluationRepository(session).evaluate_run(
            run_id,
            evaluated_at=fetched_at,
        )

    with session_scope(factory) as session:
        repository = InspectionRepository(session)
        detail = repository.get_run_detail(run_id)
        summaries = repository.list_runs()
        market_summaries = repository.list_market_runs("KXABC-26DEC31-T1")

    assert detail is not None
    forecasts = cast(list[dict[str, JsonValue]], detail["forecasts"])
    evidence = cast(list[dict[str, JsonValue]], detail["evidence_claims"])
    tool_calls = cast(list[dict[str, JsonValue]], detail["tool_calls"])
    llm_calls = cast(list[dict[str, JsonValue]], detail["llm_calls"])
    policy_decisions = cast(list[dict[str, JsonValue]], detail["policy_decisions"])
    market_reveals = cast(list[dict[str, JsonValue]], detail["market_reveals"])
    outcome = cast(dict[str, JsonValue], detail["outcome"])
    counts = cast(dict[str, JsonValue], detail["counts"])

    assert len(market_reveals) == 1
    assert len(forecasts) == 18
    assert [(row["phase"], row["id"]) for row in forecasts] == sorted(
        (row["phase"], row["id"]) for row in forecasts
    )
    assert evidence
    assert all(isinstance(row["source"], dict) for row in evidence)
    assert all(isinstance(row["fetch"], dict) for row in evidence)
    assert [(row["extracted_at"], row["id"]) for row in evidence] == sorted(
        (row["extracted_at"], row["id"]) for row in evidence
    )
    assert [(row["phase"], row["tool_id"], row["id"]) for row in tool_calls] == sorted(
        (row["phase"], row["tool_id"], row["id"]) for row in tool_calls
    )
    assert [row["sequence"] for row in llm_calls] == [1]
    assert [
        (row["decided_at"], row["source"], row["policy_id"], row["id"]) for row in policy_decisions
    ] == sorted(
        (row["decided_at"], row["source"], row["policy_id"], row["id"]) for row in policy_decisions
    )
    assert outcome["outcome"] is False
    assert counts["research_failures"] == 1
    assert counts["tool_failures"] == 1

    summary = summaries[0]
    assert summary["raw_blind_probability"] == result.raw_aggregation.probability
    assert summary["final_probability"] == result.final_aggregation.probability
    assert summary["research_failure_count"] == 1
    assert summary["research_task_count"] == len(result.research_plan.tasks) + 1
    assert summary["evidence_claim_count"] == len(result.evidence.claims)
    assert summary["tool_call_count"] == len(result.tool_results) + 1
    assert summary["tool_failure_count"] == 1
    assert summary["outcome_available"] is True
    assert summary["outcome"] is False
    assert summary["evaluation_available"] is True
    assert summary["evaluation_count"] == 21
    edge_audit = cast(dict[str, JsonValue], result.recommendation.diagnostics["edge_audit"])
    assert summary["recommendation_rejection_reason"] == edge_audit.get("primary_rejection_reason")
    assert [row["id"] for row in market_summaries] == [run_id]


def test_repository_records_failed_run_lifecycle() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    started_at = utc_now()
    failed_at = utc_now()
    failed_stage = StageTelemetryEvent(
        stage_name="market_ingestion",
        market_ticker="KXABC-26DEC31-T1",
        status="failed",
        started_at=started_at,
        completed_at=failed_at,
        duration_ms=7,
        error_type="RuntimeError",
        error_message="upstream unavailable",
    )
    failed_call = LLMCallRecord(
        sequence=1,
        prompt_name="compile",
        prompt_version="v1",
        provider="test-provider",
        model="test-model",
        input_hash="a" * 64,
        latency_ms=5,
        status="failed",
        error_type="TimeoutError",
        error_message="request timed out",
    )

    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id="failed-run",
            requested_market="KXABC-26DEC31-T1",
            config_hash="d" * 64,
            started_at=started_at,
        )

    with session_scope(factory) as session:
        running = session.get(ForecastRunRow, "failed-run")
        assert running is not None
        assert running.status == "running"
        assert running.market_ticker is None

    with session_scope(factory) as session:
        ForecastRunRepository(session).mark_failed(
            run_id="failed-run",
            failed_at=failed_at,
            error_type="RuntimeError",
            error_message="upstream unavailable",
            stage_events=(failed_stage,),
            llm_calls=(failed_call,),
        )

    with session_scope(factory) as session:
        failed = session.get(ForecastRunRow, "failed-run")
        stage = session.scalar(select(RunStageRow).where(RunStageRow.run_id == "failed-run"))
        call = session.get(LLMCallRow, ("failed-run", 1))

    assert failed is not None
    assert failed.status == "failed"
    assert failed.error_type == "RuntimeError"
    assert failed.error_message == "upstream unavailable"
    assert stage is not None
    assert stage.status == "failed"
    assert stage.duration_ms == 7
    assert call is not None
    assert call.status == "failed"
    assert call.output_hash is None


async def test_repository_persists_duplicate_market_ingestions_in_one_transaction(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    raw_market: dict[str, JsonValue] = {
        "ticker": "KXABC-26DEC31-T1",
        "title": "Will the event happen?",
        "rules_primary": "Resolves Yes if the event happens.",
        "settlement_sources": "Official source",
        "yes_bid": 40,
        "yes_ask": 45,
        "no_ask": 58,
    }
    ingestion_service = MarketIngestionService(blob_store=blob_store)
    first_ingestion = ingestion_service.ingest_payload(raw_market=raw_market)
    second_ingestion = ingestion_service.ingest_payload(raw_market=raw_market)
    result = await OracleWorkflow(
        market_client=StaticMarketClient(first_ingestion.market),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    with session_scope(factory) as session:
        snapshot_repository = MarketSnapshotRepository(session, blob_store)
        snapshot_repository.save_ingestion(first_ingestion)
        snapshot_repository.save_ingestion(second_ingestion)
        ForecastRunRepository(session).save_result(
            run_id="test-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        markets = session.scalars(select(MarketRow)).all()
        snapshots = session.scalars(select(MarketSnapshotRow)).all()
        recommendations = session.scalars(select(RecommendationRow)).all()

    assert len(markets) == 1
    assert len(snapshots) == 2
    assert len(recommendations) == 1


def test_config_snapshot_repository_persists_payload() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    payload: dict[str, JsonValue] = {
        "database": {"url": "<redacted>"},
        "llm": {"provider": "gemini", "model": "gemini-3.6-flash"},
    }

    with session_scope(factory) as session:
        digest = ConfigSnapshotRepository(session).save(payload)

    with session_scope(factory) as session:
        row = session.get(ConfigSnapshotRow, digest)

    assert digest == build_config_hash(payload)
    assert row is not None
    assert row.payload == payload


def test_config_snapshot_repository_rejects_tampered_provenance() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    payload: dict[str, JsonValue] = {"provider": "vertex"}

    with session_scope(factory) as session:
        digest = ConfigSnapshotRepository(session).save(payload)
        session.flush()
        row = session.get(ConfigSnapshotRow, digest)
        assert row is not None
        row.payload = {"provider": "substituted"}
        ForecastRunRepository(session).start_run(
            run_id="tampered-config-run",
            requested_market="KXCONFIG",
            config_hash=digest,
            started_at=utc_now(),
            execution_mode=RunExecutionMode.SMOKE,
        )

        with pytest.raises(ValueError, match="stored integrity"):
            ConfigSnapshotRepository(session).save(payload)
        with pytest.raises(ValueError, match="stored integrity"):
            ConfigSnapshotRepository(session).get(digest)
        with pytest.raises(ValueError, match="stored integrity"):
            InspectionRepository(session).get_run_detail("tampered-config-run")


async def test_repository_persists_tool_results(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    tool_spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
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
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store),
            tool_executor=ToolExecutor(
                registry=ToolRegistry((tool_spec,)),
                tools=(SyntheticResearchTool(tool_spec),),
                cache=LocalToolCache(
                    root=tmp_path / "tool-cache",
                    blob_store=blob_store,
                ),
            ),
        ),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    assert len(result.tool_results) == 4
    assert all(not tool_result.cached for tool_result in result.tool_results)

    with session_scope(factory) as session:
        ForecastRunRepository(session, blob_store).save_result(
            run_id="test-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        tool_calls = session.scalars(select(ToolCallRow)).all()
        cache_entries = session.scalars(select(CacheEntryRow)).all()

    assert len(tool_calls) == 4
    assert len(cache_entries) == 4
    assert {tool_call.tool_id for tool_call in tool_calls} == {"web_search"}
    assert all(cache_entry.visibility_phase == "blind" for cache_entry in cache_entries)


def test_failed_tool_payload_is_a_durable_integrity_checked_blob(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    tool_result = ToolExecutionResult(
        request=ToolRequest(
            request_id="failed-firecrawl",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="current evidence",
        ),
        visibility=VisibilityPhase.BLIND,
        cache_key="tool-cache-key",
        cached=False,
        succeeded=False,
        error="FirecrawlResponseError: provider response rejected after receipt",
        latency_ms=7,
        artifact_hash=None,
        payload=ToolResultPayload(
            raw_output={
                "provider": "firecrawl",
                "operation": "search",
                "credits_used": 2,
                "estimated_credits": 2,
                "credit_cost_kind": "reported",
            }
        ),
    )
    checkpoint = ForecastRunCheckpoint(
        execution_mode=RunExecutionMode.LIVE,
        tool_results=(tool_result,),
    )
    with session_scope(factory) as session:
        repository = ForecastRunRepository(session, blob_store)
        repository.start_run(
            run_id="failed-tool-run",
            requested_market="KXABC-26DEC31-T1",
            config_hash="a" * 64,
            started_at=utc_now(),
            execution_mode=RunExecutionMode.LIVE,
        )
        repository.mark_failed(
            run_id="failed-tool-run",
            failed_at=utc_now(),
            error_type="ResearchFailure",
            error_message="research failed",
            checkpoint=checkpoint,
        )

    with session_scope(factory) as session:
        row = session.scalar(select(ToolCallRow))
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert row is not None
    assert not row.cached
    assert not row.succeeded
    assert row.output_hash is not None
    assert blob_store.get_json(row.output_hash) == tool_result.payload.model_dump(mode="json")
    assert {artifact.sha256 for artifact in artifacts} == {row.output_hash}

    blob_path = blob_store.root / row.output_hash[:2] / row.output_hash[2:4] / row.output_hash
    blob_path.write_text("tampered", encoding="utf-8")
    with pytest.raises(BlobIntegrityError, match="content integrity"):
        blob_store.get_json(row.output_hash)


class RefreshingMarketClient(StaticMarketClient):
    async def refresh_market_for_recommendation(self, ticker: str) -> MarketReveal:
        quoted_at = utc_now()
        return MarketReveal(
            market_ticker=ticker,
            revealed_at=quoted_at,
            quoted_at=quoted_at,
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.09,
            yes_ask=0.1,
            no_bid=0.89,
            no_ask=0.9,
            yes_bid_quantity=100.0,
            yes_ask_quantity=100.0,
            no_bid_quantity=100.0,
            no_ask_quantity=100.0,
            fee_per_contract=0.99,
        )


def test_migration_28_aligns_forecast_job_defaults_with_a_fresh_build(tmp_path: Path) -> None:
    # Versions 24 and 27 wrote DEFAULT 0 where a fresh build writes DEFAULT '0', so
    # custody saw a definition mismatch on every upgraded store and refused backups.
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'upgraded.sqlite3'}")
    create_schema(engine)
    with engine.connect() as connection:
        fresh = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='forecast_jobs'"
        ).scalar_one()
    legacy = fresh.replace("DEFAULT '0'", "DEFAULT 0")
    assert legacy != fresh
    raw = engine.raw_connection()
    try:
        raw.execute("PRAGMA foreign_keys=OFF")
        raw.execute("PRAGMA legacy_alter_table=ON")
        raw.execute("ALTER TABLE forecast_jobs RENAME TO forecast_jobs_fresh")
        raw.execute(legacy)
        raw.execute("DROP TABLE forecast_jobs_fresh")
        # A store upgraded to 28 by a v27 build has none of the later migrations either.
        raw.execute("DELETE FROM schema_migrations WHERE version >= 28")
        raw.commit()
    finally:
        raw.close()

    create_schema(engine)

    with engine.connect() as connection:
        repaired = connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='forecast_jobs'"
        ).scalar_one()
        version = connection.exec_driver_sql("SELECT MAX(version) FROM schema_migrations")
        assert version.scalar_one() == MIGRATIONS[-1].version
    assert repaired == fresh


def test_migration_30_upgrades_a_version_29_store_that_audits_clean(tmp_path: Path) -> None:
    fresh = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'fresh.sqlite3'}")
    create_schema(fresh)
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'upgraded.sqlite3'}")
    create_schema(engine)
    raw = engine.raw_connection()
    try:
        # Roll the store back to version 29: no maker or later tables, triggers or history.
        for table in (
            "favorite_scan_signals",
            "maker_fill_sources",
            "maker_quotes",
            "market_trade_prints",
        ):
            for operation in ("update", "delete"):
                raw.execute(f"DROP TRIGGER trg_{table}_no_{operation}")
            raw.execute(f"DROP TABLE {table}")
        raw.execute("DELETE FROM schema_migrations WHERE version >= 30")
        raw.commit()
    finally:
        raw.close()
    with engine.connect() as connection:
        assert current_schema_version(connection) == 29

    create_schema(engine)

    for store_engine, name in ((fresh, "fresh"), (engine, "upgraded")):
        audit = audit_store(
            store_engine,
            BlobStore(tmp_path / f"{name}-blobs"),
            integrity_adapters=(provider_journal_integrity_adapter(),),
        )
        assert audit.schema_version == MIGRATIONS[-1].version
        assert [finding.code for finding in audit.findings] == []


def test_migration_31_upgrades_a_version_30_store_that_audits_clean(tmp_path: Path) -> None:
    fresh = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'fresh.sqlite3'}")
    create_schema(fresh)
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'upgraded.sqlite3'}")
    create_schema(engine)
    raw = engine.raw_connection()
    try:
        # Roll the store back to version 30: no favorite scan signals, later tables or history.
        for table in ("favorite_scan_signals", "forecast_markout_attempts"):
            for operation in ("update", "delete"):
                raw.execute(f"DROP TRIGGER trg_{table}_no_{operation}")
            raw.execute(f"DROP TABLE {table}")
        raw.execute("DELETE FROM schema_migrations WHERE version >= 31")
        raw.commit()
    finally:
        raw.close()
    with engine.connect() as connection:
        assert current_schema_version(connection) == 30

    create_schema(engine)

    favorite_ddl = (
        "SELECT sql FROM sqlite_master WHERE name LIKE '%favorite_scan_signals%' ORDER BY name"
    )
    with engine.connect() as connection:
        upgraded = connection.exec_driver_sql(favorite_ddl).scalars().all()
    with fresh.connect() as connection:
        built = connection.exec_driver_sql(favorite_ddl).scalars().all()
    assert upgraded == built and len(built) >= 3
    for store_engine, name in ((fresh, "fresh"), (engine, "upgraded")):
        audit = audit_store(
            store_engine,
            BlobStore(tmp_path / f"{name}-blobs"),
            integrity_adapters=(provider_journal_integrity_adapter(),),
        )
        assert audit.schema_version == MIGRATIONS[-1].version
        assert [finding.code for finding in audit.findings] == []


def test_migration_32_upgrades_a_version_31_store_that_audits_clean(tmp_path: Path) -> None:
    fresh = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'fresh.sqlite3'}")
    create_schema(fresh)
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'upgraded.sqlite3'}")
    create_schema(engine)
    raw = engine.raw_connection()
    try:
        # Roll the store back to version 31: no markout attempts, triggers or history row.
        for operation in ("update", "delete"):
            raw.execute(f"DROP TRIGGER trg_forecast_markout_attempts_no_{operation}")
        raw.execute("DROP TABLE forecast_markout_attempts")
        raw.execute("DELETE FROM schema_migrations WHERE version = 32")
        raw.commit()
    finally:
        raw.close()
    with engine.connect() as connection:
        assert current_schema_version(connection) == 31

    create_schema(engine)

    attempt_ddl = (
        "SELECT sql FROM sqlite_master WHERE name LIKE '%forecast_markout_attempts%' ORDER BY name"
    )
    with engine.connect() as connection:
        upgraded = connection.exec_driver_sql(attempt_ddl).scalars().all()
    with fresh.connect() as connection:
        built = connection.exec_driver_sql(attempt_ddl).scalars().all()
    assert upgraded == built and len(built) >= 3
    for store_engine, name in ((fresh, "fresh"), (engine, "upgraded")):
        audit = audit_store(
            store_engine,
            BlobStore(tmp_path / f"{name}-blobs"),
            integrity_adapters=(provider_journal_integrity_adapter(),),
        )
        assert audit.schema_version == 32
        assert [finding.code for finding in audit.findings] == []
