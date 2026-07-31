from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import create_engine, func, inspect, select, text

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RecommendationAction
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.llm.provider import LLMCallRecord
from oracle.market.ingestion import MarketIngestionService
from oracle.market.schemas import KalshiMarket, MarketStatus, PriceSnapshot
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import SchemaMigrationError
from oracle.persistence.models import (
    AggregationRow,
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
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec


def test_create_db_engine_creates_sqlite_parent_directory(tmp_path: Path) -> None:
    db_path = tmp_path / "nested" / "oracle.sqlite3"

    engine = create_db_engine(f"sqlite+pysqlite:///{db_path}")
    create_schema(engine)
    engine.dispose()

    assert db_path.exists()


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
    ]
    assert [row.version for row in first] == list(range(1, len(first) + 1))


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
        connection.exec_driver_sql("CREATE TABLE forecast_runs (id VARCHAR(64) PRIMARY KEY)")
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
        connection.exec_driver_sql("CREATE TABLE forecast_runs (id VARCHAR(64) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE evidence_claims ("
            "run_id VARCHAR(64) NOT NULL, id VARCHAR(64) NOT NULL, text TEXT NOT NULL, "
            "PRIMARY KEY (run_id, id))"
        )
        connection.exec_driver_sql(
            "INSERT INTO evidence_claims VALUES ('run-1', 'claim-1', 'legacy claim')"
        )
        connection.exec_driver_sql("CREATE TABLE operations (id VARCHAR(64) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )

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
            "INSERT INTO operations ("
            "id, kind, status, idempotency_key, request_hash, request_payload, created_at"
            ") VALUES ("
            "'legacy-operation', 'forecast', 'failed', 'legacy-key', 'legacy-hash', "
            "'{\"market\":\"KXLEGACY\"}', '2026-01-01')"
        )
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )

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
    assert production.decided_at == result.decision_market_reveal.revealed_at.replace(tzinfo=None)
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
    assert all(
        stage.started_at == terminal_events[stage.name].started_at.replace(tzinfo=None)
        for stage in stages
    )
    for stage in stages:
        completed_at = terminal_events[stage.name].completed_at
        assert completed_at is not None
        assert stage.completed_at == completed_at.replace(tzinfo=None)
    assert stored_call is not None
    assert stored_call.input_tokens == 10
    assert stored_call.output_tokens == 4
    assert stored_call.retry_count == 1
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
                tools=(BootstrapResearchTool(tool_spec),),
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
        ForecastRunRepository(session, blob_store).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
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
        last_stage_at = max(
            event.completed_at for event in result.stage_events if event.completed_at is not None
        )
        fetched_at = last_stage_at + timedelta(days=2)
        outcome_payload: dict[str, JsonValue] = {
            "market": {
                "ticker": "KXABC-26DEC31-T1",
                "status": "finalized",
                "result": "no",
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
        outcomes = OutcomeRepository(session)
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
                tools=(BootstrapResearchTool(tool_spec),),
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
