from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.exc import DatabaseError

from oracle.core.types import JsonValue
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.forecasting.triage import RuleRiskFlag, TriageDraft, TriageRejectedError
from oracle.forecasting.triage_engine import StructuredLLMTriageEngine
from oracle.llm.prompts import PromptRegistry
from oracle.orchestration.workflow import OracleWorkflow, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.models import ForecastMarkoutRow, ForecastTriageRow
from oracle.persistence.repositories import ConfigSnapshotRepository, ForecastRunRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.source_cache import SourceCache
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine
from tests.test_triage import _SKIP, _TriageClient
from tests.test_workflow import _market_client

_NEW_TABLES = (
    "forecast_triage_results",
    "forecast_job_selections",
    "forecast_job_rule_risks",
    "position_rule_risks",
    "forecast_markouts",
    "decision_recent_moves",
)
_FLAG_ONLY = TriageDraft(
    worth_forecasting=True,
    rule_risk_flags=(RuleRiskFlag.TITLE_RULE_MISMATCH,),
    reason="The title names a different date than the rules.",
)


def _store(tmp_path: Path) -> tuple[Engine, BlobStore]:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}")
    create_schema(engine)
    return engine, BlobStore(tmp_path / "blobs")


def _audit(engine: Engine, blobs: BlobStore) -> None:
    audit = audit_store(engine, blobs, integrity_adapters=(provider_journal_integrity_adapter(),))
    assert audit.ok, audit.findings
    assert audit.error_count == 0
    assert audit.warning_count == 0
    assert audit.schema_version == MIGRATIONS[-1].version


def _workflow(draft: TriageDraft, blobs: BlobStore | None = None) -> OracleWorkflow:
    return OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blobs) if blobs is not None else None
        ),
        forecasting_engine=DeterministicForecastingEngine(),
        profile=ForecastProfile.preset(ForecastStagePreset.LEAN),
        triage_engine=StructuredLLMTriageEngine(
            client=_TriageClient(draft), prompts=PromptRegistry.from_dir(Path("prompts"))
        ),
    )


def _config_hash(engine: Engine, agent_ids: list[str]) -> str:
    snapshot: dict[str, JsonValue] = {
        "run_manifest": {
            "version": 2,
            "execution_mode": RunExecutionMode.UNSPECIFIED.value,
            "agent_roster": {"agents": [{"agent_id": agent} for agent in agent_ids]},
        }
    }
    with session_scope(create_session_factory(engine)) as session:
        return ConfigSnapshotRepository(session).save(snapshot)


async def test_a_lean_triaged_run_and_its_markouts_pass_custody(tmp_path: Path) -> None:
    engine, blobs = _store(tmp_path)
    result = await _workflow(_FLAG_ONLY, blobs).run("KXABC-26DEC31-T1")
    config_hash = _config_hash(engine, [forecast.agent_id for forecast in result.blind_forecasts])
    factory = create_session_factory(engine)
    revealed = result.market_reveal.revealed_at
    with session_scope(factory) as session:
        ForecastRunRepository(session, blobs).save_result(
            run_id="run-lean", config_hash=config_hash, result=result
        )
        session.add(
            ForecastMarkoutRow(
                id="markout-1",
                run_id="run-lean",
                horizon="post_1h",
                target_at=revealed + timedelta(hours=1),
                observed_at=revealed + timedelta(hours=2),
                mid_units=4_350,
                source="quote_mid",
            )
        )

    with session_scope(factory) as session:
        triage = session.get(ForecastTriageRow, "run-lean")
        assert triage is not None
        assert triage.worth_forecasting
        assert triage.rule_risk_flags == ["title_rule_mismatch"]
    _audit(engine, blobs)
    with engine.begin() as connection, pytest.raises(DatabaseError, match="append-only"):
        connection.execute(
            text("UPDATE forecast_markouts SET mid_units = 1 WHERE id = 'markout-1'")
        )
    engine.dispose()


async def test_a_triage_skip_is_persisted_on_the_failed_run(tmp_path: Path) -> None:
    engine, blobs = _store(tmp_path)
    workflow = _workflow(_SKIP)
    with pytest.raises(TriageRejectedError) as raised:
        await workflow.run("KXABC-26DEC31-T1")
    config_hash = _config_hash(engine, ["base_rate"])
    factory = create_session_factory(engine)
    started = datetime(2026, 10, 22, 12, tzinfo=UTC)
    with session_scope(factory) as session:
        repository = ForecastRunRepository(session)
        repository.start_run(
            run_id="run-skip",
            requested_market="KXABC-26DEC31-T1",
            config_hash=config_hash,
            started_at=started,
            execution_mode=RunExecutionMode.UNSPECIFIED,
        )
        repository.mark_failed(
            run_id="run-skip",
            failed_at=started + timedelta(seconds=5),
            error_type=type(raised.value).__name__,
            error_message=str(raised.value),
            stage_events=workflow.stage_events,
            checkpoint=workflow.checkpoint,
        )

    with session_scope(factory) as session:
        triage = session.get(ForecastTriageRow, "run-skip")
        assert triage is not None and not triage.worth_forecasting
    _audit(engine, blobs)
    engine.dispose()


def test_a_store_upgraded_from_version_28_passes_custody(tmp_path: Path) -> None:
    engine, blobs = _store(tmp_path)
    with engine.begin() as connection:
        for table in _NEW_TABLES:
            for operation in ("update", "delete"):
                connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS trg_{table}_no_{operation}")
            connection.exec_driver_sql(f"DROP TABLE {table}")
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 29")
        assert current_schema_version(connection) == 28

    create_schema(engine)

    with engine.connect() as connection:
        assert current_schema_version(connection) == MIGRATIONS[-1].version
        tables = {
            str(name)
            for (name,) in connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
    assert set(_NEW_TABLES) <= tables
    _audit(engine, blobs)
    engine.dispose()
