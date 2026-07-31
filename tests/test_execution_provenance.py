from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import TypeVar, cast

import pytest
from pydantic import BaseModel
from sqlalchemy import create_engine, inspect, select

import oracle.persistence.manifest as manifest_module
from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
    load_settings,
)
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.evaluation.backtest import BacktestInputRecord, DeterministicPipelineReplayRunner
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.drafts import CritiqueDraft, ForecastDraft
from oracle.forecasting.llm_engine import StructuredLLMForecastingEngine
from oracle.forecasting.schemas import (
    AgentRole,
    AgentSpec,
    Critique,
    ForecastEstimate,
    GenerationMode,
)
from oracle.llm.gemini import ADCCredentialBinding
from oracle.llm.prompts import PromptRegistry
from oracle.llm.provider import LLMCallRecord
from oracle.market.schemas import ForecastQuestion, KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import (
    build_run_config_snapshot,
    check_implementation_identity,
)
from oracle.persistence.models import (
    AgentRunRow,
    Base,
    CritiqueRow,
    EvidenceClaimRow,
    ForecastRow,
    ForecastRunRow,
    LLMCallRow,
    ResearchTaskRow,
    RunStageRow,
)
from oracle.persistence.repositories import ForecastRunRepository, build_config_hash
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.runtime_inputs import capture_runtime_inputs

T = TypeVar("T", bound=BaseModel)


def test_provenance_migration_removes_legacy_guesses() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, "
            "name VARCHAR(128) NOT NULL UNIQUE, applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations VALUES "
            "(1, 'initial_runtime_schema', '2026-01-01'), "
            "(2, 'market_reveal_purpose', '2026-01-01'), "
            "(3, 'durable_operations_and_research_coverage', '2026-01-01')"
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
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, error TEXT)"
        )
        Base.metadata.tables["operations"].create(connection)
        connection.exec_driver_sql("CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE outcomes (market_ticker VARCHAR(128) PRIMARY KEY, "
            "resolved_at DATETIME NOT NULL, outcome INTEGER NOT NULL, "
            "settlement_payload JSON NOT NULL)"
        )
        connection.exec_driver_sql("INSERT INTO agents VALUES ('base_rate', 'deterministic-v1')")
        connection.exec_driver_sql(
            "INSERT INTO agent_runs VALUES ('run-1', 'agent-run-1', 'deterministic', 0)"
        )

    create_schema(engine)

    with engine.connect() as connection:
        agent_run = connection.exec_driver_sql(
            "SELECT generation_mode, model, latency_ms FROM agent_runs"
        ).one()
        agent_version = connection.exec_driver_sql(
            "SELECT version FROM agents WHERE id = 'base_rate'"
        ).scalar_one()
        migration = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 4"
        ).scalar_one()
        columns = {column["name"] for column in inspect(connection).get_columns("llm_calls")}

    assert tuple(agent_run) == ("unknown", None, None)
    assert agent_version == "unknown"
    assert migration == "truthful_execution_provenance"
    assert "metadata_json" in columns


async def test_llm_forecasts_and_critiques_link_exact_calls_in_smoke_mode() -> None:
    client = TracingForecastClient()
    result = await OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=StructuredLLMForecastingEngine(
            client=client,
            prompts=PromptRegistry.from_dir(Path("prompts")),
            agents=(
                AgentSpec(
                    agent_id="base_rate",
                    name="Base-rate forecaster",
                    role=AgentRole.BASE_RATE,
                ),
            ),
        ),
        llm_trace_provider=client,
        execution_mode=RunExecutionMode.SMOKE,
    ).run("KXABC-26DEC31-T1")

    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id="live-provenance",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "live-provenance")
        agent_runs = session.scalars(
            select(AgentRunRow).order_by(AgentRunRow.llm_call_sequence)
        ).all()
        critique = session.scalars(select(CritiqueRow)).one()
        calls = session.scalars(select(LLMCallRow).order_by(LLMCallRow.sequence)).all()

    assert run is not None
    assert run.execution_mode == RunExecutionMode.SMOKE.value
    assert [row.llm_call_sequence for row in agent_runs] == [1, 3, 4]
    assert all(row.generation_mode == GenerationMode.LLM.value for row in agent_runs)
    assert all(row.model == "gemini-test" for row in agent_runs)
    assert all(row.latency_ms == 17 for row in agent_runs)
    assert all(row.agent_spec_hash for row in agent_runs)
    assert critique.generation_mode == GenerationMode.LLM.value
    assert critique.llm_call_sequence == 2
    assert [call.metadata_json for call in calls] == [
        record.metadata for record in client.llm_call_records
    ]
    calls_by_sequence = {call.sequence: call for call in calls}
    assert all(
        row.input_hash == calls_by_sequence[cast(int, row.llm_call_sequence)].input_hash
        for row in agent_runs
    )


async def test_deterministic_checkpoint_survives_later_stage_failure() -> None:
    workflow = OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=FailAfterBlindForecastingEngine(),
        execution_mode=RunExecutionMode.SMOKE,
    )
    with pytest.raises(RuntimeError, match="critique stage failed"):
        await workflow.run("KXABC-26DEC31-T1")

    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = ForecastRunRepository(session)
        repository.start_run(
            run_id="failed-checkpoint",
            requested_market="KXABC-26DEC31-T1",
            config_hash=sha256_json({"test": True}),
            started_at=workflow.stage_events[0].started_at,
            execution_mode=RunExecutionMode.SMOKE,
        )
        repository.mark_failed(
            run_id="failed-checkpoint",
            failed_at=workflow.stage_events[-1].completed_at
            or workflow.stage_events[-1].started_at,
            error_type="RuntimeError",
            error_message="critique stage failed",
            stage_events=workflow.stage_events,
            checkpoint=workflow.checkpoint,
        )

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "failed-checkpoint")
        forecasts = session.scalars(select(ForecastRow)).all()
        agent_runs = session.scalars(select(AgentRunRow)).all()
        tasks = session.scalars(select(ResearchTaskRow)).all()
        claims = session.scalars(select(EvidenceClaimRow)).all()
        blind_stage = session.scalar(
            select(RunStageRow).where(RunStageRow.name == "blind_forecasting")
        )

    assert run is not None
    assert run.status == "failed"
    assert run.execution_mode == RunExecutionMode.SMOKE.value
    assert len(forecasts) == len(agent_runs) == 6
    assert all(row.generation_mode == GenerationMode.DETERMINISTIC.value for row in agent_runs)
    assert all(row.model == "deterministic" for row in agent_runs)
    assert all(row.latency_ms is None for row in agent_runs)
    assert tasks
    assert claims
    assert blind_stage is not None
    assert blind_stage.output_hash is not None


async def test_deterministic_replay_is_explicitly_labeled(tmp_path: Path) -> None:
    raw_market = json.loads(Path("tests/fixtures/kalshi_market.json").read_text(encoding="utf-8"))
    assert isinstance(raw_market, dict)
    result = await DeterministicPipelineReplayRunner().run(
        BacktestInputRecord(raw_market=raw_market),
        blob_store=BlobStore(tmp_path / "blobs"),
    )

    assert result.execution_mode is RunExecutionMode.REPLAY
    assert all(
        forecast.generation_mode is GenerationMode.DETERMINISTIC
        for forecast in result.blind_forecasts
    )


def test_default_implementation_identity_is_frozen_and_reports_drift(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    implementation = tmp_path / "oracle"
    implementation.mkdir()
    implementation_file = implementation / "pipeline.py"
    first_secret = "source-credential-before-restart"
    implementation_file.write_text(
        f'API_KEY = "{first_secret}"\n',
        encoding="utf-8",
    )
    frozen = manifest_module._capture_implementation_identity(implementation)
    monkeypatch.setattr(manifest_module, "_DEFAULT_IMPLEMENTATION_ROOT", implementation)
    monkeypatch.setattr(manifest_module, "_FROZEN_IMPLEMENTATION_IDENTITY", frozen)

    settings = load_settings()
    frozen_snapshot = build_run_config_snapshot(
        settings,
        execution_mode=RunExecutionMode.SMOKE,
    )
    frozen_run_manifest = cast(dict[str, JsonValue], frozen_snapshot["run_manifest"])
    frozen_manifest = cast(dict[str, JsonValue], frozen_run_manifest["implementation"])
    initial_check = check_implementation_identity()

    second_secret = "source-credential-after-edit"
    implementation_file.write_text(
        f'API_KEY = "{second_secret}"\n',
        encoding="utf-8",
    )
    unchanged_snapshot = build_run_config_snapshot(
        settings,
        execution_mode=RunExecutionMode.SMOKE,
    )
    unchanged_run_manifest = cast(
        dict[str, JsonValue],
        unchanged_snapshot["run_manifest"],
    )
    unchanged_manifest = cast(
        dict[str, JsonValue],
        unchanged_run_manifest["implementation"],
    )
    drift_check = check_implementation_identity()

    assert frozen_manifest == unchanged_manifest
    assert initial_check.matches_frozen_snapshot
    assert initial_check.frozen_source_hash == initial_check.current_source_hash
    assert not drift_check.matches_frozen_snapshot
    assert drift_check.frozen_source_hash == initial_check.frozen_source_hash
    assert drift_check.current_source_hash != drift_check.frozen_source_hash
    assert drift_check.frozen_python_file_count == 1
    assert drift_check.current_python_file_count == 1
    rendered = json.dumps(frozen_manifest, sort_keys=True) + repr(drift_check)
    assert first_secret not in rendered
    assert second_secret not in rendered
    assert "pipeline.py" not in rendered
    assert str(implementation) not in rendered


def test_run_manifest_hashes_executable_inputs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "provider-project-a")
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-credential")
    prompt_dir = tmp_path / "prompts"
    prompt_dir.mkdir()
    prompt = prompt_dir / "forecast.md"
    prompt.write_text(
        "---\nname: forecast\nversion: 1\n---\nFirst prompt.\n",
        encoding="utf-8",
    )
    roster = tmp_path / "agents.toml"
    roster.write_text(
        '[[agents]]\nid = "base_rate"\nname = "Base rate"\nrole = "base_rate"\nweight = 1.0\n',
        encoding="utf-8",
    )
    tools = tmp_path / "tools.toml"
    tools.write_text(
        "[[tools]]\n"
        'id = "search"\n'
        'domain = "general"\n'
        "blind_allowed = true\n"
        "market_visible_allowed = true\n"
        "cache_ttl_seconds = 0\n",
        encoding="utf-8",
    )
    implementation = tmp_path / "oracle"
    implementation.mkdir()
    implementation_file = implementation / "pipeline.py"
    implementation_file.write_text("PROVIDER_CALLS = 1\n", encoding="utf-8")
    settings = Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///private.sqlite3"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(registry_path=tools, cache_dir=tmp_path / "cache"),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://demo.kalshi.test/trade-api/v2",
        ),
        llm=LLMSettings(),
        forecasting=ForecastingSettings(agent_registry_path=roster),
    )

    def snapshot() -> dict[str, JsonValue]:
        inputs = capture_runtime_inputs(settings, prompt_dir=prompt_dir)
        binding = ADCCredentialBinding(
            gcloud_path=implementation_file,
            gcloud_content_hash="a" * 64,
            adc_locator_kind="environment",
            adc_path=implementation_file,
            adc_source_fingerprint="b" * 64,
            routing_environment=(),
            routing_environment_fingerprint="c" * 64,
            principal_fingerprint="d" * 64,
            initial_access_token="manifest-secret-token",
            initial_cache_seconds=3000.0,
        )
        return build_run_config_snapshot(
            settings,
            execution_mode=RunExecutionMode.LIVE,
            implementation_root=implementation,
            runtime_inputs=replace(
                inputs,
                provider_routing=replace(
                    inputs.provider_routing,
                    vertex_adc_binding=binding,
                ),
            ),
        )

    first = snapshot()
    prompt.write_text(
        "---\nname: forecast\nversion: 1\n---\nChanged prompt.\n",
        encoding="utf-8",
    )
    second = snapshot()

    assert build_config_hash(first) != build_config_hash(second)
    assert first["database"] == {"url": "<redacted>"}
    manifest = cast(dict[str, JsonValue], first["run_manifest"])
    assert manifest["execution_mode"] == RunExecutionMode.LIVE.value
    assert manifest["agent_roster"]
    assert manifest["tool_registry"]
    assert manifest["recommendation_policy"]
    assert manifest["implementation"]
    routing = cast(dict[str, JsonValue], manifest["provider_routing"])
    assert routing["vertex_project"] == "provider-project-a"
    assert routing["vertex_credential_binding"]
    assert routing["firecrawl_credential_fingerprint"] != "test-firecrawl-credential"
    serialized = json.dumps(first, sort_keys=True)
    assert "test-firecrawl-credential" not in serialized
    assert "manifest-secret-token" not in serialized
    assert "PROVIDER_CALLS = 1" not in serialized

    implementation_file.write_text("PROVIDER_CALLS = 2\n", encoding="utf-8")
    third = snapshot()
    assert build_config_hash(second) != build_config_hash(third)

    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "provider-project-b")
    fourth = snapshot()
    assert build_config_hash(third) != build_config_hash(fourth)


class TracingForecastClient:
    def __init__(self) -> None:
        self._records: list[LLMCallRecord] = []

    @property
    def llm_call_records(self) -> tuple[LLMCallRecord, ...]:
        return tuple(self._records)

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        del messages
        if response_model is ForecastDraft:
            result = cast(
                T,
                ForecastDraft(
                    probability=0.52,
                    interval_lower=0.4,
                    interval_upper=0.64,
                    confidence=0.7,
                    effective_sample_size=5.0,
                    reasoning_summary="Concise summary.",
                    estimated_calibration=0.6,
                    evidence_ids=(),
                ),
            )
        elif response_model is CritiqueDraft:
            result = cast(
                T,
                CritiqueDraft(
                    issues=("Potential overconfidence.",),
                    overconfidence_risk=0.7,
                    settlement_rule_risk=0.2,
                    recommended_revision="Widen interval.",
                ),
            )
        else:
            raise AssertionError(f"unexpected response model: {response_model}")
        sequence = len(self._records) + 1
        metadata_payload = dict(metadata)
        self._records.append(
            LLMCallRecord(
                sequence=sequence,
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                provider="vertex-gemini",
                model="gemini-test",
                input_hash=sha256_json(metadata_payload),
                output_hash=sha256_json(cast(JsonValue, result.model_dump(mode="json"))),
                latency_ms=17,
                status="completed",
                metadata=metadata_payload,
            )
        )
        return result


class FailAfterBlindForecastingEngine(DeterministicForecastingEngine):
    async def critiques(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
    ) -> tuple[Critique, ...]:
        del question, evidence, forecasts
        raise RuntimeError("critique stage failed")


def _market_client() -> StaticMarketClient:
    return StaticMarketClient(
        KalshiMarket(
            ticker="KXABC-26DEC31-T1",
            title="Will the event happen?",
            rules_primary="Resolves Yes if the event happens.",
            settlement_sources=("Official source",),
            price_snapshot=PriceSnapshot(
                yes_bid=0.4,
                yes_ask=0.45,
                no_bid=0.55,
                no_ask=0.6,
            ),
        )
    )
