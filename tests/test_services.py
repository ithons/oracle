from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest
from pytest import MonkeyPatch
from sqlalchemy import select

from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
)
from oracle.core.types import ForecastPhase, JsonValue, VisibilityPhase
from oracle.forecasting.profile import ForecastProfile
from oracle.llm.provider import LLMCallRecord
from oracle.observability.telemetry import InMemoryTelemetrySink, StageTelemetryEvent
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    ForecastRunResult,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import ImplementationIdentityCheck, build_run_config_snapshot
from oracle.persistence.migrations import MIGRATIONS
from oracle.persistence.models import ForecastRunRow, LLMCallRow, RunStageRow, ToolCallRow
from oracle.persistence.repositories import build_config_hash
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.providers.runtime import ProviderAttemptJournal
from oracle.research.schemas import ResearchPlan
from oracle.research.source_cache import SourceCache
from oracle.runtime_inputs import RuntimeInputs, capture_runtime_inputs
from oracle.services import forecasting as forecasting_service
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastRunConflictError,
    ForecastService,
    PreparedForecast,
    ValidatedPaidOperation,
    start_persisted_run,
)
from oracle.services.readiness import (
    ReadinessCheck,
    ReadinessService,
    application_default_credentials_path,
)
from oracle.tools.schemas import ToolExecutionResult, ToolRequest, ToolResultPayload
from oracle.venue.kalshi.liveness import MarketLivenessError
from oracle.venue.kalshi.rest import parse_kalshi_market
from oracle.venue.kalshi.schemas import ForecastQuestion, KalshiMarket, MarketStatus
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine


@pytest.mark.parametrize(
    "execution_mode",
    (RunExecutionMode.LIVE, RunExecutionMode.EXPERIMENT),
)
async def test_paid_execution_rejects_closed_market_before_provider_work(
    execution_mode: RunExecutionMode,
) -> None:
    class CountingResearchEngine(DeterministicResearchEngine):
        def __init__(self) -> None:
            super().__init__()
            self.plan_calls = 0

        async def plan(self, question: ForecastQuestion) -> ResearchPlan:
            self.plan_calls += 1
            return await super().plan(question)

    telemetry = InMemoryTelemetrySink()
    research = CountingResearchEngine()
    market = KalshiMarket(
        ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        rules_primary="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
        status=MarketStatus.CLOSED,
    )
    workflow = OracleWorkflow(
        market_client=StaticMarketClient(market),
        research_engine=research,
        forecasting_engine=DeterministicForecastingEngine(),
        telemetry_sink=telemetry,
        execution_mode=execution_mode,
    )

    with pytest.raises(MarketLivenessError, match="current status is closed"):
        await workflow.run(market.ticker)

    assert research.plan_calls == 0
    assert [(event.stage_name, event.status) for event in telemetry.events] == [
        ("market_ingestion", "started"),
        ("market_ingestion", "completed"),
        ("market_liveness", "started"),
        ("market_liveness", "failed"),
    ]


async def test_paid_execution_rejects_past_close_time_before_provider_work() -> None:
    class CountingResearchEngine(DeterministicResearchEngine):
        def __init__(self) -> None:
            super().__init__()
            self.plan_calls = 0

        async def plan(self, question: ForecastQuestion) -> ResearchPlan:
            self.plan_calls += 1
            return await super().plan(question)

    research = CountingResearchEngine()
    market = KalshiMarket(
        ticker="KXABC-00JAN01-T1",
        title="Did the event happen?",
        rules_primary="Resolves Yes if the event happened.",
        settlement_sources=("Official source",),
        close_time=datetime(2000, 1, 1, tzinfo=UTC),
        status=MarketStatus.ACTIVE,
    )
    workflow = OracleWorkflow(
        market_client=StaticMarketClient(market),
        research_engine=research,
        forecasting_engine=DeterministicForecastingEngine(),
        execution_mode=RunExecutionMode.LIVE,
    )

    with pytest.raises(MarketLivenessError, match="past its close time"):
        await workflow.run(market.ticker)

    assert research.plan_calls == 0


def test_readiness_service_returns_structured_failures(tmp_path: Path) -> None:
    report = ReadinessService(_settings(tmp_path)).inspect()

    assert not report.ready
    checks = {check.name: check for check in report.checks}
    assert checks["research tools"].status == "fail"
    assert checks["research tools"].detail == "no blind-safe tools are runnable"
    assert checks["database"].status == "ok"


def test_readiness_service_rejects_missing_persistent_database(tmp_path: Path) -> None:
    database_path = tmp_path / "oracle.sqlite3"

    report = ReadinessService(_persistent_settings(tmp_path)).inspect()

    checks = {check.name: check for check in report.checks}
    assert checks["database"].status == "fail"
    assert str(database_path) in checks["database"].detail
    assert "oracle init-db" in checks["database"].detail


def test_readiness_service_rejects_stale_persistent_database(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations VALUES "
            "(1, 'initial_runtime_schema', '2026-01-01 00:00:00')"
        )
    engine.dispose()

    report = ReadinessService(settings).inspect()

    checks = {check.name: check for check in report.checks}
    assert checks["database"].status == "fail"
    assert f"schema is version 1, expected {MIGRATIONS[-1].version}" in checks["database"].detail
    assert "oracle init-db" in checks["database"].detail


def test_readiness_service_accepts_current_persistent_database(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    engine.dispose()

    report = ReadinessService(settings).inspect()

    checks = {check.name: check for check in report.checks}
    assert checks["database"].status == "ok"
    assert checks["database"].detail.endswith(f"is ready (schema {MIGRATIONS[-1].version})")


def test_readiness_fails_paid_work_without_application_default_credentials(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr("oracle.services.readiness.shutil.which", lambda _name: "/bin/gcloud")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "missing.json"))

    missing = _checks_by_name(ReadinessService(_settings(tmp_path)))
    (tmp_path / "missing.json").write_text("{}", encoding="utf-8")
    present = _checks_by_name(ReadinessService(_settings(tmp_path)))

    assert missing["credentials"].status == "fail"
    assert "application-default login" in missing["credentials"].detail
    assert present["credentials"].status == "ok"


def _checks_by_name(service: ReadinessService) -> dict[str, ReadinessCheck]:
    return {check.name: check for check in service.inspect().checks}


def test_application_default_credentials_resolve_like_google_clients(tmp_path: Path) -> None:
    explicit = application_default_credentials_path(
        {"GOOGLE_APPLICATION_CREDENTIALS": str(tmp_path / "key.json")}
    )
    configured = application_default_credentials_path({"CLOUDSDK_CONFIG": str(tmp_path)})

    assert explicit == tmp_path / "key.json"
    assert configured == tmp_path / "application_default_credentials.json"


def test_deep_readiness_reports_custody_and_campaign_pin(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    engine.dispose()

    shallow = {check.name for check in ReadinessService(settings).inspect().checks}
    deep = {check.name: check for check in ReadinessService(settings).inspect(deep=True).checks}

    assert "custody" not in shallow
    assert deep["custody"].status == "ok"
    assert deep["campaign mandate"].status == "ok"
    assert deep["campaign mandate"].detail == "no active campaign mandate"


def test_forecast_request_allows_only_explicit_live_or_experiment_modes() -> None:
    default = ForecastRequest(market="KXABC-26DEC31-T1")
    experiment = ForecastRequest(
        market="KXABC-26DEC31-T1",
        execution_mode=RunExecutionMode.EXPERIMENT,
    )

    assert forecasting_service._request_execution_mode(default) is RunExecutionMode.LIVE
    assert forecasting_service._request_execution_mode(experiment) is RunExecutionMode.EXPERIMENT
    with pytest.raises(ForecastRequestError, match="live or experiment"):
        forecasting_service._request_execution_mode(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                execution_mode=RunExecutionMode.REPLAY,
            )
        )


def test_forecast_service_rejects_unbound_live_provider_work(tmp_path: Path) -> None:
    with pytest.raises(ForecastRequestError, match="exact authorized configuration"):
        ForecastService(_settings(tmp_path)).prepare(ForecastRequest(market="KXABC-26DEC31-T1"))


def test_forecast_service_rejects_source_drift_before_paid_setup(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        forecasting_service,
        "check_implementation_identity",
        lambda: ImplementationIdentityCheck(
            matches_frozen_snapshot=False,
            frozen_source_hash="a" * 64,
            current_source_hash="b" * 64,
            frozen_python_file_count=1,
            current_python_file_count=1,
        ),
    )

    with pytest.raises(ForecastRequestError, match="source changed after process start"):
        ForecastService(_settings(tmp_path)).prepare(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                expected_config_fingerprint="c" * 64,
            )
        )


async def test_forecast_service_rejects_contract_drift_before_research() -> None:
    validation_calls = 0

    class CountingResearchEngine(DeterministicResearchEngine):
        def __init__(self) -> None:
            super().__init__()
            self.plan_calls = 0

        async def plan(self, question: ForecastQuestion) -> ResearchPlan:
            self.plan_calls += 1
            return await super().plan(question)

    def reject_changed_question(question: ForecastQuestion) -> None:
        nonlocal validation_calls
        validation_calls += 1
        raise ForecastRequestError(
            f"live market contract changed after provider authorization: {question.title}"
        )

    market = KalshiMarket(
        ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        rules_primary="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
        status=MarketStatus.ACTIVE,
    )
    research = CountingResearchEngine()
    workflow = OracleWorkflow(
        market_client=StaticMarketClient(market),
        research_engine=research,
        forecasting_engine=DeterministicForecastingEngine(),
        execution_mode=RunExecutionMode.LIVE,
        question_validator=reject_changed_question,
    )

    with pytest.raises(ForecastRequestError, match="market contract changed"):
        await workflow.run(market.ticker)

    assert validation_calls == 1
    completed = [event.stage_name for event in workflow.stage_events if event.status == "completed"]
    failed = [event for event in workflow.stage_events if event.status == "failed"]
    assert completed == ["market_ingestion", "market_liveness", "question_compilation"]
    assert len(failed) == 1
    assert failed[0].stage_name == "question_authorization"
    assert research.plan_calls == 0


def test_prepare_reuses_caller_supplied_running_run_id(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    config_fingerprint = _stub_live_preparation(settings, monkeypatch)
    service = _AuthorizedForecastService(settings)
    request = ForecastRequest(
        market="KXABC-26DEC31-T1",
        expected_config_fingerprint=config_fingerprint,
    )

    first = service.prepare(request, run_id="run:operation-1")
    repeated = service.prepare(request, run_id="run:operation-1")

    assert first.run_id == "run:operation-1"
    assert first.run_created
    assert repeated.run_id == first.run_id
    assert not repeated.run_created

    with pytest.raises(ForecastRunConflictError, match="owned by another execution"):
        asyncio.run(service.execute(repeated))


def test_provider_context_binds_operation_run_scope_and_retry_limit(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    captured: dict[str, object] = {}
    journal = cast(ProviderAttemptJournal, object())

    def capture_context(**kwargs: object) -> ProviderAttemptJournal:
        captured.update(kwargs)
        return journal

    monkeypatch.setattr(
        forecasting_service,
        "ProviderExecutionContext",
        capture_context,
    )

    built = ForecastService(
        settings,
        session_factory=factory,
    )._build_provider_execution_context(
        request=ForecastRequest(
            market="KXABC-26DEC31-T1",
            operation_id="op_context_test",
        ),
        run_id="run_context_test",
        authorization_fingerprint="b" * 64,
    )

    assert built is journal
    assert captured == {
        "session_factory": factory,
        "owner_operation_id": "op_context_test",
        "run_id": "run_context_test",
        "authorization_scope_hash": "b" * 64,
        "vertex_request_limit": settings.llm.max_retries + 1,
    }


def test_prepare_shares_provider_context_after_link_validation(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    config_fingerprint = _stub_live_preparation(settings, monkeypatch)
    events: list[str] = []
    journals: list[object] = []
    journal = cast(ProviderAttemptJournal, object())
    llm_client = object()

    class OrderedForecastService(_AuthorizedForecastService):
        def _validate_paid_operation(
            self,
            request: ForecastRequest,
            *,
            market_ticker: str,
            execution_mode: RunExecutionMode,
            requested_run_id: str | None,
            require_link: bool,
        ) -> ValidatedPaidOperation:
            events.append("validate-linked" if require_link else "validate-unlinked")
            return super()._validate_paid_operation(
                request,
                market_ticker=market_ticker,
                execution_mode=execution_mode,
                requested_run_id=requested_run_id,
                require_link=require_link,
            )

        def _build_provider_execution_context(
            self,
            *,
            request: ForecastRequest,
            run_id: str,
            authorization_fingerprint: str,
        ) -> ProviderAttemptJournal:
            del request, run_id, authorization_fingerprint
            events.append("context")
            return journal

    def build_client(*args: object, **kwargs: object) -> object:
        del args
        events.append("llm")
        journals.append(kwargs["provider_journal"])
        return llm_client

    def build_research(*args: object, **kwargs: object) -> DeterministicResearchEngine:
        del args
        events.append("research")
        journals.append(kwargs["provider_journal"])
        return DeterministicResearchEngine()

    def build_forecasting(
        *args: object,
        **kwargs: object,
    ) -> DeterministicForecastingEngine:
        del args
        events.append("forecasting")
        journals.append(kwargs["provider_journal"])
        return DeterministicForecastingEngine()

    monkeypatch.setattr(forecasting_service, "build_llm_client", build_client)
    monkeypatch.setattr(forecasting_service, "build_research_engine", build_research)
    monkeypatch.setattr(
        forecasting_service,
        "build_forecasting_engine",
        build_forecasting,
    )

    prepared = OrderedForecastService(settings).prepare(
        ForecastRequest(
            market="KXABC-26DEC31-T1",
            expected_config_fingerprint=config_fingerprint,
            operation_id="op_order_test",
        ),
        run_id="run_order_test",
        on_run_started=lambda _run_id: events.append("link"),
    )

    assert prepared.llm_client is llm_client
    assert events == [
        "validate-unlinked",
        "link",
        "validate-linked",
        "context",
        "llm",
        "research",
        "forecasting",
    ]
    assert journals == [journal, journal, journal]


def test_persisted_run_rejects_a_stale_authorized_config(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    expected = build_config_hash(
        build_run_config_snapshot(
            settings,
            execution_mode=RunExecutionMode.LIVE,
        )
    )
    settings.tools.registry_path.write_text(
        "tools = []\n# changed after authorization\n",
        encoding="utf-8",
    )

    with pytest.raises(ForecastRequestError, match="changed after provider authorization"):
        forecasting_service.start_persisted_run(
            settings=settings,
            market_ticker="KXABC-26DEC31-T1",
            run_id="run:stale-authorization",
            execution_mode=RunExecutionMode.LIVE,
            expected_config_hash=expected,
        )

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        assert session.get(ForecastRunRow, "run:stale-authorization") is None


def test_prepare_terminalizes_config_drift_during_runtime_construction(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    config_fingerprint = _stub_live_preparation(settings, monkeypatch)
    snapshot_calls = 0

    def snapshot_then_change_config(
        runtime_settings: Settings,
        *,
        execution_mode: RunExecutionMode,
        prompt_dir: Path = Path("prompts"),
        implementation_root: Path | None = None,
        runtime_inputs: RuntimeInputs | None = None,
    ) -> dict[str, JsonValue]:
        nonlocal snapshot_calls
        snapshot = build_run_config_snapshot(
            runtime_settings,
            execution_mode=execution_mode,
            prompt_dir=prompt_dir,
            implementation_root=implementation_root,
            runtime_inputs=runtime_inputs,
        )
        snapshot_calls += 1
        if snapshot_calls == 1:
            settings.tools.registry_path.write_text(
                "tools = []\n# changed during preparation\n",
                encoding="utf-8",
            )
        return snapshot

    monkeypatch.setattr(
        forecasting_service,
        "build_run_config_snapshot",
        snapshot_then_change_config,
    )

    with pytest.raises(ForecastRequestError, match="changed while preparing"):
        _AuthorizedForecastService(settings).prepare(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                expected_config_fingerprint=config_fingerprint,
            ),
            run_id="run:preparation-drift",
        )

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        row = session.get(ForecastRunRow, "run:preparation-drift")
    assert row is not None
    assert row.status == "failed"
    assert row.error_type == "ForecastRequestError"


def test_prepare_announces_run_before_later_setup_failure(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    config_fingerprint = _stub_live_preparation(settings, monkeypatch)
    started: list[str] = []

    def fail_engine(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise RuntimeError("engine setup failed")

    monkeypatch.setattr(forecasting_service, "build_forecasting_engine", fail_engine)

    with pytest.raises(RuntimeError, match="engine setup failed"):
        _AuthorizedForecastService(settings).prepare(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                expected_config_fingerprint=config_fingerprint,
            ),
            run_id="run:prepare-failure",
            on_run_started=started.append,
        )

    assert started == ["run:prepare-failure"]
    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        row = session.get(ForecastRunRow, "run:prepare-failure")

    assert row is not None
    assert row.status == "failed"
    assert row.error_type == "RuntimeError"


def test_prepare_does_not_mask_setup_error_when_failure_trace_write_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class PreparationError(RuntimeError):
        pass

    class FailureTracePersistenceError(RuntimeError):
        pass

    settings = _persistent_settings(tmp_path)
    config_fingerprint = _stub_live_preparation(settings, monkeypatch)

    def fail_engine(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise PreparationError("sensitive preparation detail")

    def fail_trace_persistence(**kwargs: object) -> bool:
        del kwargs
        raise FailureTracePersistenceError("sensitive persistence detail")

    monkeypatch.setattr(forecasting_service, "build_forecasting_engine", fail_engine)
    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_failure",
        fail_trace_persistence,
    )
    caplog.set_level(logging.ERROR, logger="oracle.services.forecasting")

    with pytest.raises(PreparationError, match="sensitive preparation detail"):
        _AuthorizedForecastService(settings).prepare(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                expected_config_fingerprint=config_fingerprint,
            ),
            run_id="run:prepare-double-failure",
        )

    assert "run:prepare-double-failure" in caplog.text
    assert "PreparationError" in caplog.text
    assert "FailureTracePersistenceError" in caplog.text
    assert "sensitive preparation detail" not in caplog.text
    assert "sensitive persistence detail" not in caplog.text


async def test_execute_persists_cancelled_run_failure(
    tmp_path: Path,
) -> None:
    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:cancelled-operation",
    )
    prepared = replace(prepared, workflow=cast(OracleWorkflow, BlockingWorkflow()))

    task = asyncio.create_task(service.execute(prepared))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        row = session.get(ForecastRunRow, "run:cancelled-operation")

    assert row is not None
    assert row.status == "failed"
    assert row.error_type == "CancelledError"
    assert row.error_message == "Forecast execution was cancelled before completion."


async def test_execute_does_not_mask_workflow_error_when_failure_trace_write_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class WorkflowError(RuntimeError):
        pass

    class FailureTracePersistenceError(RuntimeError):
        pass

    class FailingWorkflow:
        async def run(self, market_ticker: str) -> ForecastRunResult:
            del market_ticker
            raise WorkflowError("sensitive workflow detail")

    def fail_trace_persistence(**kwargs: object) -> bool:
        del kwargs
        raise FailureTracePersistenceError("sensitive persistence detail")

    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:workflow-double-failure",
    )
    prepared = replace(prepared, workflow=cast(OracleWorkflow, FailingWorkflow()))
    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_failure",
        fail_trace_persistence,
    )
    caplog.set_level(logging.ERROR, logger="oracle.services.forecasting")

    with pytest.raises(WorkflowError, match="sensitive workflow detail"):
        await service.execute(prepared)

    assert "run:workflow-double-failure" in caplog.text
    assert "WorkflowError" in caplog.text
    assert "FailureTracePersistenceError" in caplog.text
    assert "sensitive workflow detail" not in caplog.text
    assert "sensitive persistence detail" not in caplog.text


async def test_execute_does_not_mask_cancellation_when_failure_trace_write_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class FailureTracePersistenceError(RuntimeError):
        pass

    def fail_trace_persistence(**kwargs: object) -> bool:
        del kwargs
        raise FailureTracePersistenceError("sensitive persistence detail")

    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:cancel-double-failure",
    )
    prepared = replace(prepared, workflow=cast(OracleWorkflow, BlockingWorkflow()))
    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_failure",
        fail_trace_persistence,
    )
    caplog.set_level(logging.ERROR, logger="oracle.services.forecasting")

    task = asyncio.create_task(service.execute(prepared))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert "run:cancel-double-failure" in caplog.text
    assert "CancelledError" in caplog.text
    assert "FailureTracePersistenceError" in caplog.text
    assert "sensitive persistence detail" not in caplog.text


async def test_execute_persists_completed_trace_when_result_persistence_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:result-persistence-failure",
    )
    prepared = replace(
        prepared,
        workflow=cast(OracleWorkflow, CompletedTraceWorkflow(prepared.workflow)),
    )

    def fail_result_persistence(**kwargs: object) -> None:
        del kwargs
        raise OSError("result transaction failed")

    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_result",
        fail_result_persistence,
    )

    with pytest.raises(OSError, match="result transaction failed"):
        await service.execute(prepared)

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "run:result-persistence-failure")
        stages = tuple(
            session.scalars(
                select(RunStageRow)
                .where(RunStageRow.run_id == "run:result-persistence-failure")
                .order_by(RunStageRow.id)
            )
        )
        llm_calls = tuple(
            session.scalars(
                select(LLMCallRow).where(LLMCallRow.run_id == "run:result-persistence-failure")
            )
        )
        tool_calls = tuple(
            session.scalars(
                select(ToolCallRow).where(ToolCallRow.run_id == "run:result-persistence-failure")
            )
        )

    assert run is not None
    assert run.status == "failed"
    assert run.error_type == "OSError"
    assert run.error_message == "result transaction failed"
    assert stages
    assert stages[-1].name == "recommendation"
    assert [call.provider for call in llm_calls] == ["vertex-gemini"]
    assert [(call.tool_id, call.succeeded) for call in tool_calls] == [("web_search", True)]


async def test_execute_preserves_committed_result_when_persistence_raises_after_commit(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:committed-result",
    )
    real_persist_result = cast(
        Callable[..., None],
        forecasting_service.persist_forecast_result,
    )

    def commit_then_raise(**kwargs: object) -> None:
        real_persist_result(**kwargs)
        raise OSError("connection failed after commit")

    monkeypatch.setattr(forecasting_service, "persist_forecast_result", commit_then_raise)

    with pytest.raises(OSError, match="connection failed after commit"):
        await service.execute(prepared)

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, "run:committed-result")

    assert run is not None
    assert run.status == "completed"
    assert run.error_type is None


async def test_execute_does_not_mask_result_error_when_failure_trace_write_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class ResultPersistenceError(RuntimeError):
        pass

    class FailureTracePersistenceError(RuntimeError):
        pass

    settings = _persistent_settings(tmp_path)
    service, prepared = _prepared_forecast(
        settings,
        run_id="run:double-persistence-failure",
    )

    def fail_result_persistence(**kwargs: object) -> None:
        del kwargs
        raise ResultPersistenceError("sensitive primary detail")

    def fail_trace_persistence(**kwargs: object) -> bool:
        del kwargs
        raise FailureTracePersistenceError("sensitive secondary detail")

    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_result",
        fail_result_persistence,
    )
    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_failure",
        fail_trace_persistence,
    )
    caplog.set_level(logging.ERROR, logger="oracle.services.forecasting")

    with pytest.raises(ResultPersistenceError, match="sensitive primary detail"):
        await service.execute(prepared)

    assert "ResultPersistenceError" in caplog.text
    assert "FailureTracePersistenceError" in caplog.text
    assert "sensitive primary detail" not in caplog.text
    assert "sensitive secondary detail" not in caplog.text


def _settings(tmp_path: Path) -> Settings:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    return Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            registry_path=registry_path,
            cache_dir=tmp_path / "tool-cache",
        ),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test/trade-api/v2",
            demo_base_url="https://kalshi-demo.test/trade-api/v2",
        ),
        llm=LLMSettings(),
        forecasting=ForecastingSettings(agent_registry_path=Path("config/agents.toml")),
    )


def _persistent_settings(tmp_path: Path) -> Settings:
    return _settings(tmp_path).model_copy(
        update={
            "database": DatabaseSettings(url=f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}")
        }
    )


class _AuthorizedForecastService(ForecastService):
    def _validate_paid_operation(
        self,
        request: ForecastRequest,
        *,
        market_ticker: str,
        execution_mode: RunExecutionMode,
        requested_run_id: str | None,
        require_link: bool,
    ) -> ValidatedPaidOperation:
        del market_ticker, execution_mode, requested_run_id, require_link
        return ValidatedPaidOperation(
            question_validator=request.question_validator or (lambda _question: None),
            authorization_fingerprint="a" * 64,
        )

    def _build_provider_execution_context(
        self,
        *,
        request: ForecastRequest,
        run_id: str,
        authorization_fingerprint: str,
    ) -> ProviderAttemptJournal:
        del request, run_id, authorization_fingerprint
        return cast(ProviderAttemptJournal, object())


def _stub_live_preparation(settings: Settings, monkeypatch: MonkeyPatch) -> str:
    original_capture = capture_runtime_inputs

    def capture_without_credentials(
        runtime_settings: Settings,
        *,
        bind_vertex_credentials: bool = False,
        profile: ForecastProfile | None = None,
    ) -> RuntimeInputs:
        del bind_vertex_credentials
        return original_capture(runtime_settings, bind_vertex_credentials=False, profile=profile)

    monkeypatch.setattr(
        forecasting_service,
        "validate_real_forecast_mode",
        lambda **kwargs: None,
    )
    monkeypatch.setattr(
        forecasting_service,
        "paid_runtime_input_blockers",
        lambda *args, **kwargs: (),
    )
    monkeypatch.setattr(
        forecasting_service,
        "capture_runtime_inputs",
        capture_without_credentials,
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_llm_client",
        lambda *args, **kwargs: object(),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_market_client",
        lambda *args, **kwargs: StaticMarketClient(_fixture_market()),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_research_engine",
        lambda *args, **kwargs: DeterministicResearchEngine(),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_forecasting_engine",
        lambda *args, **kwargs: DeterministicForecastingEngine(),
    )
    runtime_inputs = capture_without_credentials(settings)
    snapshot = build_run_config_snapshot(
        settings,
        execution_mode=RunExecutionMode.LIVE,
        runtime_inputs=runtime_inputs,
    )
    return build_config_hash(snapshot)


def _prepared_forecast(
    settings: Settings,
    *,
    run_id: str,
) -> tuple[ForecastService, PreparedForecast]:
    market = _fixture_market()
    blob_store = BlobStore(settings.storage.blob_dir)
    market_client = StaticMarketClient(market)
    execution_mode = RunExecutionMode.REPLAY
    snapshot = build_run_config_snapshot(settings, execution_mode=execution_mode)
    run_start = start_persisted_run(
        settings=settings,
        market_ticker=market.ticker,
        run_id=run_id,
        execution_mode=execution_mode,
        config_snapshot=snapshot,
    )
    request = ForecastRequest(
        market=market.ticker,
        expected_config_fingerprint=run_start.config_hash,
    )
    workflow = OracleWorkflow(
        market_client=market_client,
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store),
        ),
        forecasting_engine=DeterministicForecastingEngine(),
        execution_mode=execution_mode,
    )
    return _AuthorizedForecastService(settings), PreparedForecast(
        request=request,
        market_ticker=market.ticker,
        execution_mode=execution_mode,
        blob_store=blob_store,
        market_client=market_client,
        workflow=workflow,
        llm_client=None,
        run_id=run_start.run_id,
        run_created=run_start.created,
    )


def _fixture_market() -> KalshiMarket:
    payload = json.loads(Path("tests/fixtures/kalshi_market.json").read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return parse_kalshi_market(payload)


class BlockingWorkflow:
    def __init__(self, **kwargs: object) -> None:
        del kwargs
        self.stage_events = ()

    async def run(self, market_ticker: str) -> None:
        del market_ticker
        await asyncio.Event().wait()


class CompletedTraceWorkflow:
    def __init__(self, delegate: OracleWorkflow) -> None:
        self._delegate = delegate
        self._llm_calls = (
            LLMCallRecord(
                sequence=1,
                prompt_name="persistence-boundary",
                prompt_version="v1",
                provider="vertex-gemini",
                model="gemini-3.6-flash",
                input_hash="a" * 64,
                output_hash="b" * 64,
                latency_ms=1,
                retry_count=0,
                provider_request_count=1,
                status="completed",
                metadata={"provider_thinking_level": "high"},
            ),
        )
        self._tool_results = (_completed_tool_trace(),)

    @property
    def stage_events(self) -> tuple[StageTelemetryEvent, ...]:
        return self._delegate.stage_events

    @property
    def llm_calls(self) -> tuple[LLMCallRecord, ...]:
        return self._llm_calls

    @property
    def checkpoint(self) -> ForecastRunCheckpoint:
        return self._delegate.checkpoint.model_copy(update={"tool_results": self._tool_results})

    async def run(self, market_ticker: str) -> ForecastRunResult:
        result = await self._delegate.run(market_ticker)
        return result.model_copy(
            update={
                "llm_calls": self._llm_calls,
                "tool_results": self._tool_results,
            }
        )


def _completed_tool_trace() -> ToolExecutionResult:
    return ToolExecutionResult(
        request=ToolRequest(
            request_id="result-persistence-search",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="persistence boundary",
        ),
        visibility=VisibilityPhase.BLIND,
        cache_key="result-persistence-search-cache",
        cached=False,
        latency_ms=1,
        artifact_hash=None,
        payload=ToolResultPayload(
            raw_output={
                "provider": "firecrawl",
                "operation": "search",
                "credits_used": 1,
                "estimated_credits": 2,
            }
        ),
    )
