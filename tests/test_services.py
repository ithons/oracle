from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from pytest import MonkeyPatch

from oracle.config import (
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
)
from oracle.observability.telemetry import InMemoryTelemetrySink
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.models import ForecastRunRow
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.services import forecasting as forecasting_service
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastRunConflictError,
    ForecastService,
)
from oracle.services.readiness import ReadinessService


async def test_forecast_service_runs_smoke_test_without_cli(tmp_path: Path) -> None:
    telemetry = InMemoryTelemetrySink()
    response = await ForecastService(_settings(tmp_path)).run(
        ForecastRequest(
            market="KXABC-26DEC31-T1",
            market_json=Path("tests/fixtures/kalshi_market.json"),
            smoke_test=True,
            telemetry_sink=telemetry,
        )
    )

    assert response.market_ticker == "KXABC-26DEC31-T1"
    assert response.run_id is None
    assert not response.persisted
    assert response.result.question.market_ticker == response.market_ticker
    assert response.result.stage_events == telemetry.events
    assert telemetry.events[-1].stage_name == "recommendation"
    assert telemetry.events[-1].status == "completed"


async def test_forecast_service_rejects_mismatched_fixture(tmp_path: Path) -> None:
    with pytest.raises(ForecastRequestError, match="does not match requested"):
        await ForecastService(_settings(tmp_path)).run(
            ForecastRequest(
                market="KXOTHER-26DEC31-T1",
                market_json=Path("tests/fixtures/kalshi_market.json"),
                smoke_test=True,
            )
        )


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
    assert "uv run oracle init-db" in checks["database"].detail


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
    assert "schema is version 1, expected 8" in checks["database"].detail
    assert "uv run oracle init-db" in checks["database"].detail


def test_readiness_service_accepts_current_persistent_database(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    engine.dispose()

    report = ReadinessService(settings).inspect()

    checks = {check.name: check for check in report.checks}
    assert checks["database"].status == "ok"
    assert checks["database"].detail.endswith("is ready (schema 8)")


def test_forecast_request_allows_only_explicit_live_or_experiment_modes() -> None:
    default = ForecastRequest(market="KXABC-26DEC31-T1")
    experiment = ForecastRequest(
        market="KXABC-26DEC31-T1",
        execution_mode=RunExecutionMode.EXPERIMENT,
    )

    assert forecasting_service._request_execution_mode(default) is RunExecutionMode.LIVE
    assert (
        forecasting_service._request_execution_mode(experiment)
        is RunExecutionMode.EXPERIMENT
    )
    with pytest.raises(ForecastRequestError, match="non-smoke"):
        forecasting_service._request_execution_mode(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                smoke_test=True,
                execution_mode=RunExecutionMode.EXPERIMENT,
            )
        )
    with pytest.raises(ForecastRequestError, match="live or experiment"):
        forecasting_service._request_execution_mode(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                execution_mode=RunExecutionMode.REPLAY,
            )
        )


def test_prepare_reuses_caller_supplied_running_run_id(tmp_path: Path) -> None:
    settings = _persistent_settings(tmp_path)
    service = ForecastService(settings)
    request = ForecastRequest(
        market="KXABC-26DEC31-T1",
        market_json=Path("tests/fixtures/kalshi_market.json"),
        persist=True,
        smoke_test=True,
    )

    first = service.prepare(request, run_id="run:operation-1")
    repeated = service.prepare(request, run_id="run:operation-1")

    assert first.run_id == "run:operation-1"
    assert first.run_created
    assert repeated.run_id == first.run_id
    assert not repeated.run_created

    with pytest.raises(ForecastRunConflictError, match="owned by another execution"):
        asyncio.run(service.execute(repeated))


def test_prepare_announces_run_before_later_setup_failure(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    started: list[str] = []

    def fail_engine(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise RuntimeError("engine setup failed")

    monkeypatch.setattr(forecasting_service, "build_forecasting_engine", fail_engine)

    with pytest.raises(RuntimeError, match="engine setup failed"):
        ForecastService(settings).prepare(
            ForecastRequest(
                market="KXABC-26DEC31-T1",
                market_json=Path("tests/fixtures/kalshi_market.json"),
                persist=True,
                smoke_test=True,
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


async def test_execute_persists_cancelled_run_failure(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _persistent_settings(tmp_path)
    monkeypatch.setattr(forecasting_service, "OracleWorkflow", BlockingWorkflow)
    service = ForecastService(settings)
    prepared = service.prepare(
        ForecastRequest(
            market="KXABC-26DEC31-T1",
            market_json=Path("tests/fixtures/kalshi_market.json"),
            persist=True,
            smoke_test=True,
        ),
        run_id="run:cancelled-operation",
    )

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


def _settings(tmp_path: Path) -> Settings:
    registry_path = tmp_path / "tools.toml"
    registry_path.write_text("tools = []\n", encoding="utf-8")
    return Settings(
        database=DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            registry_path=registry_path,
            cache_dir=tmp_path / "tool-cache",
            bootstrap_enabled=True,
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
            "database": DatabaseSettings(
                url=f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}"
            )
        }
    )


class BlockingWorkflow:
    def __init__(self, **kwargs: object) -> None:
        del kwargs
        self.stage_events = ()

    async def run(self, market_ticker: str) -> None:
        del market_ticker
        await asyncio.Event().wait()
