from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.jobs import (
    ForecastOperationManager,
    OperationTelemetrySink,
)
from oracle.api.schemas import OperationEventPayload
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.core.types import StageStatus
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.repositories import (
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.services.execution import OperationBusyError
from oracle.services.readiness import ReadinessService
from oracle.services.runtime import ForecastEngineChoice, ResearchEngineChoice

_CSRF_TOKEN = "jobs-test-csrf-token"
_MARKET = "KXABC-26DEC31-T1"


def test_manager_submission_is_idempotent_and_rejects_competing_work(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)

    with pytest.raises(OperationStateError, match="live cost confirmation"):
        manager.submit_forecast(
            market=_MARKET,
            idempotency_key="forecast-unconfirmed",
            confirm_live_cost=False,
        )
    submitted = manager.submit_forecast(
        market=_MARKET,
        idempotency_key="forecast-request-one",
        confirm_live_cost=True,
    )
    repeated = manager.submit_forecast(
        market=_MARKET,
        idempotency_key="forecast-request-one",
        confirm_live_cost=True,
    )

    assert repeated.operation_id == submitted.operation_id
    assert repeated.request == {
        "market": _MARKET,
        "model": "gemini-3.6-flash",
        "thinking_level": "high",
        "firecrawl_credit_ceiling": 14,
        "live_cost_confirmation": (
            "This run calls live Gemini and may use up to 14 Firecrawl credits before cache hits."
        ),
        "live_cost_confirmed": True,
    }
    with pytest.raises(OperationStateError, match="different operation"):
        manager.submit_forecast(
            market="KXOTHER-26DEC31-T1",
            idempotency_key="forecast-request-one",
            confirm_live_cost=True,
        )
    with pytest.raises(OperationBusyError, match="already running work"):
        manager.submit_forecast(
            market="KXOTHER-26DEC31-T1",
            idempotency_key="forecast-request-two",
            confirm_live_cost=True,
        )

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        assert len(repository.list_operations()) == 1
        assert len(repository.list_events(submitted.operation_id)) == 1


def test_telemetry_sink_persists_stage_events_for_browser_consumers() -> None:
    factory = _sqlite_memory_factory()
    started_at = datetime(2026, 7, 30, 14, 0, tzinfo=UTC)

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="operation-stage-test",
            kind=OperationKind.FORECAST,
            idempotency_key="forecast-stage-test",
            request={"market": _MARKET},
        )
        repository.claim_next(started_at=started_at)

    sink = OperationTelemetrySink(
        session_factory=factory,
        operation_id="operation-stage-test",
    )
    sink.emit_stage(
        StageTelemetryEvent(
            stage_name="market_ingestion",
            market_ticker=_MARKET,
            status="started",
            started_at=started_at,
        )
    )
    sink.emit_stage(
        StageTelemetryEvent(
            stage_name="market_ingestion",
            market_ticker=_MARKET,
            status="completed",
            started_at=started_at,
            completed_at=started_at,
            duration_ms=17,
        )
    )

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        operation = repository.get("operation-stage-test")
        events = repository.list_events("operation-stage-test")

    assert operation is not None
    assert operation.current_stage == "market_ingestion"
    assert [event.sequence for event in events] == [1, 2, 3, 4]
    assert events[-1].stage_status is StageStatus.COMPLETED
    assert events[-1].payload == {
        "market_ticker": _MARKET,
        "duration_ms": 17,
    }
    payload = OperationEventPayload.from_record(events[-1])
    assert payload.kind == "operation.stage"
    assert payload.status == "running"
    assert payload.stage == "market_ingestion"
    assert payload.stage_status == "completed"
    assert payload.payload == {
        "market_ticker": _MARKET,
        "duration_ms": 17,
    }
    assert payload.message == "completed"


def test_manager_retries_only_after_fresh_cost_confirmation(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="failed-forecast",
            kind=OperationKind.FORECAST,
            idempotency_key="failed-forecast-original",
            request={"market": _MARKET},
        )
        repository.claim_next()
        repository.mark_failed(
            "failed-forecast",
            error_type="ResearchFailure",
            error_message="research failed",
        )

    with pytest.raises(OperationStateError, match="new confirmation"):
        manager.retry_operation(
            "failed-forecast",
            idempotency_key="failed-forecast-retry",
            confirm_live_cost=False,
        )
    with session_scope(factory) as session:
        assert len(OperationRepository(session).list_operations()) == 1

    retry = manager.retry_operation(
        "failed-forecast",
        idempotency_key="failed-forecast-retry",
        confirm_live_cost=True,
    )
    repeated = manager.retry_operation(
        "failed-forecast",
        idempotency_key="failed-forecast-retry",
        confirm_live_cost=True,
    )

    assert retry.operation_id == repeated.operation_id
    assert retry.retry_of_operation_id == "failed-forecast"
    with session_scope(factory) as session:
        operations = OperationRepository(session).list_operations()
    assert len(operations) == 2


@pytest.mark.asyncio
async def test_replay_dispatch_terminalizes_malformed_persisted_request() -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="malformed-replay",
            kind=OperationKind.REPLAY,
            idempotency_key="malformed-replay-key",
            request={"dataset": "fixture"},
        )
        operation = repository.claim_next()

    assert operation is not None
    await manager._dispatch_operation(operation)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get("malformed-replay")
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "ForecastRequestError"
    assert terminal.error_message == "operation request is missing catalog_id"


@pytest.mark.asyncio
async def test_forecast_dispatch_terminalizes_malformed_persisted_request() -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="malformed-forecast",
            kind=OperationKind.FORECAST,
            idempotency_key="malformed-forecast-key",
            request={"model": "gemini-3.6-flash"},
        )
        operation = repository.claim_next()

    assert operation is not None
    await manager._dispatch_operation(operation)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get("malformed-forecast")
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "ForecastRequestError"
    assert terminal.error_message == "operation request is missing market"


@pytest.mark.asyncio
async def test_outcome_dispatch_terminalizes_malformed_persisted_request() -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="malformed-outcome-sync",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="malformed-outcome-sync-key",
            request={"limit": True},
        )
        operation = repository.claim_next()

    assert operation is not None
    await manager._dispatch_operation(operation)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get("malformed-outcome-sync")
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "OperationStateError"
    assert terminal.error_message == (
        "operation request limit must be an integer from 1 through 100"
    )


@pytest.mark.asyncio
async def test_manager_start_marks_abandoned_work_interrupted() -> None:
    factory = _sqlite_memory_factory()
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="abandoned-running",
            kind=OperationKind.FORECAST,
            idempotency_key="abandoned-running-key",
            request={"market": _MARKET},
        )
        repository.claim_next()
        repository.submit(
            operation_id="abandoned-queued",
            kind=OperationKind.REPLAY,
            idempotency_key="abandoned-queued-key",
            request={"dataset": "fixture"},
        )

    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    await manager.start()
    await manager.stop()

    with session_scope(factory) as session:
        operations = OperationRepository(session).list_operations()

    assert {operation.operation_id for operation in operations} == {
        "abandoned-running",
        "abandoned-queued",
    }
    assert all(operation.status is OperationStatus.INTERRUPTED for operation in operations)
    assert all(operation.error_type == "ProcessInterrupted" for operation in operations)


@pytest.mark.asyncio
async def test_worker_recovers_an_unhandled_operation_failure(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)

    async def fail_execution(_: OperationRecord) -> None:
        raise RuntimeError("terminal handler failed")

    monkeypatch.setattr(manager, "_execute_forecast", fail_execution)
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    await manager.start()
    submitted = manager.submit_forecast(
        market=_MARKET,
        idempotency_key="worker-recovery-key",
        confirm_live_cost=True,
    )
    recovered = None
    for _ in range(100):
        await asyncio.sleep(0.01)
        recovered = manager.get(submitted.operation_id)
        if recovered is not None and recovered.status.is_terminal:
            break
    await manager.stop()

    assert recovered is not None
    assert recovered.status is OperationStatus.FAILED
    assert recovered.error_type == "OperationWorkerError"


def test_operation_history_remains_available_when_worker_lease_is_busy() -> None:
    factory = _sqlite_memory_factory()
    manager = _BusyForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    with session_scope(factory) as session:
        operation = OperationRepository(session).submit(
            operation_id="busy-worker-history",
            kind=OperationKind.FORECAST,
            idempotency_key="busy-worker-history-key",
            request={"market": _MARKET},
        )

    with _client(factory, manager=manager) as client:
        listed = client.get("/api/v1/operations")
        detail = client.get(f"/api/v1/operations/{operation.operation_id}")
        readiness = client.get("/api/v1/system/readiness")

    assert listed.status_code == 200
    assert listed.json()["operations"][0]["id"] == operation.operation_id
    assert detail.status_code == 200
    assert detail.json()["status"] == "queued"
    worker_check = next(
        check for check in readiness.json()["checks"] if check["id"] == "operation_worker"
    )
    assert worker_check["status"] == "blocked"
    assert "lease is already held" in worker_check["detail"]


def test_forecast_api_matches_browser_contract_without_live_execution(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    headers = _mutation_headers()
    body = {
        "market": _MARKET,
        "idempotency_key": "browser-forecast-one",
        "confirm_live_cost": True,
    }

    with _client(factory, manager=manager) as client:
        submitted = client.post("/api/v1/forecasts", json=body, headers=headers)
        monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _blocked)
        repeated = client.post("/api/v1/forecasts", json=body, headers=headers)
        blocked_new = client.post(
            "/api/v1/forecasts",
            json={**body, "idempotency_key": "browser-forecast-two"},
            headers=headers,
        )
        listed = client.get("/api/v1/operations")
        cancelled = client.post(
            f"/api/v1/operations/{submitted.json()['operation']['id']}/cancel",
            json={},
            headers=headers,
        )

    assert submitted.status_code == 202
    assert repeated.status_code == 202
    assert blocked_new.status_code == 409
    assert "credentials disappeared" in blocked_new.json()["detail"]
    submitted_operation = submitted.json()["operation"]
    assert repeated.json()["operation"]["id"] == submitted_operation["id"]
    assert submitted_operation["kind"] == "forecast"
    assert submitted_operation["status"] == "queued"
    assert submitted_operation["market"] == _MARKET
    assert submitted_operation["run_id"] is None
    assert listed.status_code == 200
    assert [row["id"] for row in listed.json()["operations"]] == [submitted_operation["id"]]
    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "cancelled"


def test_operation_detail_acknowledgement_and_retry_api(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="terminal-for-browser",
            kind=OperationKind.FORECAST,
            idempotency_key="terminal-browser-original",
            request={"market": _MARKET, "api_key": "must-not-be-exposed"},
        )
        repository.claim_next()
        repository.record_stage(
            "terminal-for-browser",
            stage_name="research",
            status=StageStatus.COMPLETED,
            payload={
                "document_count": 2,
                "headers": {
                    "authHeader": "must-not-be-exposed",
                    "proxyAuthorization": "must-not-be-exposed",
                },
            },
        )
        repository.mark_succeeded(
            "terminal-for-browser",
            result={"run_id": "run-browser", "accessToken": "must-not-be-exposed"},
        )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    headers = _mutation_headers()
    retry_body = {
        "idempotency_key": "terminal-browser-retry",
        "confirm_live_cost": True,
    }

    with _client(factory, manager=manager) as client:
        detail = client.get("/api/v1/operations/terminal-for-browser")
        rejected_ack = client.post(
            "/api/v1/operations/terminal-for-browser/acknowledge",
            json={},
        )
        acknowledged = client.post(
            "/api/v1/operations/terminal-for-browser/acknowledge",
            json={},
            headers=headers,
        )
        rejected_cost = client.post(
            "/api/v1/operations/terminal-for-browser/retry",
            json={**retry_body, "confirm_live_cost": False},
            headers=headers,
        )
        rejected_csrf = client.post(
            "/api/v1/operations/terminal-for-browser/retry",
            json=retry_body,
        )
        retried = client.post(
            "/api/v1/operations/terminal-for-browser/retry",
            json=retry_body,
            headers=headers,
        )
        monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _blocked)
        repeated = client.post(
            "/api/v1/operations/terminal-for-browser/retry",
            json=retry_body,
            headers=headers,
        )
        source_after_retry = client.get("/api/v1/operations/terminal-for-browser")
        retry_detail = client.get(f"/api/v1/operations/{retried.json()['operation']['id']}")

    assert detail.status_code == 200
    payload = detail.json()
    assert payload["request"] == {"market": _MARKET, "api_key": "<redacted>"}
    assert payload["result"] == {
        "run_id": "run-browser",
        "accessToken": "<redacted>",
    }
    assert [event["sequence"] for event in payload["events"]] == [1, 2, 3, 4]
    stage_event = payload["events"][2]
    assert stage_event["stage_status"] == "completed"
    assert stage_event["payload"] == {
        "document_count": 2,
        "headers": {
            "authHeader": "<redacted>",
            "proxyAuthorization": "<redacted>",
        },
    }
    assert payload["acknowledgement"] == {
        "acknowledged": False,
        "acknowledged_at": None,
    }
    assert payload["lineage"] == {
        "root_operation_id": "terminal-for-browser",
        "retry_of_operation_id": None,
        "retried_by_operation_id": None,
        "attempt": 1,
    }
    assert rejected_ack.status_code == 403
    assert acknowledged.status_code == 200
    assert acknowledged.json()["acknowledgement"]["acknowledged"] is True
    acknowledgement_event = acknowledged.json()["events"][-1]
    assert acknowledgement_event["message"] == "acknowledged"
    assert acknowledgement_event["payload"] == {"action": "acknowledged"}
    assert rejected_cost.status_code == 422
    assert "again" in rejected_cost.json()["detail"]
    assert rejected_csrf.status_code == 403
    assert retried.status_code == 202
    assert repeated.status_code == 202
    assert repeated.json()["operation"]["id"] == retried.json()["operation"]["id"]
    retry_id = retried.json()["operation"]["id"]
    assert source_after_retry.json()["lineage"]["retried_by_operation_id"] == retry_id
    retry_event = source_after_retry.json()["events"][-1]
    assert retry_event["message"] == "retried"
    assert retry_event["payload"] == {
        "action": "retried",
        "retried_by_operation_id": retry_id,
    }
    assert retry_detail.json()["lineage"] == {
        "root_operation_id": "terminal-for-browser",
        "retry_of_operation_id": "terminal-for-browser",
        "retried_by_operation_id": None,
        "attempt": 2,
    }
    assert retry_detail.json()["request"]["api_key"] == "<redacted>"


def test_terminal_operation_events_resume_after_last_event_id() -> None:
    factory = _sqlite_memory_factory()
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="terminal-operation",
            kind=OperationKind.FORECAST,
            idempotency_key="terminal-operation-key",
            request={"market": _MARKET},
        )
        repository.claim_next()
        repository.record_stage(
            "terminal-operation",
            stage_name="market_ingestion",
            status=StageStatus.COMPLETED,
        )
        repository.mark_succeeded(
            "terminal-operation",
            result={"run_id": "run-terminal"},
        )
        repository.acknowledge_terminal("terminal-operation")

    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    with _client(factory, manager=manager) as client:
        response = client.get(
            "/api/v1/operations/terminal-operation/events",
            headers={"Last-Event-ID": "2"},
        )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    event_ids = [
        int(line.removeprefix("id: "))
        for line in response.text.splitlines()
        if line.startswith("id: ")
    ]
    event_payloads = [
        json.loads(line.removeprefix("data: "))
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]
    assert event_ids == [3, 4, 5]
    assert event_payloads[0]["kind"] == "operation.stage"
    assert event_payloads[0]["message"] == "completed"
    assert event_payloads[1]["status"] == "succeeded"
    assert event_payloads[2]["status"] == "succeeded"
    assert event_payloads[2]["message"] == "acknowledged"
    assert event_payloads[2]["payload"] == {"action": "acknowledged"}


class _DormantForecastOperationManager(ForecastOperationManager):
    async def start(self) -> None:
        return

    async def stop(self) -> None:
        return


class _BusyForecastOperationManager(ForecastOperationManager):
    async def start(self) -> None:
        raise OperationBusyError("lease is already held")


def _no_blockers(
    _: ReadinessService,
    *,
    forecast_engine: ForecastEngineChoice,
    research_engine: ResearchEngineChoice,
) -> tuple[str, ...]:
    del forecast_engine, research_engine
    return ()


def _blocked(
    _: ReadinessService,
    *,
    forecast_engine: ForecastEngineChoice,
    research_engine: ResearchEngineChoice,
) -> tuple[str, ...]:
    del forecast_engine, research_engine
    return ("credentials disappeared",)


def _client(
    factory: sessionmaker[Session],
    *,
    manager: ForecastOperationManager,
) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token=_CSRF_TOKEN,
            ),
            operation_manager=manager,
        ),
        base_url="http://testserver",
    )


def _mutation_headers() -> dict[str, str]:
    return {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }


def _settings() -> Settings:
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
        }
    )


def _sqlite_memory_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)
