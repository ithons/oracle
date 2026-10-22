from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

import httpx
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
from oracle.config import (
    GEMINI_MODEL,
    GEMINI_THINKING_LEVEL,
    DatabaseSettings,
    Settings,
    load_settings,
)
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, StageStatus
from oracle.market.kalshi_client import KalshiClientError
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderName,
    ProviderOperation,
    ProviderTerminalStatus,
    RedactedProviderStartMetadata,
)
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.provider_receipts import (
    ProviderAttemptReceiptRepository,
    ProviderTerminalAppendResult,
)
from oracle.persistence.repositories import (
    ForecastRunRepository,
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.services.campaign_errors import (
    CampaignDispatchBlockedError,
    CampaignJobRejectedError,
    CampaignMandatePinError,
)
from oracle.services.execution import OperationBusyError
from oracle.services.experiments import (
    ExperimentIncompleteUsageReceipt,
    ExperimentObservedUsage,
)
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastService,
)
from oracle.services.preflight import (
    ForecastPreflight,
    forecast_authorization_fingerprint,
    forecast_question_from_preflight,
)
from oracle.services.readiness import ReadinessService
from oracle.tools.schemas import ToolCostCeilingError

_CSRF_TOKEN = "jobs-test-csrf-token"
_MARKET = "KXABC-26DEC31-T1"
_CAMPAIGN_KEY = "campaign-forecast-job-1"


@pytest.mark.asyncio
async def test_manager_submission_is_idempotent_and_rejects_competing_work(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight_service = _StaticForecastPreflightService(_forecast_preflight())
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    authorization = _manager_authorization(preflight_service.current)

    with pytest.raises(OperationStateError, match="provider envelope confirmation"):
        await manager.submit_forecast(
            market=_MARKET,
            **authorization,
            idempotency_key="forecast-unconfirmed",
            confirm_live_cost=False,
        )
    submitted = await manager.submit_forecast(
        market=_MARKET,
        **authorization,
        idempotency_key="forecast-request-one",
        confirm_live_cost=True,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
    repeated = await manager.submit_forecast(
        market=_MARKET,
        **authorization,
        idempotency_key="forecast-request-one",
        confirm_live_cost=True,
    )

    assert repeated.operation_id == submitted.operation_id
    assert repeated.request["market"] == _MARKET
    assert repeated.request["config_fingerprint"] == "a" * 64
    assert repeated.request["authorization_fingerprint"] == (
        preflight_service.current.authorization_fingerprint
    )
    assert repeated.request["preflight_hash"] == sha256_json(
        preflight_service.current.model_dump(mode="json")
    )
    assert repeated.request["gemini_call_ceiling"] == 16
    assert repeated.request["gemini_provider_request_ceiling"] == 48
    assert repeated.request["firecrawl_credit_ceiling"] == 14
    assert repeated.request["authorized_preflight"] == (
        preflight_service.current.model_dump(mode="json")
    )
    with pytest.raises(OperationStateError, match="different operation"):
        await manager.submit_forecast(
            market="KXOTHER-26DEC31-T1",
            **authorization,
            idempotency_key="forecast-request-one",
            confirm_live_cost=True,
        )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    with pytest.raises(OperationBusyError, match="already running work"):
        await manager.submit_forecast(
            market="KXOTHER-26DEC31-T1",
            **authorization,
            idempotency_key="forecast-request-two",
            confirm_live_cost=True,
        )

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        assert len(repository.list_operations()) == 1
        assert len(repository.list_events(submitted.operation_id)) == 1


@pytest.mark.asyncio
async def test_paid_service_derives_contract_validator_from_browser_operation(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight = _forecast_preflight()
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=_StaticForecastPreflightService(preflight),
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    submitted = await manager.submit_forecast(
        market=_MARKET,
        **_manager_authorization(preflight),
        idempotency_key="forecast-derived-validator",
        confirm_live_cost=True,
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    request = ForecastRequest(
        market=_MARKET,
        question_validator=lambda question: None,
        expected_config_fingerprint=preflight.config_fingerprint,
        operation_id=submitted.operation_id,
    )
    validator = ForecastService(
        _settings(),
        session_factory=factory,
    )._validate_paid_operation(
        request,
        market_ticker=_MARKET,
        execution_mode=RunExecutionMode.LIVE,
        requested_run_id=f"run_{submitted.operation_id.removeprefix('op_')}",
        require_link=False,
    )
    expected = forecast_question_from_preflight(preflight)
    validator(expected)

    with pytest.raises(ForecastRequestError, match="contract changed"):
        validator(expected.model_copy(update={"title": "Substituted contract"}))


@pytest.mark.asyncio
async def test_manager_rejects_an_exact_preflight_change_before_queueing(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    displayed = _forecast_preflight()
    preflight_service = _StaticForecastPreflightService(displayed)
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    preflight_service.current = ForecastPreflight.model_validate(
        {
            **displayed.model_dump(mode="python"),
            "confirmation_text": f"{displayed.confirmation_text} Changed.",
        }
    )

    with pytest.raises(OperationStateError, match="exact preflight changed"):
        await manager.submit_forecast(
            market=_MARKET,
            **_manager_authorization(displayed),
            idempotency_key="forecast-stale-preflight",
            confirm_live_cost=True,
        )

    with session_scope(factory) as session:
        assert OperationRepository(session).list_operations() == ()


@pytest.mark.asyncio
async def test_forecast_execution_rechecks_preflight_before_provider_work(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    displayed = _forecast_preflight()
    preflight_service = _StaticForecastPreflightService(displayed)
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )
    provider_service = _UnexpectedForecastService()
    monkeypatch.setattr(manager, "_service", provider_service)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    submitted = await manager.submit_forecast(
        market=_MARKET,
        **_manager_authorization(displayed),
        idempotency_key="forecast-execution-recheck",
        confirm_live_cost=True,
    )
    preflight_service.current = ForecastPreflight.model_validate(
        {
            **displayed.model_dump(mode="python"),
            "confirmation_text": f"{displayed.confirmation_text} Changed.",
        }
    )
    with session_scope(factory) as session:
        operation = OperationRepository(session).claim_next()
    assert operation is not None

    await manager._dispatch_operation(operation)

    assert not provider_service.prepare_called
    with session_scope(factory) as session:
        terminal = OperationRepository(session).get(submitted.operation_id)
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "OperationStateError"
    assert terminal.error_message == ("forecast exact preflight changed after confirmation")


@pytest.mark.asyncio
async def test_dead_worker_blocks_new_forecast_but_not_exact_idempotent_replay(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight = _forecast_preflight()
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=_StaticForecastPreflightService(preflight),
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    authorization = _manager_authorization(preflight)
    submitted = await manager.submit_forecast(
        market=_MARKET,
        **authorization,
        idempotency_key="forecast-before-worker-failure",
        confirm_live_cost=True,
    )
    manager._worker_started_once = True

    repeated = await manager.submit_forecast(
        market=_MARKET,
        **authorization,
        idempotency_key="forecast-before-worker-failure",
        confirm_live_cost=True,
    )
    with pytest.raises(OperationStateError, match="operation worker is not running"):
        await manager.submit_forecast(
            market=_MARKET,
            **authorization,
            idempotency_key="forecast-after-worker-failure",
            confirm_live_cost=True,
        )

    assert repeated.operation_id == submitted.operation_id


async def test_campaign_dispatch_pins_the_mandate_and_preflights_once(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight = _forecast_preflight()
    service = _StaticForecastPreflightService(preflight)
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=service,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    monkeypatch.setattr("oracle.api.jobs.current_mandate_fingerprint", lambda _s: "c" * 64)

    with pytest.raises(CampaignMandatePinError):
        await manager.submit_campaign_forecast(
            job_id="job-1",
            market=_MARKET,
            expected_config_fingerprint="d" * 64,
            idempotency_key=_CAMPAIGN_KEY,
        )
    assert service.calls == []
    record = await manager.submit_campaign_forecast(
        job_id="job-1",
        market=_MARKET,
        expected_config_fingerprint="c" * 64,
        idempotency_key=_CAMPAIGN_KEY,
    )
    replay = await manager.submit_campaign_forecast(
        job_id="job-1",
        market=_MARKET,
        expected_config_fingerprint="c" * 64,
        idempotency_key=_CAMPAIGN_KEY,
    )

    assert service.calls == [_MARKET]
    assert replay.operation_id == record.operation_id
    # The operation pins the full preflight, credentials included, for its lifetime.
    assert record.request["config_fingerprint"] == preflight.config_fingerprint
    assert record.request["preflight_hash"] == sha256_json(preflight.model_dump(mode="json"))
    with pytest.raises(OperationBusyError):
        await manager.submit_campaign_forecast(
            job_id="job-2",
            market=_MARKET,
            expected_config_fingerprint="c" * 64,
            idempotency_key="campaign-forecast-job-2",
        )


async def test_campaign_dispatch_separates_global_blocks_from_job_rejections(
    monkeypatch: MonkeyPatch,
) -> None:
    blocked = _forecast_preflight().model_copy(
        update={"ready": False, "authorization_fingerprint": None, "blockers": ("closed",)}
    )
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=_sqlite_memory_factory(),
        forecast_preflight_service=_StaticForecastPreflightService(blocked),
    )
    monkeypatch.setattr("oracle.api.jobs.current_mandate_fingerprint", lambda _s: "c" * 64)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
    with pytest.raises(CampaignDispatchBlockedError, match="credentials disappeared"):
        await manager.submit_campaign_forecast(
            job_id="job-1",
            market=_MARKET,
            expected_config_fingerprint="c" * 64,
            idempotency_key=_CAMPAIGN_KEY,
        )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)

    with pytest.raises(CampaignJobRejectedError, match="closed"):
        await manager.submit_campaign_forecast(
            job_id="job-1",
            market=_MARKET,
            expected_config_fingerprint="c" * 64,
            idempotency_key=_CAMPAIGN_KEY,
        )


class _FailingForecastPreflightService:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def inspect(self, market_input: str) -> ForecastPreflight:
        del market_input
        raise self.error


def _transport_failure() -> KalshiClientError:
    try:
        raise KalshiClientError("Kalshi request failed: timeout") from httpx.ConnectTimeout(
            "timeout"
        )
    except KalshiClientError as exc:
        return exc


@pytest.mark.parametrize(
    ("error", "blocked"),
    [
        (KalshiClientError("rate limited", status_code=429), True),
        (KalshiClientError("upstream down", status_code=503), True),
        (_transport_failure(), True),
        (KalshiClientError("no such market", status_code=404), False),
        (KalshiClientError("Kalshi market response does not contain a market object"), False),
    ],
)
async def test_campaign_preflight_keeps_jobs_queued_through_an_exchange_outage(
    monkeypatch: MonkeyPatch, error: KalshiClientError, blocked: bool
) -> None:
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=_sqlite_memory_factory(),
        forecast_preflight_service=_FailingForecastPreflightService(error),
    )
    monkeypatch.setattr("oracle.api.jobs.current_mandate_fingerprint", lambda _s: "c" * 64)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    expected = CampaignDispatchBlockedError if blocked else CampaignJobRejectedError

    with pytest.raises(expected):
        await manager.submit_campaign_forecast(
            job_id="job-1",
            market=_MARKET,
            expected_config_fingerprint="c" * 64,
            idempotency_key=_CAMPAIGN_KEY,
        )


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
            created_at=started_at - timedelta(seconds=1),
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


@pytest.mark.asyncio
async def test_manager_retries_only_after_fresh_envelope_confirmation(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight_service = _StaticForecastPreflightService(_forecast_preflight())
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    authorization = _manager_authorization(preflight_service.current)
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

    with pytest.raises(OperationStateError, match="provider envelope confirmation"):
        await manager.retry_forecast(
            "failed-forecast",
            **authorization,
            idempotency_key="failed-forecast-retry",
            confirm_live_cost=False,
        )
    with session_scope(factory) as session:
        assert len(OperationRepository(session).list_operations()) == 1

    retry = await manager.retry_forecast(
        "failed-forecast",
        **authorization,
        idempotency_key="failed-forecast-retry",
        confirm_live_cost=True,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
    repeated = await manager.retry_forecast(
        "failed-forecast",
        **authorization,
        idempotency_key="failed-forecast-retry",
        confirm_live_cost=True,
    )

    assert retry.operation_id == repeated.operation_id
    assert retry.retry_of_operation_id == "failed-forecast"
    assert retry.request["confirmation_generation"] == 1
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
async def test_experiment_execution_rechecks_server_readiness_before_providers(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    coordinator = _UnexpectedExperimentCoordinator()
    monkeypatch.setattr(manager, "_experiment_operations", coordinator)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="blocked-experiment-execution",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="blocked-experiment-key",
            request={"catalog_id": "experiment-test"},
        )
        operation = repository.claim_next()
    assert operation is not None

    await manager._dispatch_operation(operation)

    assert not coordinator.execute_called
    with session_scope(factory) as session:
        terminal = OperationRepository(session).get(operation.operation_id)
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "OperationStateError"
    assert terminal.error_message == "Experiment execution blocked: credentials disappeared"


@pytest.mark.asyncio
@pytest.mark.parametrize("receipt_config", ("a" * 64, "c" * 64))
async def test_fatal_experiment_operation_persists_sanitized_usage_receipt(
    monkeypatch: MonkeyPatch,
    receipt_config: str,
) -> None:
    factory = _sqlite_memory_factory()
    receipt = ExperimentIncompleteUsageReceipt(
        catalog_id="experiment-test",
        config_fingerprint=receipt_config,
        authorization_fingerprint="b" * 64,
        requested_markets=1,
        observed_usage=ExperimentObservedUsage(
            complete=False,
            gemini_calls=1,
            gemini_provider_requests=1,
            firecrawl_search_requests=1,
            firecrawl_scrape_requests=0,
            firecrawl_reported_or_estimated_credits=99,
        ),
    )
    fatal = ToolCostCeilingError(
        "Firecrawl search exceeded its authorized credit ceiling: 99 > 2",
        provider="firecrawl",
        operation="search",
        credits_used=99,
        estimated_credits=2,
    )
    fatal.__dict__["oracle_experiment_usage_receipt"] = receipt
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    monkeypatch.setattr(
        manager,
        "_experiment_operations",
        _IncompleteUsageExperimentCoordinator(fatal),
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="fatal-experiment",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="fatal-experiment-key",
            request={
                "catalog_id": "experiment-test",
                "config_fingerprint": "a" * 64,
                "authorization_fingerprint": "b" * 64,
                "market_count": 1,
            },
        )
        operation = repository.claim_next()
    assert operation is not None

    await manager._dispatch_operation(operation)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get(operation.operation_id)
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "ToolCostCeilingError"
    assert terminal.error_message == str(fatal)
    assert terminal.result == (
        receipt.model_dump(mode="json") if receipt_config == "a" * 64 else None
    )


@pytest.mark.asyncio
async def test_cancelled_experiment_operation_persists_sanitized_usage_receipt(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    receipt = ExperimentIncompleteUsageReceipt(
        catalog_id="experiment-test",
        config_fingerprint="a" * 64,
        authorization_fingerprint="b" * 64,
        requested_markets=2,
        observed_usage=ExperimentObservedUsage(
            complete=False,
            gemini_calls=3,
            gemini_provider_requests=4,
            firecrawl_search_requests=1,
            firecrawl_scrape_requests=2,
            firecrawl_reported_or_estimated_credits=5,
        ),
    )
    cancelled = asyncio.CancelledError()
    cancelled.__dict__["oracle_experiment_usage_receipt"] = receipt
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    monkeypatch.setattr(
        manager,
        "_experiment_operations",
        _IncompleteUsageExperimentCoordinator(cancelled),
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="cancelled-experiment",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="cancelled-experiment-key",
            request={
                "catalog_id": "experiment-test",
                "config_fingerprint": "a" * 64,
                "authorization_fingerprint": "b" * 64,
                "market_count": 2,
            },
        )
        operation = repository.claim_next()
    assert operation is not None

    await manager._dispatch_operation(operation)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get(operation.operation_id)
    assert terminal is not None
    assert terminal.status is OperationStatus.CANCELLED
    assert terminal.result == receipt.model_dump(mode="json")


@pytest.mark.asyncio
async def test_manager_shutdown_interrupts_experiment_with_usage_receipt(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    receipt = ExperimentIncompleteUsageReceipt(
        catalog_id="experiment-stop",
        config_fingerprint="a" * 64,
        authorization_fingerprint="b" * 64,
        requested_markets=2,
        observed_usage=ExperimentObservedUsage(
            complete=False,
            gemini_calls=3,
            gemini_provider_requests=4,
            firecrawl_search_requests=1,
            firecrawl_scrape_requests=2,
            firecrawl_reported_or_estimated_credits=5,
        ),
    )
    coordinator = _ShutdownExperimentCoordinator(receipt)
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    monkeypatch.setattr(manager, "_experiment_operations", coordinator)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    await manager.start()
    try:
        with session_scope(factory) as session:
            OperationRepository(session).submit(
                operation_id="stopped-experiment",
                kind=OperationKind.EXPERIMENT,
                idempotency_key="stopped-experiment-key",
                request={
                    "catalog_id": receipt.catalog_id,
                    "config_fingerprint": receipt.config_fingerprint,
                    "authorization_fingerprint": receipt.authorization_fingerprint,
                    "market_count": receipt.requested_markets,
                },
            )
        manager._wake.set()
        await asyncio.wait_for(coordinator.started.wait(), timeout=1.0)
    finally:
        await manager.stop()

    with session_scope(factory) as session:
        repository = OperationRepository(session)
        terminal = repository.get("stopped-experiment")
        events = repository.list_events("stopped-experiment", limit=None)

    expected_result = receipt.model_dump(mode="json")
    assert terminal is not None
    assert terminal.status is OperationStatus.INTERRUPTED
    assert terminal.error_type == "ProcessInterrupted"
    assert terminal.result == expected_result
    assert events[-1].operation_status is OperationStatus.INTERRUPTED
    assert events[-1].payload["result_hash"] == sha256_json(expected_result)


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
async def test_manager_start_closes_provider_starts_before_interruption(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    start = _seed_open_provider_starts(factory)[0]
    recovered_at = datetime.now(UTC)
    reconcile_observations: list[tuple[ProviderAttemptStart, ...]] = []
    original_reconcile = OperationRepository.reconcile_interrupted

    def observe_reconciliation(
        repository: OperationRepository,
        *,
        interrupted_at: datetime | None = None,
    ) -> tuple[OperationRecord, ...]:
        reconcile_observations.append(
            ProviderAttemptReceiptRepository(repository._session).list_open_starts()
        )
        return original_reconcile(repository, interrupted_at=interrupted_at)

    monkeypatch.setattr(OperationRepository, "reconcile_interrupted", observe_reconciliation)
    monkeypatch.setattr("oracle.api.jobs.utc_now", lambda: recovered_at)
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)

    await manager.start()
    await manager.stop()

    with session_scope(factory) as session:
        receipt = ProviderAttemptReceiptRepository(session).get_terminal(start.identity.attempt_id)
        operation = OperationRepository(session).get(start.owner_operation_id)

    assert reconcile_observations[0] == ()
    assert receipt is not None
    assert receipt.terminal_status is ProviderTerminalStatus.CRASHED
    assert receipt.recorded_at == recovered_at
    assert operation is not None
    assert operation.status is OperationStatus.INTERRUPTED
    assert operation.completed_at == recovered_at


@pytest.mark.asyncio
async def test_manager_start_provider_recovery_is_idempotent() -> None:
    factory = _sqlite_memory_factory()
    start = _seed_open_provider_starts(factory)[0]
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)

    await manager.start()
    await manager.stop()
    with session_scope(factory) as session:
        first = ProviderAttemptReceiptRepository(session).get_record(start.identity.attempt_id)

    await manager.start()
    await manager.stop()
    with session_scope(factory) as session:
        repeated = ProviderAttemptReceiptRepository(session).get_record(start.identity.attempt_id)

    assert first is not None
    assert first.receipt is not None
    assert repeated == first


@pytest.mark.asyncio
async def test_manager_start_rolls_back_partial_provider_recovery(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    starts = _seed_open_provider_starts(factory, count=2)
    manager = ForecastOperationManager(settings=_settings(), session_factory=factory)
    original_append = ProviderAttemptReceiptRepository.append_terminal
    append_calls = 0

    def fail_second_append(
        repository: ProviderAttemptReceiptRepository,
        receipt: ProviderAttemptReceipt,
    ) -> ProviderTerminalAppendResult:
        nonlocal append_calls
        append_calls += 1
        if append_calls == 2:
            raise RuntimeError("simulated crash-receipt persistence failure")
        return original_append(repository, receipt)

    monkeypatch.setattr(
        ProviderAttemptReceiptRepository,
        "append_terminal",
        fail_second_append,
    )

    with pytest.raises(RuntimeError, match="simulated crash-receipt persistence failure"):
        await manager.start()

    with session_scope(factory) as session:
        receipts = ProviderAttemptReceiptRepository(session)
        operation = OperationRepository(session).get(starts[0].owner_operation_id)
        assert {start.identity.attempt_id for start in receipts.list_open_starts()} == {
            start.identity.attempt_id for start in starts
        }
        assert all(receipts.get_terminal(start.identity.attempt_id) is None for start in starts)
    assert operation is not None
    assert operation.status is OperationStatus.RUNNING

    monkeypatch.setattr(
        ProviderAttemptReceiptRepository,
        "append_terminal",
        original_append,
    )
    await manager.start()
    await manager.stop()


@pytest.mark.asyncio
async def test_worker_recovers_an_unhandled_operation_failure(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight_service = _StaticForecastPreflightService(_forecast_preflight())
    manager = ForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )

    async def fail_execution(_: OperationRecord) -> None:
        raise RuntimeError("terminal handler failed")

    monkeypatch.setattr(manager, "_execute_forecast", fail_execution)
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    await manager.start()
    submitted = await manager.submit_forecast(
        market=_MARKET,
        **_manager_authorization(preflight_service.current),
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
    assert listed.json()["total"] == 1
    assert listed.json()["limit"] == 100
    assert listed.json()["offset"] == 0
    assert datetime.fromisoformat(listed.json()["snapshot_at"]).tzinfo is not None
    assert detail.status_code == 200
    assert detail.json()["status"] == "queued"
    worker_check = next(
        check for check in readiness.json()["checks"] if check["id"] == "operation_worker"
    )
    assert worker_check["status"] == "blocked"
    assert "lease is already held" in worker_check["detail"]


def test_operation_history_reports_truthful_pagination() -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        for index in range(4):
            repository.submit(
                operation_id=f"paginated-operation-{index}",
                kind=OperationKind.REPLAY,
                idempotency_key=f"paginated-operation-key-{index}",
                request={"catalog_id": f"dataset-{index}"},
                created_at=datetime(2026, 7, 30, 14, index, tzinfo=UTC),
            )

    with _client(factory, manager=manager) as client:
        response = client.get("/api/v1/operations", params={"limit": 2, "offset": 1})

    assert response.status_code == 200
    payload = response.json()
    assert payload["total"] == 4
    assert payload["limit"] == 2
    assert payload["offset"] == 1
    assert [operation["id"] for operation in payload["operations"]] == [
        "paginated-operation-2",
        "paginated-operation-1",
    ]


def test_operation_history_filters_kind_and_status_before_pagination() -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    created_at = datetime(2026, 7, 30, 14, 0, tzinfo=UTC)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="failed-forecast",
            kind=OperationKind.FORECAST,
            idempotency_key="failed-forecast-key",
            request={"market": _MARKET},
            created_at=created_at,
        )
        repository.submit(
            operation_id="queued-replay",
            kind=OperationKind.REPLAY,
            idempotency_key="queued-replay-key",
            request={"catalog_id": "example"},
            created_at=created_at + timedelta(seconds=1),
        )
        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=2))
        assert claimed is not None
        repository.mark_failed(
            claimed.operation_id,
            error_type="FixtureFailure",
            error_message="expected test failure",
            failed_at=created_at + timedelta(seconds=3),
        )

    with _client(factory, manager=manager) as client:
        filtered = client.get(
            "/api/v1/operations",
            params={"kind": "forecast", "status": "failed", "limit": 1},
        )
        empty = client.get(
            "/api/v1/operations",
            params={"kind": "replay", "status": "failed"},
        )
        invalid = client.get(
            "/api/v1/operations",
            params={"status": "unknown"},
        )

    assert filtered.status_code == 200
    assert filtered.json()["total"] == 1
    assert [item["id"] for item in filtered.json()["operations"]] == ["failed-forecast"]
    assert empty.status_code == 200
    assert empty.json()["total"] == 0
    assert empty.json()["operations"] == []
    assert invalid.status_code == 422


def test_operation_history_snapshot_excludes_later_insertions() -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        for index in range(4):
            repository.submit(
                operation_id=f"snapshot-operation-{index}",
                kind=OperationKind.REPLAY,
                idempotency_key=f"snapshot-operation-key-{index}",
                request={"catalog_id": f"dataset-{index}"},
                created_at=datetime(2026, 7, 30, 14, index, tzinfo=UTC),
            )

    with _client(factory, manager=manager) as client:
        first = client.get("/api/v1/operations", params={"limit": 2})
        assert first.status_code == 200
        snapshot_at = first.json()["snapshot_at"]
        with session_scope(factory) as session:
            OperationRepository(session).submit(
                operation_id="operation-after-snapshot",
                kind=OperationKind.REPLAY,
                idempotency_key="operation-after-snapshot-key",
                request={"catalog_id": "later-dataset"},
                created_at=datetime.fromisoformat(snapshot_at) + timedelta(microseconds=1),
            )
        second = client.get(
            "/api/v1/operations",
            params={"limit": 2, "offset": 2, "snapshot_at": snapshot_at},
        )

    assert second.status_code == 200
    payload = second.json()
    assert payload["snapshot_at"] == snapshot_at
    assert payload["total"] == 4
    assert [operation["id"] for operation in payload["operations"]] == [
        "snapshot-operation-1",
        "snapshot-operation-0",
    ]


def test_filtered_operation_snapshot_replays_later_status_changes() -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    created_at = datetime(2026, 7, 30, 14, 0, tzinfo=UTC)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="status-snapshot-operation",
            kind=OperationKind.REPLAY,
            idempotency_key="status-snapshot-operation-key",
            request={"catalog_id": "snapshot"},
            created_at=created_at,
        )
        claimed = repository.claim_next(started_at=created_at + timedelta(seconds=1))
        assert claimed is not None

    with _client(factory, manager=manager) as client:
        first = client.get(
            "/api/v1/operations",
            params={"status": "running"},
        )
        assert first.status_code == 200
        snapshot_at = first.json()["snapshot_at"]
        with session_scope(factory) as session:
            OperationRepository(session).mark_failed(
                "status-snapshot-operation",
                error_type="LaterFailure",
                error_message="failed after the response snapshot",
                failed_at=datetime.fromisoformat(snapshot_at) + timedelta(microseconds=1),
            )
        historical = client.get(
            "/api/v1/operations",
            params={"status": "running", "snapshot_at": snapshot_at},
        )
        historical_failed = client.get(
            "/api/v1/operations",
            params={"status": "failed", "snapshot_at": snapshot_at},
        )

    assert historical.status_code == 200
    assert historical.json()["total"] == 1
    assert historical.json()["operations"][0]["status"] == "running"
    assert historical_failed.status_code == 200
    assert historical_failed.json()["total"] == 0


def test_operation_history_rejects_future_snapshot() -> None:
    factory = _sqlite_memory_factory()
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
    )
    future = datetime.now(UTC) + timedelta(days=1)

    with _client(factory, manager=manager) as client:
        response = client.get(
            "/api/v1/operations",
            params={"snapshot_at": future.isoformat()},
        )

    assert response.status_code == 422
    assert response.json()["detail"] == "snapshot_at cannot be in the future"


def test_forecast_api_matches_browser_contract_without_live_execution(
    monkeypatch: MonkeyPatch,
) -> None:
    factory = _sqlite_memory_factory()
    preflight_service = _StaticForecastPreflightService(_forecast_preflight())
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
    )
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    headers = _mutation_headers()
    body = {
        "market": _MARKET,
        **_api_authorization(preflight_service.current),
        "idempotency_key": "browser-forecast-one",
        "confirm_live_cost": True,
    }

    with _client(factory, manager=manager) as client:
        submitted = client.post("/api/v1/forecasts", json=body, headers=headers)
        monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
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
    preflight_service = _StaticForecastPreflightService(_forecast_preflight())
    manager = _DormantForecastOperationManager(
        settings=_settings(),
        session_factory=factory,
        forecast_preflight_service=preflight_service,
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
    monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _no_blockers)
    headers = _mutation_headers()
    retry_body = {
        **_api_authorization(preflight_service.current),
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
        monkeypatch.setattr(ReadinessService, "paid_forecast_blockers", _blocked)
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
    assert "api_key" not in retry_detail.json()["request"]
    assert retry_detail.json()["request"]["confirmation_generation"] == 1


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


class _StaticForecastPreflightService:
    def __init__(self, preflight: ForecastPreflight) -> None:
        self.current = preflight
        self.calls: list[str] = []

    async def inspect(self, market_input: str) -> ForecastPreflight:
        self.calls.append(market_input)
        return self.current


class _UnexpectedForecastService:
    def __init__(self) -> None:
        self.prepare_called = False

    def prepare(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.prepare_called = True
        raise AssertionError("forecast provider preparation must remain unreachable")


class _UnexpectedExperimentCoordinator:
    def __init__(self) -> None:
        self.execute_called = False

    async def execute(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.execute_called = True
        raise AssertionError("experiment providers must remain unreachable")


class _IncompleteUsageExperimentCoordinator:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    async def execute(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        raise self.error

    def complete(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        raise AssertionError("incomplete experiment execution must not complete")


class _ShutdownExperimentCoordinator:
    def __init__(self, receipt: ExperimentIncompleteUsageReceipt) -> None:
        self.receipt = receipt
        self.started = asyncio.Event()

    async def execute(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError as exc:
            exc.__dict__["oracle_experiment_usage_receipt"] = self.receipt
            raise

    def complete(self, *args: object, **kwargs: object) -> None:
        del args, kwargs
        raise AssertionError("interrupted experiment execution must not complete")


def _forecast_preflight() -> ForecastPreflight:
    base = ForecastPreflight(
        requested_market=_MARKET,
        market_ticker=_MARKET,
        event_ticker="KXABC-26DEC31",
        title="Will the condition be met?",
        proposition="The condition is met by December 31, 2026.",
        resolution_criteria="Resolves Yes if the condition is met.",
        settlement_sources=("Official source",),
        close_time=datetime(2026, 12, 31, 23, 0, tzinfo=UTC),
        expected_expiration_time=datetime(2027, 1, 1, tzinfo=UTC),
        category="Economics",
        domain_tags=("economics",),
        sibling_markets=(),
        ambiguity_notes=(),
        config_fingerprint="a" * 64,
        provider="vertex",
        agent_count=2,
        agent_roster_fingerprint="b" * 64,
        max_retries=2,
        gemini_call_ceiling=16,
        gemini_provider_request_ceiling=48,
        ready=False,
        blockers=(),
        confirmation_text=(
            "This run can make 16 Gemini logical generation calls (48 provider HTTP "
            "attempts including retries), 4 Firecrawl searches, and 6 Firecrawl "
            "scrapes, using at most 14 Firecrawl credits before cache hits."
        ),
    )
    return ForecastPreflight.model_validate(
        {
            **base.model_dump(mode="python"),
            "ready": True,
            "authorization_fingerprint": forecast_authorization_fingerprint(base),
        }
    )


def _manager_authorization(preflight: ForecastPreflight) -> dict[str, str]:
    assert preflight.config_fingerprint is not None
    assert preflight.authorization_fingerprint is not None
    return {
        "expected_config_fingerprint": preflight.config_fingerprint,
        "expected_authorization_fingerprint": preflight.authorization_fingerprint,
        "expected_preflight_hash": sha256_json(preflight.model_dump(mode="json")),
    }


def _api_authorization(preflight: ForecastPreflight) -> dict[str, str]:
    assert preflight.config_fingerprint is not None
    assert preflight.authorization_fingerprint is not None
    return {
        "config_fingerprint": preflight.config_fingerprint,
        "authorization_fingerprint": preflight.authorization_fingerprint,
        "preflight_hash": sha256_json(preflight.model_dump(mode="json")),
    }


def _no_blockers(
    _: ReadinessService,
) -> tuple[str, ...]:
    return ()


def _blocked(
    _: ReadinessService,
) -> tuple[str, ...]:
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


def _seed_open_provider_starts(
    factory: sessionmaker[Session],
    *,
    count: int = 1,
) -> tuple[ProviderAttemptStart, ...]:
    base_time = datetime.now(UTC) - timedelta(minutes=1)
    owner_operation_id = "provider-recovery-operation"
    run_id = "provider-recovery-run"
    scope_hash = sha256_json({"provider_recovery": owner_operation_id})
    request: dict[str, JsonValue] = {
        "market": _MARKET,
        "authorization_fingerprint": scope_hash,
        "provider": "vertex",
        "model": GEMINI_MODEL,
        "thinking_level": GEMINI_THINKING_LEVEL,
        "max_retries": 2,
        "gemini_call_ceiling": count,
        "gemini_provider_request_ceiling": 3 * count,
        "firecrawl_search_request_ceiling": 1,
        "firecrawl_scrape_request_ceiling": 1,
        "firecrawl_credit_ceiling": 3,
        "uses_live_gemini": True,
        "uses_firecrawl": True,
        "uses_network": True,
        "live_cost_confirmed": True,
        "confirmation_generation": 1,
    }
    starts = tuple(
        ProviderAttemptStart(
            identity=ProviderAttemptIdentity.from_idempotency_key(
                f"provider-recovery-attempt-{index}"
            ),
            owner_operation_id=owner_operation_id,
            run_id=run_id,
            provider=ProviderName.VERTEX,
            model=GEMINI_MODEL,
            provider_operation=ProviderOperation.GENERATE_CONTENT,
            authorization=ProviderAuthorization(
                scope_hash=scope_hash,
                request_limit=3,
            ),
            authorized_at=base_time + timedelta(seconds=1),
            started_at=base_time + timedelta(seconds=2),
            recorded_at=base_time + timedelta(seconds=3),
            metadata=RedactedProviderStartMetadata(
                region="global",
                thinking_level=GEMINI_THINKING_LEVEL,
            ),
        )
        for index in range(count)
    )
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id=run_id,
            requested_market=_MARKET,
            config_hash="a" * 64,
            started_at=base_time,
        )
        operations = OperationRepository(session)
        operations.submit(
            operation_id=owner_operation_id,
            kind=OperationKind.FORECAST,
            idempotency_key="provider-recovery-operation-key",
            request=request,
            run_id=run_id,
            created_at=base_time,
        )
        assert operations.claim_next(started_at=base_time) is not None
        receipts = ProviderAttemptReceiptRepository(session)
        for start in starts:
            assert receipts.reserve_start(start).created
    return starts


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
