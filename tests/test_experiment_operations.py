from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Literal

import pytest
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.experiment_operations import (
    ExperimentOperationCoordinator,
    ExperimentOperationService,
    ExperimentServiceFactory,
    _validate_cost_boundary,
    _validate_execution_result,
    _validate_summary_identity,
)
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, StorageSettings, load_settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.experiments.edge_audit import (
    EdgeAuditCompletedMarket,
    EdgeAuditFailure,
    EdgeAuditForecastExecution,
    EdgeAuditMarketSpec,
    EdgeAuditProgress,
    build_experiment_summary,
    record_from_result,
)
from oracle.llm.provider import LLMCallRecord
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ArtifactRow, OperationStatus
from oracle.persistence.repositories import (
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.services.experiments import (
    EdgeAuditSummaryArtifact,
    ExperimentAuthorizationChangedError,
    ExperimentCatalogEntry,
    ExperimentCatalogError,
    ExperimentConfigChangedError,
    ExperimentExecutionReceipt,
    ExperimentExecutionResult,
    ExperimentIncompleteUsageReceipt,
    ExperimentMarketAvailability,
    ExperimentObservedUsage,
    ExperimentPreflight,
    ExperimentProviderContractError,
    derive_observed_usage,
    experiment_incomplete_usage_receipt,
    experiment_run_id,
)
from oracle.services.readiness import ReadinessService

_CSRF_TOKEN = "experiment-operation-csrf-token"


@pytest.fixture(autouse=True)
def _application_default_credentials(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    # Readiness fails paid work without an ADC file; these tests never bind it.
    credentials = tmp_path / "application_default_credentials.json"
    credentials.write_text("{}", encoding="utf-8")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(credentials))
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "test-project")
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")


_CATALOG_ID = "experiment_test_catalog"
_CONFIG_FINGERPRINT = "a" * 64
_RUNTIME_CONFIG_FINGERPRINT = "e" * 64
_MARKET_CONTRACT_FINGERPRINT = "c" * 64
_TICKER = "KXTEST-26DEC31-T1"


def _authorization_fingerprint(
    config_fingerprint: str,
    *,
    runtime_config_fingerprint: str = _RUNTIME_CONFIG_FINGERPRINT,
) -> str:
    return sha256_json(
        {
            "catalog_id": _CATALOG_ID,
            "config_fingerprint": config_fingerprint,
            "tickers": [_TICKER],
            "provider": "vertex",
            "model": "gemini-3.6-flash",
            "thinking_level": "high",
            "agent_count": 1,
            "agent_roster_fingerprint": "f" * 64,
            "runtime_config_fingerprint": runtime_config_fingerprint,
            "market_contract_fingerprints": [_MARKET_CONTRACT_FINGERPRINT],
            "max_retries": 2,
            "gemini_calls_per_market": 6,
            "gemini_call_ceiling": 6,
            "gemini_provider_request_ceiling": 18,
            "firecrawl_search_request_ceiling": 4,
            "firecrawl_scrape_request_ceiling": 6,
            "firecrawl_credit_ceiling": 14,
        }
    )


_AUTHORIZATION_FINGERPRINT = _authorization_fingerprint(_CONFIG_FINGERPRINT)


def test_experiment_api_requires_exact_preflight_and_explicit_confirmation(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = DormantExperimentManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=manager,
        repository_root=tmp_path,
    )

    with TestClient(app, base_url="http://testserver") as client:
        catalog = client.get("/api/v1/experiments/catalog")
        rejected_preflight = client.post(
            "/api/v1/experiments/preflight",
            json={"catalog_id": _CATALOG_ID},
        )
        preflight = client.post(
            "/api/v1/experiments/preflight",
            json={"catalog_id": _CATALOG_ID},
            headers=_mutation_headers(),
        )
        request = {
            "catalog_id": _CATALOG_ID,
            "config_fingerprint": _CONFIG_FINGERPRINT,
            "authorization_fingerprint": _AUTHORIZATION_FINGERPRINT,
            "preflight_hash": preflight.json()["preflight_hash"],
            "idempotency_key": "browser-experiment-one",
            "confirm_live_cost": True,
        }
        unconfirmed = client.post(
            "/api/v1/experiments",
            json={**request, "confirm_live_cost": False},
            headers=_mutation_headers(),
        )
        stale = client.post(
            "/api/v1/experiments",
            json={**request, "config_fingerprint": "0" * 64},
            headers=_mutation_headers(),
        )
        stale_preflight = client.post(
            "/api/v1/experiments",
            json={**request, "preflight_hash": "0" * 64},
            headers=_mutation_headers(),
        )
        submitted = client.post(
            "/api/v1/experiments",
            json=request,
            headers=_mutation_headers(),
        )
        monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _blocked)
        repeated = client.post(
            "/api/v1/experiments",
            json=request,
            headers=_mutation_headers(),
        )
        blocked_new = client.post(
            "/api/v1/experiments",
            json={**request, "idempotency_key": "browser-experiment-two"},
            headers=_mutation_headers(),
        )
        operation_id = submitted.json()["operation"]["id"]
        detail = client.get(f"/api/v1/operations/{operation_id}")

    assert catalog.status_code == 200
    assert catalog.json()["experiments"][0]["catalog_id"] == _CATALOG_ID
    assert rejected_preflight.status_code == 403
    assert preflight.status_code == 200
    assert preflight.json()["preflight"]["authorization_fingerprint"] == (
        _AUTHORIZATION_FINGERPRINT
    )
    assert preflight.json()["preflight_hash"] == sha256_json(preflight.json()["preflight"])
    assert unconfirmed.status_code == 422
    assert stale.status_code == 409
    assert "changed after preflight" in stale.json()["detail"]
    assert stale_preflight.status_code == 409
    assert "exact preflight changed" in stale_preflight.json()["detail"]
    assert submitted.status_code == 202
    assert repeated.status_code == 202
    assert blocked_new.status_code == 409
    assert "credentials disappeared" in blocked_new.json()["detail"]
    assert repeated.json()["operation"]["id"] == operation_id
    operation_request = detail.json()["request"]
    assert operation_request["config_fingerprint"] == _CONFIG_FINGERPRINT
    assert operation_request["authorization_fingerprint"] == (_AUTHORIZATION_FINGERPRINT)
    assert operation_request["runtime_config_fingerprint"] == (_RUNTIME_CONFIG_FINGERPRINT)
    assert operation_request["market_contract_fingerprints"] == [_MARKET_CONTRACT_FINGERPRINT]
    assert operation_request["preflight_hash"] == sha256_json(_preflight().model_dump(mode="json"))
    assert operation_request["live_cost_confirmed"] is True
    assert operation_request["confirmation_generation"] == 1
    _validate_cost_boundary(operation_request)
    with pytest.raises(OperationStateError, match="inconsistent cost authorization"):
        _validate_cost_boundary(
            {
                **operation_request,
                "runtime_config_fingerprint": "d" * 64,
            }
        )
    with pytest.raises(OperationStateError, match="inconsistent cost authorization"):
        _validate_cost_boundary(
            {
                **operation_request,
                "market_contract_fingerprints": ["d" * 64],
            }
        )


def test_experiment_retry_maps_provider_contract_failures(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = DormantExperimentManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = asyncio.run(_submit(manager))
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.claim_next()
        repository.mark_failed(
            submitted.operation_id,
            error_type="ProviderFailure",
            error_message="provider failed",
        )
    services.preflight_error = ExperimentProviderContractError(
        "Kalshi market availability response has an invalid schema"
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=manager,
        repository_root=tmp_path,
    )

    with TestClient(app, base_url="http://testserver") as client:
        response = client.post(
            f"/api/v1/operations/{submitted.operation_id}/retry",
            json={
                "idempotency_key": "experiment-retry-provider-error",
                "confirm_live_cost": True,
                "config_fingerprint": _CONFIG_FINGERPRINT,
                "authorization_fingerprint": _AUTHORIZATION_FINGERPRINT,
                "preflight_hash": sha256_json(_preflight().model_dump(mode="json")),
            },
            headers=_mutation_headers(),
        )

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "Kalshi market availability response has an invalid schema"
    )


async def test_experiment_operation_persists_progress_and_verified_summary(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        detail = OperationRepository(session).get_detail(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert detail is not None
    assert detail.operation.status is OperationStatus.SUCCEEDED
    result = detail.operation.result
    assert result is not None
    assert "summary" not in result
    assert len(artifacts) == 1
    assert artifacts[0].sha256 == result["summary_artifact_hash"]
    progress = [event for event in detail.events if event.stage_name == "experiment_markets"]
    assert [event.payload["market_stage"] for event in progress] == [
        "started",
        "failed",
    ]
    assert progress[-1].stage_status is not None
    assert progress[-1].stage_status.value == "completed"
    verified = manager.read_experiment_summary(submitted.operation_id)
    assert verified.payload.summary.summary.valid_records == 0
    assert verified.payload.summary.failures[0].requested_ticker == _TICKER
    assert verified.payload.summary_artifact_hash == artifacts[0].sha256


@pytest.mark.parametrize("stale_field", ["authorization", "preflight"])
async def test_experiment_execution_fails_closed_on_stale_authorization(
    tmp_path: Path,
    stale_field: str,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    if stale_field == "authorization":
        services.preflight = _preflight(authorization_fingerprint="c" * 64)
    else:
        services.preflight = _preflight(confirmation_text="The exact provider ceiling changed.")
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.status is OperationStatus.FAILED
    assert operation.error_type == "ExperimentAuthorizationChangedError"
    assert artifacts == ()


async def test_experiment_operation_honors_durable_cancellation(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        claimed = repository.claim_next()
        repository.request_cancellation(submitted.operation_id)
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.status is OperationStatus.CANCELLED
    assert artifacts == ()


async def test_experiment_operation_preserves_usage_when_cancelled_after_execution(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    blob_store = BlobStore(settings.storage.blob_dir)
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=blob_store,
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None
    coordinator = ExperimentOperationCoordinator(
        session_factory=factory,
        blob_store=blob_store,
        service_factory=services,
    )
    cancellation_checks = 0

    def cancel_after_execution() -> bool:
        nonlocal cancellation_checks
        cancellation_checks += 1
        return cancellation_checks == 2

    with pytest.raises(asyncio.CancelledError) as raised:
        await coordinator.execute(
            claimed,
            on_progress=lambda event: None,
            is_cancelled=cancel_after_execution,
        )

    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert isinstance(receipt, ExperimentIncompleteUsageReceipt)
    assert receipt.catalog_id == submitted.request["catalog_id"]
    assert receipt.requested_markets == submitted.request["market_count"]
    assert not receipt.observed_usage.complete


async def test_experiment_operation_preserves_usage_when_cancelled_before_commit(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    blob_store = BlobStore(settings.storage.blob_dir)
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=blob_store,
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        claimed = repository.claim_next()
    assert claimed is not None
    coordinator = ExperimentOperationCoordinator(
        session_factory=factory,
        blob_store=blob_store,
        service_factory=services,
    )
    result = await coordinator.execute(
        claimed,
        on_progress=lambda event: None,
        is_cancelled=lambda: False,
    )
    with session_scope(factory) as session:
        OperationRepository(session).request_cancellation(submitted.operation_id)

    with pytest.raises(asyncio.CancelledError) as raised:
        coordinator.complete(claimed, result)

    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert isinstance(receipt, ExperimentIncompleteUsageReceipt)
    assert receipt.observed_usage == result.receipt.observed_usage.model_copy(
        update={"complete": False}
    )


async def test_experiment_retry_requires_fresh_bound_confirmation(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.claim_next()
        repository.mark_failed(
            submitted.operation_id,
            error_type="ProviderFailure",
            error_message="provider failed",
        )
    refreshed = _preflight(
        config_fingerprint="d" * 64,
        confirmation_text="Fresh exact live-cost confirmation.",
    )
    refreshed_authorization = _authorization_fingerprint("d" * 64)
    services.preflight = refreshed

    with pytest.raises(OperationStateError, match="new confirmation"):
        await manager.retry_experiment(
            submitted.operation_id,
            expected_config_fingerprint="d" * 64,
            expected_authorization_fingerprint=refreshed_authorization,
            expected_preflight_hash=sha256_json(refreshed.model_dump(mode="json")),
            idempotency_key="experiment-retry-one",
            confirm_live_cost=False,
        )
    with pytest.raises(ExperimentConfigChangedError, match="changed after preflight"):
        await manager.retry_experiment(
            submitted.operation_id,
            expected_config_fingerprint=_CONFIG_FINGERPRINT,
            expected_authorization_fingerprint=_AUTHORIZATION_FINGERPRINT,
            expected_preflight_hash=sha256_json(refreshed.model_dump(mode="json")),
            idempotency_key="experiment-retry-one",
            confirm_live_cost=True,
        )

    retried = await manager.retry_experiment(
        submitted.operation_id,
        expected_config_fingerprint="d" * 64,
        expected_authorization_fingerprint=refreshed_authorization,
        expected_preflight_hash=sha256_json(refreshed.model_dump(mode="json")),
        idempotency_key="experiment-retry-one",
        confirm_live_cost=True,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _blocked)
    repeated = await manager.retry_experiment(
        submitted.operation_id,
        expected_config_fingerprint="d" * 64,
        expected_authorization_fingerprint=refreshed_authorization,
        expected_preflight_hash=sha256_json(refreshed.model_dump(mode="json")),
        idempotency_key="experiment-retry-one",
        confirm_live_cost=True,
    )

    assert repeated.operation_id == retried.operation_id
    assert retried.retry_of_operation_id == submitted.operation_id
    assert retried.request["config_fingerprint"] == "d" * 64
    assert retried.request["authorization_fingerprint"] == refreshed_authorization
    assert retried.request["confirmation_generation"] == 2
    assert retried.request["live_cost_confirmation"] == ("Fresh exact live-cost confirmation.")


async def test_experiment_operation_rejects_a_corrupt_artifact_receipt(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    services = FakeExperimentServiceFactory(
        preflight=_preflight(),
        blob_store=BlobStore(settings.storage.blob_dir),
        corrupt_receipt=True,
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    submitted = await _submit(manager)
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.status is OperationStatus.FAILED
    assert operation.error_type == "OperationStateError"
    assert operation.error_message == ("experiment summary artifact failed integrity validation")
    assert operation.result is not None
    incomplete_usage = ExperimentIncompleteUsageReceipt.model_validate(operation.result)
    assert not incomplete_usage.observed_usage.complete
    assert artifacts == ()


async def test_experiment_summary_requires_an_exact_market_partition(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    preflight = _two_market_preflight()
    services = FakeExperimentServiceFactory(
        preflight=preflight,
        blob_store=BlobStore(settings.storage.blob_dir),
    )
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=services,
        repository_root=tmp_path,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    authorization_fingerprint = preflight.authorization_fingerprint
    assert authorization_fingerprint is not None
    operation = await manager.submit_experiment(
        catalog_id=_CATALOG_ID,
        expected_config_fingerprint=_CONFIG_FINGERPRINT,
        expected_authorization_fingerprint=authorization_fingerprint,
        expected_preflight_hash=sha256_json(preflight.model_dump(mode="json")),
        idempotency_key="duplicate-market-partition",
        confirm_live_cost=True,
    )
    duplicate = EdgeAuditFailure(
        requested_ticker=_TICKER,
        resolved_ticker=_TICKER,
        error_type="FixtureFailure",
        message="duplicate fixture failure",
    )
    failures = (duplicate, duplicate)
    usage = ExperimentObservedUsage(
        complete=False,
        gemini_calls=0,
        gemini_provider_requests=0,
        firecrawl_search_requests=0,
        firecrawl_scrape_requests=0,
        firecrawl_reported_or_estimated_credits=0,
    )
    artifact = EdgeAuditSummaryArtifact(
        catalog_id=_CATALOG_ID,
        config_fingerprint=_CONFIG_FINGERPRINT,
        authorized_preflight=preflight,
        basket=preflight.markets,
        records=(),
        failures=failures,
        summary=build_experiment_summary(
            experiment_id="edge_audit_test",
            output_path=None,
            records=(),
            failures=failures,
            min_valid_markets=1,
        ),
        observed_usage=usage,
    )
    receipt = ExperimentExecutionReceipt(
        catalog_id=_CATALOG_ID,
        experiment_id="edge_audit_test",
        config_fingerprint=_CONFIG_FINGERPRINT,
        authorization_fingerprint=authorization_fingerprint,
        requested_markets=2,
        completed_markets=0,
        failed_markets=2,
        cohort_complete=False,
        summary_artifact_hash="0" * 64,
        summary_artifact_byte_count=0,
        observed_usage=usage,
    )

    with pytest.raises(OperationStateError, match="submitted request"):
        _validate_summary_identity(operation, receipt, artifact)

    second_ticker = preflight.markets[1].ticker
    second = duplicate.model_copy(
        update={
            "requested_ticker": second_ticker,
            "resolved_ticker": second_ticker,
        }
    )
    valid_failures = (duplicate, second)
    valid_summary = build_experiment_summary(
        experiment_id="edge_audit_test",
        output_path=None,
        records=(),
        failures=valid_failures,
        min_valid_markets=1,
    )
    valid_artifact = artifact.model_copy(
        update={
            "failures": valid_failures,
            "summary": valid_summary,
        }
    )
    _validate_summary_identity(operation, receipt, valid_artifact)

    runtime_drift_artifact = valid_artifact.model_copy(
        update={
            "authorized_preflight": preflight.model_copy(
                update={"runtime_config_fingerprint": "d" * 64}
            )
        }
    )
    with pytest.raises(OperationStateError, match="submitted request"):
        _validate_summary_identity(operation, receipt, runtime_drift_artifact)

    contract_drift_artifact = valid_artifact.model_copy(
        update={
            "authorized_preflight": preflight.model_copy(
                update={
                    "market_availability": (
                        preflight.market_availability[0].model_copy(
                            update={"contract_fingerprint": "d" * 64}
                        ),
                        preflight.market_availability[1],
                    )
                }
            )
        }
    )
    with pytest.raises(OperationStateError, match="submitted request"):
        _validate_summary_identity(operation, receipt, contract_drift_artifact)

    fabricated_summary = valid_summary.model_copy(
        update={
            "production_action_counts": {"FABRICATED": 999_999},
            "trade_candidate_count": -100,
        }
    )
    with pytest.raises(OperationStateError, match="submitted request"):
        _validate_summary_identity(
            operation,
            receipt,
            valid_artifact.model_copy(update={"summary": fabricated_summary}),
        )

    excessive_usage = usage.model_copy(update={"gemini_calls": preflight.gemini_call_ceiling + 1})
    with pytest.raises(OperationStateError, match="provider ceiling"):
        _validate_summary_identity(
            operation,
            receipt.model_copy(update={"observed_usage": excessive_usage}),
            valid_artifact.model_copy(update={"observed_usage": excessive_usage}),
        )


async def test_experiment_completion_rebuilds_records_and_observed_usage(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    factory = _session_factory()
    preflight = _preflight()
    blob_store = BlobStore(settings.storage.blob_dir)
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        experiment_service_factory=FakeExperimentServiceFactory(
            preflight=preflight,
            blob_store=blob_store,
        ),
        repository_root=tmp_path,
    )
    monkeypatch.setattr(ReadinessService, "real_forecast_blockers", _no_blockers)
    operation = await _submit(manager)
    forecast = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=_TICKER,
                event_ticker="KXTEST",
                title="Will the fixture event happen?",
                rules_primary="Resolves Yes if the fixture event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.44,
                    no_bid=0.55,
                    no_ask=0.6,
                    liquidity=100.0,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run(_TICKER)
    calls = tuple(
        LLMCallRecord(
            sequence=index,
            prompt_name="test",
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
        )
        for index in range(1, 7)
    )
    forecast = forecast.model_copy(
        update={
            "execution_mode": RunExecutionMode.EXPERIMENT,
            "llm_calls": calls,
        }
    )
    run_id = experiment_run_id(operation.operation_id, _TICKER)
    created_at = utc_now()
    execution = EdgeAuditForecastExecution(
        run_id=run_id,
        created_at=created_at,
        result=forecast,
    )
    spec = preflight.markets[0]
    record = record_from_result(
        experiment_id="edge_audit_test",
        requested_ticker=_TICKER,
        run_id=run_id,
        result=forecast,
        label=spec.label,
        domain=spec.domain,
        created_at=created_at,
    )
    completed = EdgeAuditCompletedMarket(
        requested=spec,
        resolved_ticker=_TICKER,
        execution=execution,
        record=record,
    )
    observed = derive_observed_usage(completed=(completed,), failures=())
    assert observed.gemini_calls == 6

    underreported = observed.model_copy(
        update={
            "gemini_calls": 0,
            "gemini_provider_requests": 0,
        }
    )
    underreported_result = _completed_result(
        blob_store=blob_store,
        preflight=preflight,
        completed=completed,
        observed=underreported,
    )
    with pytest.raises(OperationStateError, match="summary artifact"):
        _validate_execution_result(
            operation,
            underreported_result,
            blob_store=blob_store,
        )

    fabricated_record = record.model_copy(update={"final_probability": 0.999})
    fabricated_result = _completed_result(
        blob_store=blob_store,
        preflight=preflight,
        completed=completed.model_copy(update={"record": fabricated_record}),
        observed=observed,
    )
    with pytest.raises(OperationStateError, match="persisted forecast trace"):
        _validate_execution_result(
            operation,
            fabricated_result,
            blob_store=blob_store,
        )


class FakeExperimentServiceFactory(ExperimentServiceFactory):
    def __init__(
        self,
        *,
        preflight: ExperimentPreflight,
        blob_store: BlobStore,
        corrupt_receipt: bool = False,
    ) -> None:
        self.preflight = preflight
        self.blob_store = blob_store
        self.corrupt_receipt = corrupt_receipt
        self.preflight_error: ExperimentProviderContractError | None = None
        self.operation_ids: list[str] = []

    def create(self, operation_id: str) -> ExperimentOperationService:
        self.operation_ids.append(operation_id)
        return FakeExperimentService(self)


class FakeExperimentService(ExperimentOperationService):
    def __init__(self, factory: FakeExperimentServiceFactory) -> None:
        self._factory = factory

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return (self._factory.preflight.experiment,)

    async def preflight(
        self,
        catalog_id: str,
        *,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ExperimentPreflight:
        del is_cancelled
        if self._factory.preflight_error is not None:
            raise self._factory.preflight_error
        if catalog_id != _CATALOG_ID:
            raise ExperimentCatalogError(f"unknown experiment catalog ID: {catalog_id}")
        return self._factory.preflight

    async def execute(
        self,
        catalog_id: str,
        *,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str | None = None,
        on_progress: Callable[[EdgeAuditProgress], None] | None = None,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ExperimentExecutionResult:
        preflight = self._factory.preflight
        if preflight.experiment.config_fingerprint != expected_config_fingerprint:
            raise ExperimentConfigChangedError(f"experiment {catalog_id!r} changed after preflight")
        if preflight.authorization_fingerprint != expected_authorization_fingerprint:
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} cost authorization changed after preflight"
            )
        if (
            expected_preflight_hash is not None
            and sha256_json(preflight.model_dump(mode="json")) != expected_preflight_hash
        ):
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} exact preflight changed after confirmation"
            )
        if on_progress is not None:
            on_progress(_progress(stage="started", completed=0, failed=0))
        cancelled = is_cancelled or (lambda: False)
        if cancelled():
            raise asyncio.CancelledError
        failure = EdgeAuditFailure(
            requested_ticker=_TICKER,
            resolved_ticker=_TICKER,
            error_type="FixtureFailure",
            message="fixture market failed safely",
        )
        if on_progress is not None:
            on_progress(_progress(stage="failed", completed=0, failed=1))
        usage = ExperimentObservedUsage(
            complete=False,
            gemini_calls=0,
            gemini_provider_requests=0,
            firecrawl_search_requests=0,
            firecrawl_scrape_requests=0,
            firecrawl_reported_or_estimated_credits=0,
        )
        summary = build_experiment_summary(
            experiment_id="edge_audit_test",
            output_path=None,
            records=(),
            failures=(failure,),
            min_valid_markets=1,
        )
        artifact = EdgeAuditSummaryArtifact(
            catalog_id=_CATALOG_ID,
            config_fingerprint=expected_config_fingerprint,
            authorized_preflight=preflight,
            basket=preflight.markets,
            records=(),
            failures=(failure,),
            summary=summary,
            observed_usage=usage,
        )
        artifact_hash = self._factory.blob_store.put_json(artifact.model_dump(mode="json"))
        byte_count = self._factory.blob_store.byte_count(artifact_hash)
        receipt = ExperimentExecutionReceipt(
            catalog_id=_CATALOG_ID,
            experiment_id="edge_audit_test",
            config_fingerprint=expected_config_fingerprint,
            authorization_fingerprint=expected_authorization_fingerprint,
            requested_markets=1,
            completed_markets=0,
            failed_markets=1,
            cohort_complete=False,
            summary_artifact_hash=artifact_hash,
            summary_artifact_byte_count=(
                byte_count + 1 if self._factory.corrupt_receipt else byte_count
            ),
            observed_usage=usage,
        )
        return ExperimentExecutionResult(
            receipt=receipt,
            completed_runs=(),
            failures=(failure,),
        )


class DormantExperimentManager(ForecastOperationManager):
    async def start(self) -> None:
        return

    async def stop(self) -> None:
        return


async def _submit(manager: ForecastOperationManager) -> OperationRecord:
    return await manager.submit_experiment(
        catalog_id=_CATALOG_ID,
        expected_config_fingerprint=_CONFIG_FINGERPRINT,
        expected_authorization_fingerprint=_AUTHORIZATION_FINGERPRINT,
        expected_preflight_hash=sha256_json(_preflight().model_dump(mode="json")),
        idempotency_key="execute-experiment-one",
        confirm_live_cost=True,
    )


def _preflight(
    *,
    config_fingerprint: str = _CONFIG_FINGERPRINT,
    runtime_config_fingerprint: str = _RUNTIME_CONFIG_FINGERPRINT,
    authorization_fingerprint: str | None = None,
    confirmation_text: str = "This exact basket uses paid providers.",
) -> ExperimentPreflight:
    market = EdgeAuditMarketSpec(
        ticker=_TICKER,
        label="Fixture market",
        domain="test",
        series_ticker="KXTEST",
    )
    entry = ExperimentCatalogEntry(
        catalog_id=_CATALOG_ID,
        source_path="config/experiments/test.toml",
        experiment_id="edge_audit_test",
        config_fingerprint=config_fingerprint,
        basket_size=1,
        tickers=(_TICKER,),
        min_valid_markets=1,
        valid=True,
    )
    return ExperimentPreflight(
        experiment=entry,
        markets=(market,),
        availability_checked=True,
        market_availability=(
            ExperimentMarketAvailability(
                ticker=_TICKER,
                available=True,
                contract_fingerprint=_MARKET_CONTRACT_FINGERPRINT,
            ),
        ),
        verified_market_count=1,
        ready=True,
        blockers=(),
        authorization_fingerprint=(
            authorization_fingerprint
            if authorization_fingerprint is not None
            else _authorization_fingerprint(
                config_fingerprint,
                runtime_config_fingerprint=runtime_config_fingerprint,
            )
        ),
        provider="vertex",
        model="gemini-3.6-flash",
        thinking_level="high",
        agent_count=1,
        agent_roster_fingerprint="f" * 64,
        runtime_config_fingerprint=runtime_config_fingerprint,
        gemini_calls_per_market=6,
        gemini_call_ceiling=6,
        gemini_provider_request_ceiling=18,
        firecrawl_search_request_ceiling=4,
        firecrawl_scrape_request_ceiling=6,
        firecrawl_credit_ceiling=14,
        confirmation_text=confirmation_text,
    )


def _completed_result(
    *,
    blob_store: BlobStore,
    preflight: ExperimentPreflight,
    completed: EdgeAuditCompletedMarket,
    observed: ExperimentObservedUsage,
) -> ExperimentExecutionResult:
    authorization_fingerprint = preflight.authorization_fingerprint
    config_fingerprint = preflight.experiment.config_fingerprint
    assert authorization_fingerprint is not None
    assert config_fingerprint is not None
    summary = build_experiment_summary(
        experiment_id="edge_audit_test",
        output_path=None,
        records=(completed.record,),
        failures=(),
        min_valid_markets=1,
    )
    artifact = EdgeAuditSummaryArtifact(
        catalog_id=_CATALOG_ID,
        config_fingerprint=config_fingerprint,
        authorized_preflight=preflight,
        basket=preflight.markets,
        records=(completed.record,),
        failures=(),
        summary=summary,
        observed_usage=observed,
    )
    artifact_hash = blob_store.put_json(artifact.model_dump(mode="json"))
    receipt = ExperimentExecutionReceipt(
        catalog_id=_CATALOG_ID,
        experiment_id="edge_audit_test",
        config_fingerprint=config_fingerprint,
        authorization_fingerprint=authorization_fingerprint,
        requested_markets=1,
        completed_markets=1,
        failed_markets=0,
        cohort_complete=True,
        summary_artifact_hash=artifact_hash,
        summary_artifact_byte_count=blob_store.byte_count(artifact_hash),
        observed_usage=observed,
    )
    return ExperimentExecutionResult(
        receipt=receipt,
        completed_runs=(completed,),
        failures=(),
    )


def _two_market_preflight() -> ExperimentPreflight:
    base = _preflight(authorization_fingerprint="b" * 64)
    second = EdgeAuditMarketSpec(
        ticker="KXSECOND-26DEC31-T1",
        label="Second fixture market",
        domain="test",
        series_ticker="KXSECOND",
    )
    return base.model_copy(
        update={
            "experiment": base.experiment.model_copy(
                update={
                    "basket_size": 2,
                    "tickers": (_TICKER, second.ticker),
                }
            ),
            "markets": (*base.markets, second),
            "market_availability": (
                *base.market_availability,
                ExperimentMarketAvailability(
                    ticker=second.ticker,
                    available=True,
                    contract_fingerprint="d" * 64,
                ),
            ),
            "verified_market_count": 2,
            "gemini_call_ceiling": 12,
            "gemini_provider_request_ceiling": 36,
            "firecrawl_search_request_ceiling": 8,
            "firecrawl_scrape_request_ceiling": 12,
            "firecrawl_credit_ceiling": 28,
        }
    )


def _progress(
    *,
    stage: Literal["started", "resolved", "completed", "failed"],
    completed: int,
    failed: int,
) -> EdgeAuditProgress:
    return EdgeAuditProgress(
        stage=stage,
        market_index=1,
        market_count=1,
        requested_ticker=_TICKER,
        resolved_ticker=_TICKER if stage != "started" else None,
        completed_markets=completed,
        failed_markets=failed,
    )


def _settings(tmp_path: Path) -> Settings:
    return load_settings().model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
        }
    )


def _session_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _no_blockers(
    _: ReadinessService,
) -> tuple[str, ...]:
    return ()


def _blocked(
    _: ReadinessService,
) -> tuple[str, ...]:
    return ("credentials disappeared",)


def _mutation_headers() -> dict[str, str]:
    return {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }
