from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, StorageSettings, load_settings
from oracle.core.types import JsonValue, StageStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeProvider,
)
from oracle.evaluation.outcome_sync import (
    OutcomeSyncFailure,
    OutcomeSyncPartialError,
    OutcomeSyncProgressSink,
    OutcomeSyncSummary,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import MarketRow, OperationStatus
from oracle.persistence.repositories import (
    ArtifactRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope

_CSRF_TOKEN = "outcome-operation-csrf-token"
_TICKER = "KXABC-26DEC31-T1"
_NOW = datetime(2026, 7, 31, 12, tzinfo=UTC)


async def test_manager_executes_outcome_sync_with_durable_stages(
    tmp_path: Path,
) -> None:
    factory = _factory()
    runner = _StubOutcomeSyncRunner()
    manager = ForecastOperationManager(
        settings=_settings(tmp_path),
        session_factory=factory,
        outcome_sync_service=runner,
    )

    submitted = manager.submit_outcome_sync(
        idempotency_key="outcome-sync-request",
        limit=7,
    )
    repeated = manager.submit_outcome_sync(
        idempotency_key="outcome-sync-request",
        limit=7,
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()

    assert repeated.operation_id == submitted.operation_id
    assert claimed is not None
    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        detail = OperationRepository(session).get_detail(submitted.operation_id)
    assert detail is not None
    assert detail.operation.status is OperationStatus.SUCCEEDED
    assert detail.operation.result == {
        "selected_markets": 2,
        "local_repairs_selected": 1,
        "provider_candidates_selected": 1,
        "provider_requests": 1,
        "observations_persisted": 1,
        "outcomes_accepted": 0,
        "evaluated_runs": 1,
        "forecast_evaluations": 2,
        "policy_evaluations": 0,
        "resolved_markets": [_TICKER],
        "unresolved_markets": [],
        "debt_markets": [_TICKER],
        "failure_count": 0,
    }
    assert runner.calls == [(submitted.operation_id, 7)]
    stages = [event for event in detail.events if event.stage_name is not None]
    assert [(event.stage_name, event.stage_status) for event in stages] == [
        ("outcome_selection", StageStatus.RUNNING),
        ("outcome_selection", StageStatus.COMPLETED),
    ]


async def test_partial_outcome_sync_retains_safe_progress_summary(
    tmp_path: Path,
) -> None:
    factory = _factory()
    manager = ForecastOperationManager(
        settings=_settings(tmp_path),
        session_factory=factory,
        outcome_sync_service=_PartialOutcomeSyncRunner(),
    )
    submitted = manager.submit_outcome_sync(
        idempotency_key="partial-outcome-sync",
        limit=3,
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()

    assert claimed is not None
    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        terminal = OperationRepository(session).get(submitted.operation_id)
    assert terminal is not None
    assert terminal.status is OperationStatus.FAILED
    assert terminal.error_type == "OutcomeSyncPartialError"
    assert terminal.result is not None
    assert terminal.result["provider_requests"] == 1
    assert terminal.result["failure_count"] == 1


def test_outcome_api_is_csrf_protected_and_exposes_artifact_backed_history(
    tmp_path: Path,
) -> None:
    factory = _factory()
    settings = _settings(tmp_path)
    _seed_market(factory)
    manager = _DormantOperationManager(
        settings=settings,
        session_factory=factory,
        outcome_sync_service=_StubOutcomeSyncRunner(),
    )
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=manager,
    )

    with TestClient(app, base_url="http://testserver") as client:
        denied = client.post(
            "/api/v1/outcomes/sync",
            json={"idempotency_key": "browser-outcome-sync", "limit": 5},
        )
        started = client.post(
            "/api/v1/outcomes/sync",
            headers=_mutation_headers(),
            json={"idempotency_key": "browser-outcome-sync", "limit": 5},
        )
        invalid_limit = client.post(
            "/api/v1/outcomes/sync",
            headers=_mutation_headers(),
            json={"idempotency_key": "browser-outcome-invalid", "limit": True},
        )
        operation_id = started.json()["operation"]["id"]
        artifact_hash = _append_not_found_observation(
            factory,
            BlobStore(tmp_path / "blobs"),
            operation_id=operation_id,
        )
        statuses = client.get("/api/v1/outcomes/status")
        history = client.get(
            "/api/v1/outcomes/history",
            params={"market_ticker": _TICKER},
        )
        oversized_offset = client.get(
            "/api/v1/outcomes/status",
            params={"offset": 1_000_001},
        )
        detail = client.get(f"/api/v1/operations/{operation_id}")

    assert denied.status_code == 403
    assert started.status_code == 202
    assert started.json()["operation"]["kind"] == "outcome_sync"
    assert invalid_limit.status_code == 422
    assert statuses.status_code == 200
    assert statuses.json()["markets"][0]["observation_count"] == 1
    assert history.status_code == 200
    assert oversized_offset.status_code == 422
    observation = history.json()["observations"][0]
    assert observation["market_ticker"] == _TICKER
    assert observation["endpoint_tier"] == "live"
    assert observation["fetch_status"] == "not_found"
    assert observation["payload_artifact_hash"] == artifact_hash
    assert "raw_payload" not in observation
    assert detail.status_code == 200
    assert detail.json()["request"] == {"limit": 5}


class _StubOutcomeSyncRunner:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []

    async def synchronize(
        self,
        *,
        operation_id: str,
        limit: int,
        progress: OutcomeSyncProgressSink | None = None,
    ) -> OutcomeSyncSummary:
        self.calls.append((operation_id, limit))
        if progress is not None:
            progress.emit(
                stage="outcome_selection",
                status=StageStatus.RUNNING,
                payload={"limit": limit},
            )
            progress.emit(
                stage="outcome_selection",
                status=StageStatus.COMPLETED,
                payload={"selected_markets": 2},
            )
        return OutcomeSyncSummary(
            selected_markets=2,
            local_repairs_selected=1,
            provider_candidates_selected=1,
            provider_requests=1,
            observations_persisted=1,
            outcomes_accepted=0,
            evaluated_runs=1,
            forecast_evaluations=2,
            policy_evaluations=0,
            resolved_markets=(_TICKER,),
            unresolved_markets=(),
            debt_markets=(_TICKER,),
            failures=(),
        )


class _PartialOutcomeSyncRunner:
    async def synchronize(
        self,
        *,
        operation_id: str,
        limit: int,
        progress: OutcomeSyncProgressSink | None = None,
    ) -> OutcomeSyncSummary:
        del operation_id, limit, progress
        raise OutcomeSyncPartialError(
            OutcomeSyncSummary(
                selected_markets=1,
                local_repairs_selected=0,
                provider_candidates_selected=1,
                provider_requests=1,
                observations_persisted=0,
                outcomes_accepted=0,
                evaluated_runs=0,
                forecast_evaluations=0,
                policy_evaluations=0,
                resolved_markets=(),
                unresolved_markets=(),
                debt_markets=(),
                failures=(
                    OutcomeSyncFailure(
                        market_ticker=_TICKER,
                        step="observe",
                        error_type="ProviderError",
                    ),
                ),
            )
        )


class _DormantOperationManager(ForecastOperationManager):
    async def start(self) -> None:
        return

    async def stop(self) -> None:
        return


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _settings(tmp_path: Path) -> Settings:
    return load_settings().model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
        }
    )


def _seed_market(factory: sessionmaker[Session]) -> None:
    with session_scope(factory) as session:
        session.add(
            MarketRow(
                ticker=_TICKER,
                event_ticker=None,
                title="Outcome operation API test",
                rules=None,
                settlement_sources=[],
                category=None,
                close_time=None,
                expected_expiration_time=None,
            )
        )


def _append_not_found_observation(
    factory: sessionmaker[Session],
    blob_store: BlobStore,
    *,
    operation_id: str,
) -> str:
    payload: dict[str, JsonValue] = {"error": "not found"}
    artifact_hash = blob_store.put_json(payload)
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            artifact_hash,
            content_type="application/json",
            created_at=_NOW,
        )
        OutcomeRepository(session).append_observation(
            OutcomeObservationInput(
                observation_id="api-not-found-observation",
                operation_id=operation_id,
                market_ticker=_TICKER,
                payload_ticker=None,
                provider=OutcomeProvider.KALSHI,
                endpoint_tier=OutcomeEndpointTier.LIVE,
                attempted_at=_NOW,
                fetched_at=_NOW,
                http_status=404,
                fetch_status=OutcomeFetchStatus.NOT_FOUND,
                provider_status=None,
                observed_outcome=None,
                provider_resolved_at=None,
                payload_artifact_hash=artifact_hash,
                disposition=OutcomeDisposition.NOT_FOUND,
                issue=OutcomeObservationIssue.NOT_FOUND,
            )
        )
    return artifact_hash


def _mutation_headers() -> dict[str, str]:
    return {
        "Content-Type": "application/json",
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }
