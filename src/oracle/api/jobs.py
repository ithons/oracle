from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from datetime import datetime
from pathlib import Path
from typing import Protocol, cast
from uuid import uuid4

import httpx
from pydantic import ValidationError
from sqlalchemy.orm import Session, sessionmaker

from oracle.api.experiment_operations import (
    ExperimentOperationCoordinator,
    ExperimentServiceFactory,
    LiveExperimentServiceFactory,
    OperationExperimentSink,
    VerifiedExperimentSummary,
)
from oracle.config import Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, StageStatus
from oracle.evaluation.backtest import MAX_REPLAY_DATASET_RECORDS, BacktestProgress
from oracle.evaluation.outcome_observations import KalshiOutcomeObservationProvider
from oracle.evaluation.outcome_sync import (
    OutcomeSyncPartialError,
    OutcomeSyncProgressSink,
    OutcomeSyncService,
    OutcomeSyncSummary,
)
from oracle.market.kalshi_client import KalshiClientError
from oracle.market.liveness import MarketLivenessError
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.observability.provider_receipts import build_crash_recovery_receipt
from oracle.observability.telemetry import StageTelemetryEvent, TelemetrySink
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import current_mandate_fingerprint
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.provider_receipts import ProviderAttemptReceiptRepository
from oracle.persistence.repositories import (
    ArtifactRepository,
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import session_scope
from oracle.runtime_assets import runtime_asset_root
from oracle.services.campaign_errors import (
    CampaignDispatchBlockedError,
    CampaignJobRejectedError,
    CampaignMandatePinError,
)
from oracle.services.execution import (
    FileExecutionLease,
    OperationBusyError,
    execution_lease_path,
)
from oracle.services.experiments import (
    ExperimentCatalogEntry,
    ExperimentCatalogError,
    ExperimentIncompleteUsageReceipt,
    ExperimentPreflight,
    ExperimentProviderContractError,
    experiment_incomplete_usage_receipt,
)
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastResponse,
    ForecastService,
)
from oracle.services.preflight import (
    ForecastPreflight,
    ForecastPreflightService,
)
from oracle.services.readiness import ForecastModeError, ReadinessService
from oracle.services.replay import (
    ReplayCatalog,
    ReplayCatalogEntry,
    ReplayCatalogError,
    ReplayDatasetChangedError,
    ReplayExecutionResult,
    ReplayPreflight,
    ReplayService,
)
from oracle.tools.schemas import ToolCostCeilingError

logger = logging.getLogger(__name__)


class OperationManagerClosedError(RuntimeError):
    pass


class OutcomeSyncRunner(Protocol):
    async def synchronize(
        self,
        *,
        operation_id: str,
        limit: int,
        progress: OutcomeSyncProgressSink | None = None,
    ) -> OutcomeSyncSummary:
        raise NotImplementedError


class ReplayOperationRunner(Protocol):
    def list_datasets(self) -> tuple[ReplayCatalogEntry, ...]:
        raise NotImplementedError

    def preflight(self, catalog_id: str) -> ReplayPreflight:
        raise NotImplementedError

    async def execute(
        self,
        catalog_id: str,
        *,
        expected_content_hash: str,
        on_progress: Callable[[BacktestProgress], None] | None = None,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ReplayExecutionResult:
        raise NotImplementedError


class ForecastPreflightInspector(Protocol):
    async def inspect(self, market_input: str) -> ForecastPreflight:
        raise NotImplementedError


def _close_open_provider_starts(
    session: Session,
    *,
    detected_at: datetime,
    owner_operation_id: str | None = None,
) -> None:
    repository = ProviderAttemptReceiptRepository(session)
    while starts := repository.list_open_starts(
        owner_operation_id=owner_operation_id,
        limit=1000,
    ):
        for start in starts:
            repository.append_terminal(build_crash_recovery_receipt(start, detected_at=detected_at))


class ForecastOperationManager:
    """Runs one durable local operation at a time without hiding interrupted work."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: sessionmaker[Session],
        outcome_sync_service: OutcomeSyncRunner | None = None,
        replay_service: ReplayOperationRunner | None = None,
        experiment_service_factory: ExperimentServiceFactory | None = None,
        forecast_preflight_service: ForecastPreflightInspector | None = None,
        repository_root: Path | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        self._settings = settings
        self._repository_root = (repository_root or runtime_asset_root()).resolve()
        self._workspace_root = workspace_root.resolve() if workspace_root is not None else None
        self._service = ForecastService(
            settings,
            session_factory=session_factory,
        )
        self._forecast_preflight_service = forecast_preflight_service or ForecastPreflightService(
            settings
        )
        self._session_factory = session_factory
        self._blob_store = BlobStore(settings.storage.blob_dir)
        self._outcome_sync_service = outcome_sync_service or OutcomeSyncService(
            session_factory=session_factory,
            provider=KalshiOutcomeObservationProvider(
                settings.kalshi.base_url,
                timeout_seconds=settings.kalshi.timeout_seconds,
            ),
            blob_store=self._blob_store,
        )
        self._replay_service = replay_service or ReplayService(
            catalog=ReplayCatalog(
                self._repository_root,
                workspace_root=self._workspace_root,
            ),
            blob_store=self._blob_store,
        )
        experiment_factory = experiment_service_factory or LiveExperimentServiceFactory(
            settings=settings,
            repository_root=self._repository_root,
            workspace_root=self._workspace_root,
            blob_store=self._blob_store,
            session_factory=session_factory,
        )
        self._experiment_operations = ExperimentOperationCoordinator(
            session_factory=session_factory,
            blob_store=self._blob_store,
            service_factory=experiment_factory,
        )
        self._lease = FileExecutionLease(execution_lease_path(settings))
        self._wake = asyncio.Event()
        self._worker: asyncio.Task[None] | None = None
        self._active_task: asyncio.Task[None] | None = None
        self._active_operation_id: str | None = None
        self._recovery_operation_id: str | None = None
        self._worker_started_once = False
        self._stopping = False

    async def start(self) -> None:
        if self._worker is not None:
            return
        self._stopping = False
        self._lease.acquire()
        try:
            recovered_at = utc_now()
            with session_scope(self._session_factory) as session:
                _close_open_provider_starts(session, detected_at=recovered_at)
                OperationRepository(session).reconcile_interrupted(interrupted_at=recovered_at)
            self._worker = asyncio.create_task(
                self._worker_loop(),
                name="oracle-operation-worker",
            )
            self._worker_started_once = True
        except BaseException:
            self._lease.release()
            raise

    async def stop(self) -> None:
        if self._worker is None:
            self._lease.release()
            return
        self._stopping = True
        self._wake.set()
        if self._active_task is not None:
            self._active_task.cancel()
        try:
            try:
                await asyncio.wait_for(self._worker, timeout=5.0)
            except TimeoutError:
                self._worker.cancel()
                await asyncio.gather(self._worker, return_exceptions=True)
            except Exception:
                logger.exception("Oracle's operation worker stopped unexpectedly.")
        finally:
            self._worker = None
            self._active_task = None
            self._active_operation_id = None
            self._recovery_operation_id = None
            try:
                recovered_at = utc_now()
                with session_scope(self._session_factory) as session:
                    _close_open_provider_starts(session, detected_at=recovered_at)
                    OperationRepository(session).reconcile_interrupted(interrupted_at=recovered_at)
            except Exception:
                logger.exception("Oracle could not reconcile interrupted work during shutdown.")
            finally:
                self._lease.release()

    async def submit_forecast(
        self,
        *,
        market: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        _require_sha256(
            expected_config_fingerprint,
            label="forecast config fingerprint",
        )
        _require_sha256(
            expected_authorization_fingerprint,
            label="forecast authorization fingerprint",
        )
        _require_sha256(expected_preflight_hash, label="forecast preflight hash")
        if not confirm_live_cost:
            raise OperationStateError("forecast submission requires provider envelope confirmation")
        identifier = parse_market_identifier(market)
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_forecast_launch(
                    existing,
                    requested_market=market,
                    market_ticker=identifier.ticker,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            self._require_live_readiness("Forecast")
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )

        operation_id = f"op_{uuid4().hex}"
        request = await self._authorized_forecast_request(
            market=market,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            confirmation_generation=1,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_forecast_launch(
                    existing,
                    requested_market=market,
                    market_ticker=identifier.ticker,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            self._require_live_readiness("Forecast")
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.submit(
                operation_id=operation_id,
                kind=OperationKind.FORECAST,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

    async def submit_campaign_forecast(
        self,
        *,
        job_id: str,
        market: str,
        expected_config_fingerprint: str,
        idempotency_key: str,
    ) -> OperationRecord:
        """Dispatch one campaign job with a single preflight, off the event loop.

        ``expected_config_fingerprint`` is the mandate pin, which excludes volatile
        credential artifacts; the operation itself pins the full preflight.
        ``idempotency_key`` names this dispatch generation of the job, so a job a
        restart interrupted before paid work can be dispatched again.
        """
        _require_bounded_string(job_id, label="campaign job ID", minimum=1, maximum=128)
        _require_sha256(
            expected_config_fingerprint,
            label="campaign mandate config fingerprint",
        )
        _require_bounded_string(
            idempotency_key, label="campaign idempotency key", minimum=8, maximum=128
        )
        if not idempotency_key.startswith("campaign-forecast-"):
            raise OperationStateError("campaign idempotency key must use its campaign prefix")
        with session_scope(self._session_factory) as session:
            existing = OperationRepository(session).get_by_idempotency_key(idempotency_key)
            busy = bool(OperationRepository(session).list_active_operations(limit=1))
        if existing is not None:
            return existing
        if self._stopping:
            raise CampaignDispatchBlockedError("Oracle is shutting down and cannot start work")
        if busy:
            raise OperationBusyError("Oracle is already running work.")
        blockers = await asyncio.to_thread(self._live_readiness_blockers)
        if blockers:
            raise CampaignDispatchBlockedError(f"campaign dispatch blocked: {'; '.join(blockers)}")
        try:
            observed = await asyncio.to_thread(current_mandate_fingerprint, self._settings)
        except (OSError, ValueError) as exc:
            raise CampaignDispatchBlockedError(f"campaign mandate pin unavailable: {exc}") from exc
        if observed != expected_config_fingerprint:
            raise CampaignMandatePinError(
                expected=expected_config_fingerprint, observed=observed
            )
        preflight = await self._campaign_preflight(market)
        request = _forecast_request_from_preflight(
            preflight,
            expected_config_fingerprint=cast(str, preflight.config_fingerprint),
            expected_authorization_fingerprint=cast(str, preflight.authorization_fingerprint),
            expected_preflight_hash=sha256_json(preflight.model_dump(mode="json")),
            confirmation_generation=1,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return existing
            if repository.list_active_operations(limit=1):
                raise OperationBusyError("Oracle is already running work.")
            operation = repository.submit(
                operation_id=f"op_{uuid4().hex}",
                kind=OperationKind.FORECAST,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

    async def _campaign_preflight(self, market: str) -> ForecastPreflight:
        try:
            preflight = await self._forecast_preflight_service.inspect(market)
        except KalshiClientError as exc:
            if _transient_kalshi_error(exc):
                # An exchange outage would fail every job alike; keep them all queued.
                raise CampaignDispatchBlockedError(
                    f"Kalshi is unavailable for campaign preflight: {exc}"
                ) from exc
            raise CampaignJobRejectedError(f"campaign market preflight failed: {exc}") from exc
        except (MarketIdentifierError, ValidationError, ValueError) as exc:
            raise CampaignJobRejectedError(f"campaign market preflight failed: {exc}") from exc

        if preflight.config_fingerprint is None:
            raise CampaignDispatchBlockedError(
                "campaign forecast configuration is unavailable: "
                + ("; ".join(preflight.blockers) or "no fingerprint")
            )
        if not preflight.ready or preflight.authorization_fingerprint is None:
            detail = "; ".join(preflight.blockers) or "validation failed"
            raise CampaignJobRejectedError(f"campaign forecast preflight is blocked: {detail}")
        return preflight

    def submit_outcome_sync(
        self,
        *,
        idempotency_key: str,
        limit: int = 100,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        if type(limit) is not int or not 1 <= limit <= 100:
            raise OperationStateError("outcome sync limit must be from 1 through 100")
        request: dict[str, JsonValue] = {"limit": limit}
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return repository.submit(
                    operation_id=existing.operation_id,
                    kind=OperationKind.OUTCOME_SYNC,
                    idempotency_key=idempotency_key,
                    request=request,
                )
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.submit(
                operation_id=f"op_{uuid4().hex}",
                kind=OperationKind.OUTCOME_SYNC,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

    def submit_replay(
        self,
        *,
        catalog_id: str,
        expected_content_hash: str,
        idempotency_key: str,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        _require_bounded_string(
            catalog_id,
            label="replay catalog ID",
            minimum=1,
            maximum=256,
        )
        _require_sha256(expected_content_hash, label="replay content hash")
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                if (
                    existing.kind is not OperationKind.REPLAY
                    or existing.request.get("catalog_id") != catalog_id
                    or existing.request.get("content_hash") != expected_content_hash
                ):
                    raise OperationStateError(
                        f"idempotency key {idempotency_key!r} was already used for "
                        "a different operation"
                    )
                return existing

        preflight = self._replay_service.preflight(catalog_id)
        if not preflight.ready or preflight.dataset.content_hash is None:
            detail = "; ".join(preflight.blockers) or "dataset validation failed"
            raise OperationStateError(f"replay preflight is blocked: {detail}")
        if preflight.dataset.content_hash != expected_content_hash:
            raise ReplayDatasetChangedError(
                f"replay dataset {catalog_id!r} changed after preflight"
            )
        dataset_id = preflight.dataset.dataset_id
        if dataset_id is None:
            raise OperationStateError("replay preflight has no dataset ID")
        _require_bounded_string(
            dataset_id,
            label="replay dataset ID",
            minimum=1,
            maximum=256,
        )
        request: dict[str, JsonValue] = {
            "catalog_id": catalog_id,
            "dataset_id": dataset_id,
            "content_hash": expected_content_hash,
            "preflight_hash": sha256_json(preflight.model_dump(mode="json")),
            "mode": preflight.mode,
            "total_records": preflight.dataset.validation.total_records,
            "scored_records": preflight.dataset.validation.scored_records,
            "uses_live_gemini": False,
            "uses_firecrawl": False,
            "uses_network": False,
            "firecrawl_credit_ceiling": 0,
        }
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.submit(
                operation_id=f"op_{uuid4().hex}",
                kind=OperationKind.REPLAY,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return self._experiment_operations.list_experiments()

    async def preflight_experiment(self, catalog_id: str) -> ExperimentPreflight:
        return await self._experiment_operations.preflight(catalog_id)

    async def submit_experiment(
        self,
        *,
        catalog_id: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        operation = await self._experiment_operations.submit(
            catalog_id=catalog_id,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            idempotency_key=idempotency_key,
            confirm_live_cost=confirm_live_cost,
            before_new_operation=lambda: self._require_live_readiness("Experiment"),
        )
        self._wake.set()
        return operation

    async def retry_experiment(
        self,
        operation_id: str,
        *,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        operation = await self._experiment_operations.retry(
            operation_id,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            idempotency_key=idempotency_key,
            confirm_live_cost=confirm_live_cost,
            before_new_operation=lambda: self._require_live_readiness("Experiment retry"),
        )
        self._wake.set()
        return operation

    def read_experiment_summary(
        self,
        operation_id: str,
    ) -> VerifiedExperimentSummary:
        return self._experiment_operations.read_summary(operation_id)

    def get(self, operation_id: str) -> OperationRecord | None:
        with session_scope(self._session_factory) as session:
            return OperationRepository(session).get(operation_id)

    def list(self, *, limit: int = 50, offset: int = 0) -> tuple[OperationRecord, ...]:
        with session_scope(self._session_factory) as session:
            return OperationRepository(session).list_operations(limit=limit, offset=offset)

    def request_cancellation(self, operation_id: str) -> OperationRecord:
        with session_scope(self._session_factory) as session:
            operation = OperationRepository(session).request_cancellation(operation_id)
        if (
            operation.operation_id == self._active_operation_id
            and self._active_task is not None
            and not self._active_task.done()
        ):
            self._active_task.cancel()
        self._wake.set()
        return operation

    async def retry_forecast(
        self,
        operation_id: str,
        *,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        _require_bounded_string(
            operation_id,
            label="operation ID",
            minimum=1,
            maximum=64,
        )
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        _require_sha256(
            expected_config_fingerprint,
            label="forecast config fingerprint",
        )
        _require_sha256(
            expected_authorization_fingerprint,
            label="forecast authorization fingerprint",
        )
        _require_sha256(expected_preflight_hash, label="forecast preflight hash")
        if not confirm_live_cost:
            raise OperationStateError(
                "forecast retries require a new provider envelope confirmation"
            )

        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            source = _forecast_retry_source(
                repository,
                operation_id=operation_id,
                idempotency_key=idempotency_key,
            )
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_forecast_retry(
                    existing,
                    source=source,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            self._require_live_readiness("Forecast retry")
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            market = _forecast_retry_market(source.request)
            generation = _forecast_confirmation_generation(source.request)

        new_operation_id = f"op_{uuid4().hex}"
        request = await self._authorized_forecast_request(
            market=market,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            confirmation_generation=generation + 1,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            source = _forecast_retry_source(
                repository,
                operation_id=operation_id,
                idempotency_key=idempotency_key,
            )
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_forecast_retry(
                    existing,
                    source=source,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            self._require_live_readiness("Forecast retry")
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.retry_terminal(
                operation_id,
                new_operation_id=new_operation_id,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

    def retry_operation(
        self,
        operation_id: str,
        *,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            source = repository.get(operation_id)
            if source is None:
                raise OperationStateError(f"unknown operation: {operation_id}")
            if not source.status.is_terminal:
                raise OperationStateError(
                    f"operation {operation_id!r} must be terminal before it can be retried"
                )
            if idempotency_key == source.idempotency_key:
                raise OperationStateError("a retry requires a fresh idempotency key")
            if source.kind is OperationKind.FORECAST:
                raise OperationStateError("forecast retries require a fresh forecast preflight")
            if source.kind is OperationKind.EXPERIMENT:
                raise OperationStateError("experiment retries require a fresh experiment preflight")
            if self._handler_for(source.kind) is None:
                raise OperationStateError(
                    f"manual retries for {source.kind.value} operations are not available"
                )

            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is None and repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.retry_terminal(
                operation_id,
                new_operation_id=f"op_{uuid4().hex}",
                idempotency_key=idempotency_key,
            )
        self._wake.set()
        return operation

    async def _authorized_forecast_request(
        self,
        *,
        market: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        confirmation_generation: int,
    ) -> dict[str, JsonValue]:
        preflight = await self._verified_forecast_preflight(
            market=market,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
        )
        return _forecast_request_from_preflight(
            preflight,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            confirmation_generation=confirmation_generation,
        )

    async def _verified_forecast_preflight(
        self,
        *,
        market: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
    ) -> ForecastPreflight:
        preflight = await self._forecast_preflight_service.inspect(market)
        identifier = parse_market_identifier(market)
        if preflight.requested_market != market or preflight.market_ticker != identifier.ticker:
            raise OperationStateError("forecast preflight disagrees with the requested market")
        if preflight.config_fingerprint != expected_config_fingerprint:
            raise OperationStateError("forecast configuration changed after preflight")
        if not preflight.ready:
            details = "; ".join(preflight.blockers) or "validation failed"
            raise OperationStateError(f"forecast preflight is blocked: {details}")
        if preflight.authorization_fingerprint != expected_authorization_fingerprint:
            raise OperationStateError("forecast provider authorization changed after preflight")
        current_preflight_hash = sha256_json(preflight.model_dump(mode="json"))
        if current_preflight_hash != expected_preflight_hash:
            raise OperationStateError("forecast exact preflight changed after confirmation")
        return preflight

    def _require_live_readiness(self, label: str) -> None:
        blockers = self._live_readiness_blockers()
        if blockers:
            raise OperationStateError(f"{label} blocked: {'; '.join(blockers)}")

    def _live_readiness_blockers(self) -> tuple[str, ...]:
        blockers = ReadinessService(self._settings).paid_forecast_blockers()
        if self._worker_started_once and (self._worker is None or self._worker.done()):
            return (*blockers, "operation worker is not running")
        return blockers

    async def _worker_loop(self) -> None:
        while not self._stopping:
            if self._recovery_operation_id is not None:
                if self._recover_operation(self._recovery_operation_id):
                    self._recovery_operation_id = None
                else:
                    await self._wait_for_work()
                continue
            try:
                operation = self._claim_next()
            except Exception:
                logger.exception("Oracle could not claim queued forecasting work.")
                await self._wait_for_work()
                continue
            if operation is None:
                await self._wait_for_work()
                continue

            self._active_operation_id = operation.operation_id
            self._active_task = asyncio.create_task(
                self._dispatch_operation(operation),
                name=f"oracle-{operation.operation_id}",
            )
            try:
                await self._active_task
            except asyncio.CancelledError:
                if not self._stopping:
                    logger.info(
                        "Forecast operation cancellation was acknowledged: %s",
                        operation.operation_id,
                    )
            except Exception:
                logger.exception(
                    "Operation %s escaped its terminal-state handler.",
                    operation.operation_id,
                )
                self._recovery_operation_id = operation.operation_id
            finally:
                self._active_task = None
                self._active_operation_id = None

    def _claim_next(self) -> OperationRecord | None:
        with session_scope(self._session_factory) as session:
            return OperationRepository(session).claim_next()

    async def _wait_for_work(self) -> None:
        self._wake.clear()
        with suppress(TimeoutError):
            await asyncio.wait_for(self._wake.wait(), timeout=1.0)

    def _handler_for(
        self,
        kind: OperationKind,
    ) -> Callable[[OperationRecord], Awaitable[None]] | None:
        handlers: dict[OperationKind, Callable[[OperationRecord], Awaitable[None]]] = {
            OperationKind.FORECAST: self._execute_forecast,
            OperationKind.OUTCOME_SYNC: self._execute_outcome_sync,
            OperationKind.REPLAY: self._execute_replay,
            OperationKind.EXPERIMENT: self._execute_experiment,
        }
        return handlers.get(kind)

    async def _dispatch_operation(self, operation: OperationRecord) -> None:
        handler = self._handler_for(operation.kind)
        if handler is not None:
            await handler(operation)
            return
        with session_scope(self._session_factory) as session:
            OperationRepository(session).mark_failed(
                operation.operation_id,
                error_type="UnsupportedOperationKind",
                error_message=(
                    f"The local worker cannot execute {operation.kind.value} operations yet."
                ),
            )

    def _recover_operation(self, operation_id: str) -> bool:
        try:
            recovered_at = utc_now()
            with session_scope(self._session_factory) as session:
                _close_open_provider_starts(
                    session,
                    detected_at=recovered_at,
                    owner_operation_id=operation_id,
                )
                repository = OperationRepository(session)
                operation = repository.get(operation_id)
                if operation is None or operation.status.is_terminal:
                    return True
                repository.mark_failed(
                    operation_id,
                    error_type="OperationWorkerError",
                    error_message=(
                        "Oracle recovered this operation after its normal terminal-state "
                        "handler failed. Inspect the local process log."
                    ),
                    failed_at=recovered_at,
                )
        except Exception:
            logger.exception(
                "Oracle could not terminalize operation %s; recovery remains pending.",
                operation_id,
            )
            return False
        return True

    async def _execute_forecast(self, operation: OperationRecord) -> None:
        sink = OperationTelemetrySink(
            session_factory=self._session_factory,
            operation_id=operation.operation_id,
        )
        try:
            market = _required_string(operation.request, "market", maximum=512)
            authorized_preflight = _validate_forecast_cost_boundary(operation.request)
            await asyncio.to_thread(self._require_live_readiness, "Forecast execution")
            await self._verified_forecast_preflight(
                market=authorized_preflight.requested_market,
                expected_config_fingerprint=_required_sha256(
                    operation.request,
                    "config_fingerprint",
                ),
                expected_authorization_fingerprint=_required_sha256(
                    operation.request,
                    "authorization_fingerprint",
                ),
                expected_preflight_hash=_required_sha256(
                    operation.request,
                    "preflight_hash",
                ),
            )
            prepared = self._service.prepare(
                ForecastRequest(
                    market=market,
                    telemetry_sink=sink,
                    expected_config_fingerprint=(authorized_preflight.config_fingerprint),
                    operation_id=operation.operation_id,
                ),
                run_id=f"run_{operation.operation_id.removeprefix('op_')}",
                on_run_started=lambda run_id: self._link_run(
                    operation.operation_id,
                    run_id,
                ),
            )
            if prepared.run_id is None:
                raise ForecastRequestError("persisted forecast did not produce a run ID")
            with session_scope(self._session_factory) as session:
                current = OperationRepository(session).get(operation.operation_id)
            if current is not None and current.status is OperationStatus.CANCEL_REQUESTED:
                raise asyncio.CancelledError
            response = await self._service.execute(prepared)
        except asyncio.CancelledError:
            if self._stopping:
                raise
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_cancelled(operation.operation_id)
            return
        except Exception as exc:
            error_type, error_message = _public_error(exc)
            logger.error(
                "Forecast operation %s failed with %s",
                operation.operation_id,
                error_type,
            )
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_failed(
                    operation.operation_id,
                    error_type=error_type,
                    error_message=error_message,
                )
            return

        with session_scope(self._session_factory) as session:
            OperationRepository(session).mark_succeeded(
                operation.operation_id,
                result=_forecast_result(response),
            )

    async def _execute_outcome_sync(self, operation: OperationRecord) -> None:
        sink = OperationOutcomeSyncSink(
            session_factory=self._session_factory,
            operation_id=operation.operation_id,
        )
        try:
            limit = _required_int(operation.request, "limit", minimum=1, maximum=100)
            summary = await self._outcome_sync_service.synchronize(
                operation_id=operation.operation_id,
                limit=limit,
                progress=sink,
            )
        except asyncio.CancelledError:
            if self._stopping:
                raise
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_cancelled(operation.operation_id)
            return
        except Exception as exc:
            error_type, error_message = _public_error(exc)
            logger.error(
                "Outcome synchronization operation %s failed with %s",
                operation.operation_id,
                error_type,
            )
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_failed(
                    operation.operation_id,
                    error_type=error_type,
                    error_message=error_message,
                    result=(
                        _outcome_sync_result(exc.summary)
                        if isinstance(exc, OutcomeSyncPartialError)
                        else None
                    ),
                )
            return

        with session_scope(self._session_factory) as session:
            OperationRepository(session).mark_succeeded(
                operation.operation_id,
                result=_outcome_sync_result(summary),
            )

    async def _execute_replay(self, operation: OperationRecord) -> None:
        sink = OperationReplaySink(
            session_factory=self._session_factory,
            operation_id=operation.operation_id,
        )
        try:
            catalog_id = _required_string(
                operation.request,
                "catalog_id",
                maximum=256,
            )
            content_hash = _required_sha256(operation.request, "content_hash")
            expected_preflight_hash = _required_sha256(
                operation.request,
                "preflight_hash",
            )
            if (
                operation.request.get("uses_live_gemini") is not False
                or operation.request.get("uses_firecrawl") is not False
                or operation.request.get("uses_network") is not False
                or operation.request.get("firecrawl_credit_ceiling") != 0
            ):
                raise OperationStateError(
                    "replay operation request does not preserve its zero-spend boundary"
                )
            current_preflight = self._replay_service.preflight(catalog_id)
            current_preflight_hash = sha256_json(current_preflight.model_dump(mode="json"))
            if current_preflight_hash != expected_preflight_hash:
                raise ReplayDatasetChangedError(
                    f"replay dataset {catalog_id!r} changed after preflight"
                )
            result = await self._replay_service.execute(
                catalog_id,
                expected_content_hash=content_hash,
                on_progress=sink,
                is_cancelled=lambda: self._cancellation_requested(operation.operation_id),
            )
            if self._cancellation_requested(operation.operation_id):
                raise asyncio.CancelledError
            self._validate_replay_result(operation, result)
            with session_scope(self._session_factory) as session:
                ArtifactRepository(session, self._blob_store).register_blob(
                    result.summary_artifact_hash,
                    content_type="application/json",
                    created_at=utc_now(),
                )
                OperationRepository(session).mark_succeeded(
                    operation.operation_id,
                    result=_replay_result(result),
                )
        except asyncio.CancelledError:
            if self._stopping:
                raise
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_cancelled(operation.operation_id)
        except Exception as exc:
            error_type, error_message = _public_error(
                exc,
                repository_root=self._repository_root,
                workspace_root=self._workspace_root,
            )
            logger.error(
                "Replay operation %s failed with %s",
                operation.operation_id,
                error_type,
            )
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_failed(
                    operation.operation_id,
                    error_type=error_type,
                    error_message=error_message,
                )

    async def _execute_experiment(self, operation: OperationRecord) -> None:
        sink = OperationExperimentSink(
            session_factory=self._session_factory,
            operation_id=operation.operation_id,
        )
        try:
            self._require_live_readiness("Experiment execution")
            result = await self._experiment_operations.execute(
                operation,
                on_progress=sink,
                is_cancelled=lambda: self._cancellation_requested(operation.operation_id),
            )
            self._experiment_operations.complete(operation, result)
        except asyncio.CancelledError as exc:
            incomplete_result = _validated_experiment_incomplete_result(operation, exc)
            if self._stopping:
                with session_scope(self._session_factory) as session:
                    OperationRepository(session).mark_interrupted(
                        operation.operation_id,
                        result=incomplete_result,
                    )
                return
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_cancelled(
                    operation.operation_id,
                    result=incomplete_result,
                )
        except Exception as exc:
            error_type, error_message = _public_error(
                exc,
                repository_root=self._repository_root,
                workspace_root=self._workspace_root,
            )
            logger.error(
                "Experiment operation %s failed with %s",
                operation.operation_id,
                error_type,
            )
            failure_result = _validated_experiment_incomplete_result(operation, exc)
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_failed(
                    operation.operation_id,
                    error_type=error_type,
                    error_message=error_message,
                    result=failure_result,
                )

    def _validate_replay_result(
        self,
        operation: OperationRecord,
        result: ReplayExecutionResult,
    ) -> None:
        expected_dataset_id = _required_string(
            operation.request,
            "dataset_id",
            maximum=256,
        )
        expected_mode = _required_string(operation.request, "mode", maximum=64)
        expected_total = _required_int(
            operation.request,
            "total_records",
            minimum=0,
            maximum=MAX_REPLAY_DATASET_RECORDS,
        )
        expected_scored = _required_int(
            operation.request,
            "scored_records",
            minimum=0,
            maximum=MAX_REPLAY_DATASET_RECORDS,
        )
        if expected_scored > expected_total:
            raise OperationStateError(
                "operation request scored_records cannot exceed total_records"
            )
        summary_dataset = result.summary.dataset
        if (
            result.catalog_id != operation.request.get("catalog_id")
            or result.dataset_id != expected_dataset_id
            or result.content_hash != operation.request.get("content_hash")
            or result.mode != expected_mode
            or result.summary.mode != expected_mode
            or summary_dataset is None
            or summary_dataset.dataset_id != expected_dataset_id
            or summary_dataset.content_hash != result.content_hash
            or result.summary.total_cases != expected_total
            or result.summary.scored_cases != expected_scored
            or result.summary.total_cases != len(result.summary.cases)
            or result.summary.scored_cases
            != sum(case.final_evaluation is not None for case in result.summary.cases)
            or result.summary_payload != result.summary.model_dump(mode="json")
        ):
            raise OperationStateError(
                "replay execution result disagrees with its submitted request"
            )
        _require_sha256(result.summary_artifact_hash, label="replay summary artifact hash")
        try:
            stored_payload = self._blob_store.get_json(result.summary_artifact_hash)
            stored_byte_count = self._blob_store.byte_count(result.summary_artifact_hash)
        except (OSError, ValueError) as exc:
            raise OperationStateError(
                "replay execution did not produce a readable summary artifact"
            ) from exc
        if (
            sha256_json(result.summary_payload) != result.summary_artifact_hash
            or stored_payload != result.summary_payload
            or stored_byte_count != result.summary_artifact_byte_count
        ):
            raise OperationStateError("replay summary artifact failed integrity validation")

    def _cancellation_requested(self, operation_id: str) -> bool:
        with session_scope(self._session_factory) as session:
            operation = OperationRepository(session).get(operation_id)
        return operation is None or operation.status in {
            OperationStatus.CANCEL_REQUESTED,
            OperationStatus.CANCELLED,
        }

    def _link_run(self, operation_id: str, run_id: str) -> None:
        with session_scope(self._session_factory) as session:
            OperationRepository(session).link_run(operation_id, run_id)


class OperationTelemetrySink(TelemetrySink):
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        operation_id: str,
    ) -> None:
        self._session_factory = session_factory
        self._operation_id = operation_id

    def emit_stage(self, event: StageTelemetryEvent) -> None:
        payload: dict[str, JsonValue] = {"market_ticker": event.market_ticker}
        if event.duration_ms is not None:
            payload["duration_ms"] = event.duration_ms
        if event.error_type is not None:
            payload["error_type"] = event.error_type
        with session_scope(self._session_factory) as session:
            OperationRepository(session).record_stage(
                self._operation_id,
                stage_name=event.stage_name,
                status=_stage_status(event),
                payload=payload,
                created_at=event.completed_at or event.started_at,
            )


class OperationOutcomeSyncSink(OutcomeSyncProgressSink):
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        operation_id: str,
    ) -> None:
        self._session_factory = session_factory
        self._operation_id = operation_id

    def emit(
        self,
        *,
        stage: str,
        status: StageStatus,
        payload: dict[str, JsonValue],
    ) -> None:
        with session_scope(self._session_factory) as session:
            OperationRepository(session).record_stage(
                self._operation_id,
                stage_name=stage,
                status=status,
                payload=payload,
            )


class OperationReplaySink:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        operation_id: str,
    ) -> None:
        self._session_factory = session_factory
        self._operation_id = operation_id

    def __call__(self, progress: BacktestProgress) -> None:
        payload: dict[str, JsonValue] = {
            "completed_records": progress.completed_records,
            "total_records": progress.total_records,
        }
        if progress.case_id is not None:
            payload["case_id"] = progress.case_id
        status = (
            StageStatus.COMPLETED
            if progress.completed_records == progress.total_records
            else StageStatus.RUNNING
        )
        with session_scope(self._session_factory) as session:
            OperationRepository(session).record_stage(
                self._operation_id,
                stage_name="replay_cases",
                status=status,
                payload=payload,
            )


def _forecast_request_from_preflight(
    preflight: ForecastPreflight,
    *,
    expected_config_fingerprint: str,
    expected_authorization_fingerprint: str,
    expected_preflight_hash: str,
    confirmation_generation: int,
) -> dict[str, JsonValue]:
    authorized_preflight = cast(
        dict[str, JsonValue],
        preflight.model_dump(mode="json"),
    )
    return {
        "requested_market": preflight.requested_market,
        "market": preflight.market_ticker,
        "config_fingerprint": expected_config_fingerprint,
        "authorization_fingerprint": expected_authorization_fingerprint,
        "preflight_hash": expected_preflight_hash,
        "authorized_preflight": authorized_preflight,
        "execution_mode": preflight.execution_mode,
        "provider": preflight.provider,
        "model": preflight.model,
        "thinking_level": preflight.thinking_level,
        "agent_count": preflight.agent_count,
        "agent_roster_fingerprint": preflight.agent_roster_fingerprint,
        "max_retries": preflight.max_retries,
        "gemini_call_ceiling": preflight.gemini_call_ceiling,
        "gemini_provider_request_ceiling": (preflight.gemini_provider_request_ceiling),
        "firecrawl_search_request_ceiling": (preflight.firecrawl_search_request_ceiling),
        "firecrawl_scrape_request_ceiling": (preflight.firecrawl_scrape_request_ceiling),
        "firecrawl_credit_ceiling": preflight.firecrawl_credit_ceiling,
        "uses_live_gemini": preflight.uses_live_gemini,
        "uses_firecrawl": preflight.uses_firecrawl,
        "uses_network": preflight.uses_network,
        "live_cost_confirmation": preflight.confirmation_text,
        "live_cost_confirmed": True,
        "confirmation_generation": confirmation_generation,
    }


def _validate_forecast_cost_boundary(
    request: Mapping[str, JsonValue],
) -> ForecastPreflight:
    raw_preflight = request.get("authorized_preflight")
    if not isinstance(raw_preflight, dict):
        raise OperationStateError("forecast operation request has no authorized preflight")
    try:
        preflight = ForecastPreflight.model_validate(raw_preflight)
    except ValidationError as exc:
        raise OperationStateError(
            "forecast operation request has an invalid authorized preflight"
        ) from exc
    normalized_preflight = cast(
        dict[str, JsonValue],
        preflight.model_dump(mode="json"),
    )
    preflight_hash = _required_sha256(request, "preflight_hash")
    config_fingerprint = _required_sha256(request, "config_fingerprint")
    authorization_fingerprint = _required_sha256(
        request,
        "authorization_fingerprint",
    )
    _required_int(
        request,
        "confirmation_generation",
        minimum=1,
        maximum=1_000_000,
    )
    if (
        raw_preflight != normalized_preflight
        or not preflight.ready
        or preflight.config_fingerprint != config_fingerprint
        or preflight.authorization_fingerprint != authorization_fingerprint
        or sha256_json(normalized_preflight) != preflight_hash
        or request.get("requested_market") != preflight.requested_market
        or request.get("market") != preflight.market_ticker
        or request.get("execution_mode") != preflight.execution_mode
        or request.get("provider") != preflight.provider
        or request.get("model") != preflight.model
        or request.get("thinking_level") != preflight.thinking_level
        or request.get("agent_count") != preflight.agent_count
        or request.get("agent_roster_fingerprint") != preflight.agent_roster_fingerprint
        or request.get("max_retries") != preflight.max_retries
        or request.get("gemini_call_ceiling") != preflight.gemini_call_ceiling
        or request.get("gemini_provider_request_ceiling")
        != preflight.gemini_provider_request_ceiling
        or request.get("firecrawl_search_request_ceiling")
        != preflight.firecrawl_search_request_ceiling
        or request.get("firecrawl_scrape_request_ceiling")
        != preflight.firecrawl_scrape_request_ceiling
        or request.get("firecrawl_credit_ceiling") != preflight.firecrawl_credit_ceiling
        or request.get("uses_live_gemini") is not preflight.uses_live_gemini
        or request.get("uses_firecrawl") is not preflight.uses_firecrawl
        or request.get("uses_network") is not preflight.uses_network
        or request.get("live_cost_confirmation") != preflight.confirmation_text
        or request.get("live_cost_confirmed") is not True
    ):
        raise OperationStateError(
            "forecast operation request disagrees with its authorized preflight"
        )
    return preflight


def _verify_existing_forecast_launch(
    existing: OperationRecord,
    *,
    requested_market: str,
    market_ticker: str,
    config_fingerprint: str,
    authorization_fingerprint: str,
    preflight_hash: str,
) -> OperationRecord:
    if (
        existing.kind is not OperationKind.FORECAST
        or existing.request.get("requested_market") != requested_market
        or existing.request.get("market") != market_ticker
        or existing.request.get("config_fingerprint") != config_fingerprint
        or existing.request.get("authorization_fingerprint") != authorization_fingerprint
        or existing.request.get("preflight_hash") != preflight_hash
    ):
        raise OperationStateError(
            f"idempotency key {existing.idempotency_key!r} was already used for "
            "a different operation"
        )
    _validate_forecast_cost_boundary(existing.request)
    return existing


def _forecast_retry_source(
    repository: OperationRepository,
    *,
    operation_id: str,
    idempotency_key: str,
) -> OperationRecord:
    source = repository.get(operation_id)
    if source is None:
        raise OperationStateError(f"unknown operation: {operation_id}")
    if not source.status.is_terminal:
        raise OperationStateError(
            f"operation {operation_id!r} must be terminal before it can be retried"
        )
    if source.kind is not OperationKind.FORECAST:
        raise OperationStateError("forecast retry requires a forecast operation")
    if idempotency_key == source.idempotency_key:
        raise OperationStateError("a retry requires a fresh idempotency key")
    return source


def _verify_existing_forecast_retry(
    existing: OperationRecord,
    *,
    source: OperationRecord,
    config_fingerprint: str,
    authorization_fingerprint: str,
    preflight_hash: str,
) -> OperationRecord:
    if (
        existing.kind is not OperationKind.FORECAST
        or existing.retry_of_operation_id != source.operation_id
        or existing.request.get("config_fingerprint") != config_fingerprint
        or existing.request.get("authorization_fingerprint") != authorization_fingerprint
        or existing.request.get("preflight_hash") != preflight_hash
    ):
        raise OperationStateError(
            f"idempotency key {existing.idempotency_key!r} was already used for "
            "a different operation"
        )
    _validate_forecast_cost_boundary(existing.request)
    return existing


def _forecast_retry_market(request: Mapping[str, JsonValue]) -> str:
    return _required_string(request, "market", maximum=512)


def _forecast_confirmation_generation(request: Mapping[str, JsonValue]) -> int:
    value = request.get("confirmation_generation")
    if value is None:
        return 0
    return _required_int(
        request,
        "confirmation_generation",
        minimum=1,
        maximum=999_999,
    )


def _stage_status(event: StageTelemetryEvent) -> StageStatus:
    statuses = {
        "started": StageStatus.RUNNING,
        "completed": StageStatus.COMPLETED,
        "failed": StageStatus.FAILED,
    }
    return statuses[event.status]


def _forecast_result(response: ForecastResponse) -> dict[str, JsonValue]:
    result = response.result
    return {
        "run_id": response.run_id,
        "market_ticker": response.market_ticker,
        "blind_probability": result.raw_aggregation.probability,
        "final_probability": result.final_aggregation.probability,
        "recommendation": result.recommendation.action.value,
    }


def _outcome_sync_result(summary: OutcomeSyncSummary) -> dict[str, JsonValue]:
    return {
        "selected_markets": summary.selected_markets,
        "local_repairs_selected": summary.local_repairs_selected,
        "provider_candidates_selected": summary.provider_candidates_selected,
        "provider_requests": summary.provider_requests,
        "observations_persisted": summary.observations_persisted,
        "outcomes_accepted": summary.outcomes_accepted,
        "evaluated_runs": summary.evaluated_runs,
        "forecast_evaluations": summary.forecast_evaluations,
        "policy_evaluations": summary.policy_evaluations,
        "resolved_markets": list(summary.resolved_markets),
        "unresolved_markets": list(summary.unresolved_markets),
        "debt_markets": list(summary.debt_markets),
        "failure_count": len(summary.failures),
    }


def _replay_result(result: ReplayExecutionResult) -> dict[str, JsonValue]:
    return {
        "catalog_id": result.catalog_id,
        "dataset_id": result.dataset_id,
        "content_hash": result.content_hash,
        "mode": result.mode,
        "total_cases": result.summary.total_cases,
        "scored_cases": result.summary.scored_cases,
        "summary_artifact_hash": result.summary_artifact_hash,
        "summary_artifact_byte_count": result.summary_artifact_byte_count,
    }


def _public_error(
    exc: Exception,
    *,
    repository_root: Path | None = None,
    workspace_root: Path | None = None,
) -> tuple[str, str]:
    if isinstance(
        exc,
        (
            ForecastModeError,
            ForecastRequestError,
            MarketIdentifierError,
            MarketLivenessError,
            OperationStateError,
            ToolCostCeilingError,
        ),
    ):
        return type(exc).__name__, str(exc)[:1000]
    if isinstance(exc, OutcomeSyncPartialError):
        return type(exc).__name__, str(exc)[:1000]
    if isinstance(exc, ReplayCatalogError):
        message = str(exc)
        if repository_root is not None:
            message = message.replace(str(repository_root), ".")
        if workspace_root is not None:
            message = message.replace(str(workspace_root), ".")
        return type(exc).__name__, message[:1000]
    if isinstance(exc, ExperimentCatalogError):
        message = str(exc)
        if repository_root is not None:
            message = message.replace(str(repository_root), ".")
        if workspace_root is not None:
            message = message.replace(str(workspace_root), ".")
        return type(exc).__name__, message[:1000]
    if isinstance(exc, ExperimentProviderContractError):
        return type(exc).__name__, str(exc)[:1000]
    return (
        type(exc).__name__,
        "Operation execution failed. Inspect the local Oracle process for the failure type.",
    )


def _validated_experiment_incomplete_result(
    operation: OperationRecord,
    exc: BaseException,
) -> dict[str, JsonValue] | None:
    receipt = experiment_incomplete_usage_receipt(exc)
    if receipt is None:
        return None
    if not _incomplete_receipt_matches_operation(receipt, operation):
        logger.error(
            "Discarded an experiment usage receipt that did not match operation %s",
            operation.operation_id,
        )
        return None
    return cast(dict[str, JsonValue], receipt.model_dump(mode="json"))


def _incomplete_receipt_matches_operation(
    receipt: ExperimentIncompleteUsageReceipt,
    operation: OperationRecord,
) -> bool:
    market_count = operation.request.get("market_count")
    return (
        receipt.catalog_id == operation.request.get("catalog_id")
        and receipt.config_fingerprint == operation.request.get("config_fingerprint")
        and receipt.authorization_fingerprint == operation.request.get("authorization_fingerprint")
        and type(market_count) is int
        and receipt.requested_markets == market_count
    )


def _required_string(
    payload: Mapping[str, JsonValue],
    key: str,
    *,
    maximum: int | None = None,
) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ForecastRequestError(f"operation request is missing {key}")
    if maximum is not None and len(value) > maximum:
        raise OperationStateError(f"operation request {key} must not exceed {maximum} characters")
    return value


def _required_sha256(payload: Mapping[str, JsonValue], key: str) -> str:
    value = _required_string(payload, key, maximum=64)
    _require_sha256(value, label=f"operation request {key}")
    return value


def _required_int(
    payload: Mapping[str, JsonValue],
    key: str,
    *,
    minimum: int,
    maximum: int,
) -> int:
    value = payload.get(key)
    if type(value) is not int or not minimum <= value <= maximum:
        raise OperationStateError(
            f"operation request {key} must be an integer from {minimum} through {maximum}"
        )
    return value


def _require_sha256(value: str, *, label: str) -> None:
    if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
        raise OperationStateError(f"{label} must be a lowercase SHA-256 digest")


def _transient_kalshi_error(exc: KalshiClientError) -> bool:
    """Rate limits, server errors and transport failures, as opposed to a bad market."""
    status = exc.status_code
    if status is not None:
        return status == 429 or status >= 500
    return isinstance(exc.__cause__, httpx.TransportError)


def _require_bounded_string(
    value: str,
    *,
    label: str,
    minimum: int,
    maximum: int,
) -> None:
    if not isinstance(value, str) or not minimum <= len(value) <= maximum:
        raise OperationStateError(
            f"{label} must contain from {minimum} through {maximum} characters"
        )
