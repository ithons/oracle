from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import Protocol
from uuid import uuid4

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
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.observability.telemetry import StageTelemetryEvent, TelemetrySink
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.repositories import (
    ArtifactRepository,
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import session_scope
from oracle.services.execution import (
    FileExecutionLease,
    OperationBusyError,
    execution_lease_path,
)
from oracle.services.experiments import (
    ExperimentCatalogEntry,
    ExperimentCatalogError,
    ExperimentPreflight,
    ExperimentProviderContractError,
)
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastResponse,
    ForecastService,
)
from oracle.services.preflight import (
    FIRECRAWL_CREDIT_CEILING,
    LIVE_COST_CONFIRMATION_TEXT,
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
from oracle.services.runtime import ForecastEngineChoice, ResearchEngineChoice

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
        repository_root: Path | None = None,
    ) -> None:
        self._settings = settings
        self._repository_root = (repository_root or _repository_root()).resolve()
        self._service = ForecastService(settings)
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
            catalog=ReplayCatalog(self._repository_root),
            blob_store=self._blob_store,
        )
        experiment_factory = experiment_service_factory or LiveExperimentServiceFactory(
            settings=settings,
            repository_root=self._repository_root,
            blob_store=self._blob_store,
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
        self._stopping = False

    async def start(self) -> None:
        if self._worker is not None:
            return
        self._stopping = False
        self._lease.acquire()
        try:
            with session_scope(self._session_factory) as session:
                OperationRepository(session).reconcile_interrupted()
            self._worker = asyncio.create_task(
                self._worker_loop(),
                name="oracle-operation-worker",
            )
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
                with session_scope(self._session_factory) as session:
                    OperationRepository(session).reconcile_interrupted()
            except Exception:
                logger.exception("Oracle could not reconcile interrupted work during shutdown.")
            finally:
                self._lease.release()

    def submit_forecast(
        self,
        *,
        market: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> OperationRecord:
        if self._stopping:
            raise OperationManagerClosedError("Oracle is shutting down and cannot start work.")
        if not confirm_live_cost:
            raise OperationStateError("forecast submission requires live cost confirmation")
        identifier = parse_market_identifier(market)
        request: dict[str, JsonValue] = {
            "market": identifier.ticker,
            "model": "gemini-3.6-flash",
            "thinking_level": "high",
            "firecrawl_credit_ceiling": FIRECRAWL_CREDIT_CEILING,
            "live_cost_confirmation": LIVE_COST_CONFIRMATION_TEXT,
            "live_cost_confirmed": True,
        }
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return repository.submit(
                    operation_id=existing.operation_id,
                    kind=OperationKind.FORECAST,
                    idempotency_key=idempotency_key,
                    request=request,
                )
            self._require_live_readiness("Forecast")
            if repository.list_active_operations(limit=1):
                raise OperationBusyError(
                    "Oracle is already running work. Wait for it to finish or cancel it."
                )
            operation = repository.submit(
                operation_id=f"op_{uuid4().hex}",
                kind=OperationKind.FORECAST,
                idempotency_key=idempotency_key,
                request=request,
            )
        self._wake.set()
        return operation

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
            raise OperationManagerClosedError(
                "Oracle is shutting down and cannot start work."
            )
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
            raise OperationManagerClosedError(
                "Oracle is shutting down and cannot start work."
            )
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
            if source.kind is OperationKind.FORECAST and not confirm_live_cost:
                raise OperationStateError(
                    "forecast retries require a new confirmation of live provider cost"
                )
            if source.kind is OperationKind.EXPERIMENT:
                raise OperationStateError(
                    "experiment retries require a fresh experiment preflight"
                )
            if self._handler_for(source.kind) is None:
                raise OperationStateError(
                    f"manual retries for {source.kind.value} operations are not available"
                )

            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is None and source.kind is OperationKind.FORECAST:
                self._require_live_readiness("Forecast retry")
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

    def _require_live_readiness(self, label: str) -> None:
        blockers = ReadinessService(self._settings).real_forecast_blockers(
            forecast_engine=ForecastEngineChoice.LLM,
            research_engine=ResearchEngineChoice.LLM,
        )
        if blockers:
            raise OperationStateError(f"{label} blocked: {'; '.join(blockers)}")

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
            with session_scope(self._session_factory) as session:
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
            prepared = self._service.prepare(
                ForecastRequest(
                    market=market,
                    persist=True,
                    telemetry_sink=sink,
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
            result = await self._experiment_operations.execute(
                operation,
                on_progress=sink,
                is_cancelled=lambda: self._cancellation_requested(
                    operation.operation_id
                ),
            )
            self._experiment_operations.complete(operation, result)
        except asyncio.CancelledError:
            if self._stopping:
                raise
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_cancelled(operation.operation_id)
        except Exception as exc:
            error_type, error_message = _public_error(
                exc,
                repository_root=self._repository_root,
            )
            logger.error(
                "Experiment operation %s failed with %s",
                operation.operation_id,
                error_type,
            )
            with session_scope(self._session_factory) as session:
                OperationRepository(session).mark_failed(
                    operation.operation_id,
                    error_type=error_type,
                    error_message=error_message,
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
) -> tuple[str, str]:
    if isinstance(
        exc,
        (ForecastModeError, ForecastRequestError, MarketIdentifierError, OperationStateError),
    ):
        return type(exc).__name__, str(exc)[:1000]
    if isinstance(exc, OutcomeSyncPartialError):
        return type(exc).__name__, str(exc)[:1000]
    if isinstance(exc, ReplayCatalogError):
        message = str(exc)
        if repository_root is not None:
            message = message.replace(str(repository_root), ".")
        return type(exc).__name__, message[:1000]
    if isinstance(exc, ExperimentCatalogError):
        message = str(exc)
        if repository_root is not None:
            message = message.replace(str(repository_root), ".")
        return type(exc).__name__, message[:1000]
    if isinstance(exc, ExperimentProviderContractError):
        return type(exc).__name__, str(exc)[:1000]
    return (
        type(exc).__name__,
        "Operation execution failed. Inspect the local Oracle process for the failure type.",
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


def _repository_root() -> Path:
    return Path(__file__).resolve().parents[3]
