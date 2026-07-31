from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from uuid import uuid4

from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.types import JsonValue, StageStatus
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.observability.telemetry import StageTelemetryEvent, TelemetrySink
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.repositories import (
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
from oracle.services.readiness import ForecastModeError

logger = logging.getLogger(__name__)


class OperationManagerClosedError(RuntimeError):
    pass


class ForecastOperationManager:
    """Runs one durable local operation at a time without hiding interrupted work."""

    def __init__(
        self,
        *,
        settings: Settings,
        session_factory: sessionmaker[Session],
    ) -> None:
        self._service = ForecastService(settings)
        self._session_factory = session_factory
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
        market = _required_string(operation.request, "market")
        sink = OperationTelemetrySink(
            session_factory=self._session_factory,
            operation_id=operation.operation_id,
        )
        try:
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


def _public_error(exc: Exception) -> tuple[str, str]:
    if isinstance(
        exc,
        (ForecastModeError, ForecastRequestError, MarketIdentifierError, OperationStateError),
    ):
        return type(exc).__name__, str(exc)[:1000]
    return (
        type(exc).__name__,
        "Forecast execution failed. Inspect the local Oracle process for the failure type.",
    )


def _required_string(payload: Mapping[str, JsonValue], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ForecastRequestError(f"operation request is missing {key}")
    return value
