from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from datetime import datetime
from typing import Protocol, cast
from uuid import uuid4

import httpx
from pydantic import ValidationError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, StageStatus
from oracle.forecasting.profile import ForecastProfile
from oracle.observability.provider_receipts import build_crash_recovery_receipt
from oracle.observability.telemetry import StageTelemetryEvent, TelemetrySink
from oracle.persistence.manifest import current_mandate_fingerprint
from oracle.persistence.models import OperationKind, OperationStatus
from oracle.persistence.provider_receipts import ProviderAttemptReceiptRepository
from oracle.persistence.repositories import (
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import session_scope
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
from oracle.tools.schemas import ToolCostCeilingError
from oracle.venue.kalshi.liveness import MarketLivenessError
from oracle.venue.kalshi.rest import KalshiClientError
from oracle.venue.kalshi.urls import MarketIdentifierError, parse_market_identifier

logger = logging.getLogger(__name__)


class OperationManagerClosedError(RuntimeError):
    pass


class ForecastPreflightInspector(Protocol):
    async def inspect(
        self, market_input: str, *, profile: ForecastProfile | None = None
    ) -> ForecastPreflight:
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
        forecast_preflight_service: ForecastPreflightInspector | None = None,
    ) -> None:
        self._settings = settings
        self._service = ForecastService(
            settings,
            session_factory=session_factory,
        )
        self._forecast_preflight_service = forecast_preflight_service or ForecastPreflightService(
            settings
        )
        self._session_factory = session_factory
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
        profile: ForecastProfile | None = None,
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
            raise CampaignMandatePinError(expected=expected_config_fingerprint, observed=observed)
        preflight = await self._campaign_preflight(market, profile)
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

    async def _campaign_preflight(
        self, market: str, profile: ForecastProfile | None
    ) -> ForecastPreflight:
        try:
            preflight = await self._forecast_preflight_service.inspect(market, profile=profile)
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
        profile: ForecastProfile | None = None,
    ) -> ForecastPreflight:
        preflight = await self._forecast_preflight_service.inspect(market, profile=profile)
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
                profile=authorized_preflight.forecast_profile,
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


def _public_error(exc: Exception) -> tuple[str, str]:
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
