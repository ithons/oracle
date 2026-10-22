from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as ApiPath
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AwareDatetime
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from oracle import __version__
from oracle.api.evaluation_cohorts import create_evaluation_cohort_router
from oracle.api.evaluation_debt import create_evaluation_debt_router
from oracle.api.experiment_routes import create_experiment_router
from oracle.api.jobs import (
    ForecastOperationManager,
    OperationManagerClosedError,
)
from oracle.api.schemas import (
    ForecastPreflightPayload,
    ForecastPreflightRequest,
    ForecastStartPayload,
    ForecastStartRequest,
    OperationDetailPayload,
    OperationEventPayload,
    OperationListPayload,
    OperationPayload,
    OperationRetryPayload,
    OperationRetryRequest,
    OutcomeHistoryPayload,
    OutcomeMarketStatusPayload,
    OutcomeObservationPayload,
    OutcomeStatusListPayload,
    OutcomeSyncPayload,
    OutcomeSyncRequest,
    ReadinessCheckPayload,
    ReadinessPayload,
    ReplayCatalogPayload,
    ReplayPreflightPayload,
    ReplayPreflightRequest,
    ReplayStartPayload,
    ReplayStartRequest,
    ReplaySummaryPayload,
    RunListPayload,
    SystemContextPayload,
    SystemPathPayload,
)
from oracle.api.security import BrowserSecurity, LocalBrowserSecurityMiddleware
from oracle.api.system_routes import create_system_router
from oracle.api.trading_routes import create_trading_router, trading_status_payload
from oracle.config import Settings, load_settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import KalshiClientError
from oracle.market.urls import MarketIdentifierError
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.models import ArtifactRow, OperationKind, OperationStatus
from oracle.persistence.repositories import (
    InspectionRepository,
    OperationRepository,
    OperationStateError,
    OutcomeRepository,
)
from oracle.persistence.session import create_db_engine, create_session_factory, session_scope
from oracle.runtime_assets import frontend_dist_dir, runtime_asset_root
from oracle.services.campaign_supervisor import CampaignSupervisor
from oracle.services.execution import OperationBusyError
from oracle.services.experiments import (
    ExperimentCatalogError,
    ExperimentProviderContractError,
)
from oracle.services.preflight import (
    LIVE_COST_CONFIRMATION_TEXT,
    ForecastPreflightService,
)
from oracle.services.readiness import ReadinessCheck, ReadinessService
from oracle.services.replay import (
    ReplayCatalog,
    ReplayCatalogError,
    ReplayDatasetChangedError,
    ReplayService,
)
from oracle.workspace import ConfigSource, RuntimeLayout


class DatabaseNotReadyError(RuntimeError):
    pass


def create_app(
    session_factory: sessionmaker[Session] | None = None,
    *,
    settings: Settings | None = None,
    security: BrowserSecurity | None = None,
    operation_manager: ForecastOperationManager | None = None,
    preflight_service: ForecastPreflightService | None = None,
    replay_service: ReplayService | None = None,
    runtime_layout: RuntimeLayout | None = None,
    repository_root: Path | None = None,
    workspace_root: Path | None = None,
    frontend_dir: Path | None = None,
    campaign_supervisor: CampaignSupervisor | None = None,
    clock: Callable[[], datetime] = utc_now,
) -> FastAPI:
    if runtime_layout is not None and settings is not None and settings != runtime_layout.settings:
        raise ValueError("runtime_layout and settings must describe the same configuration")
    if runtime_layout is not None and (repository_root is not None or workspace_root is not None):
        raise ValueError("runtime_layout cannot be combined with independent runtime roots")
    if runtime_layout is not None:
        repository_root = runtime_layout.assets.root
        workspace_root = runtime_layout.workspace.root
    factory = session_factory
    runtime_settings = settings or (runtime_layout.settings if runtime_layout is not None else None)
    manager = operation_manager
    preflight = preflight_service
    replay = replay_service
    startup_error: str | None = None

    def get_settings() -> Settings:
        nonlocal runtime_settings
        if runtime_settings is None:
            runtime_settings = load_settings()
        return runtime_settings

    def get_session_factory() -> sessionmaker[Session]:
        nonlocal factory
        if factory is None:
            factory = _default_session_factory(get_settings())
        return factory

    def get_preflight_service() -> ForecastPreflightService:
        nonlocal preflight
        if preflight is None:
            preflight = ForecastPreflightService(get_settings())
        return preflight

    def get_replay_service() -> ReplayService:
        nonlocal replay
        if replay is None:
            replay = ReplayService(
                catalog=ReplayCatalog(
                    repository_root or runtime_asset_root(),
                    workspace_root=workspace_root,
                ),
                blob_store=BlobStore(get_settings().storage.blob_dir),
            )
        return replay

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        nonlocal manager, startup_error
        try:
            if manager is None:
                manager = ForecastOperationManager(
                    settings=get_settings(),
                    session_factory=get_session_factory(),
                    replay_service=get_replay_service(),
                    forecast_preflight_service=get_preflight_service(),
                    repository_root=repository_root,
                    workspace_root=workspace_root,
                )
            await manager.start()
            if campaign_supervisor is not None:
                campaign_supervisor.set_dispatcher(manager)
                await campaign_supervisor.start()
            application.state.operation_manager = manager
        except (
            DatabaseNotReadyError,
            OperationBusyError,
            OSError,
            SQLAlchemyError,
            ValueError,
        ) as exc:
            startup_error = str(exc)
            application.state.operation_manager = None
        try:
            yield
        finally:
            if campaign_supervisor is not None:
                await campaign_supervisor.stop()
            active_manager = application.state.operation_manager
            if isinstance(active_manager, ForecastOperationManager):
                await active_manager.stop()

    app = FastAPI(
        title="Oracle Forecasting Workbench",
        version=__version__,
        docs_url=None,
        redoc_url=None,
        openapi_url="/api/openapi.json",
        lifespan=lifespan,
    )
    browser_security = security or BrowserSecurity()
    app.add_middleware(
        LocalBrowserSecurityMiddleware,
        security=browser_security,
    )

    @app.exception_handler(OperationStateError)
    async def operation_state_error(
        _request: Request,
        exc: OperationStateError,
    ) -> JSONResponse:
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    app.include_router(
        create_evaluation_cohort_router(
            lambda: _ready_factory(get_session_factory),
        )
    )
    app.include_router(
        create_evaluation_debt_router(
            lambda: _ready_factory(get_session_factory),
        )
    )
    app.include_router(
        create_system_router(
            session_factory_provider=lambda: _ready_factory(get_session_factory),
            settings_provider=get_settings,
            runtime_layout=runtime_layout,
        )
    )
    app.include_router(
        create_trading_router(lambda: _ready_factory(get_session_factory), clock=clock)
    )

    def require_manager() -> ForecastOperationManager:
        active_manager = getattr(app.state, "operation_manager", None)
        if not isinstance(active_manager, ForecastOperationManager):
            raise HTTPException(
                status_code=503,
                detail=startup_error or "Oracle operation services are not ready.",
            )
        return active_manager

    def replay_error_detail(exc: ReplayCatalogError) -> str:
        root = (repository_root or runtime_asset_root()).resolve()
        detail = str(exc).replace(str(root), ".")
        if workspace_root is not None:
            detail = detail.replace(str(workspace_root.resolve()), ".")
        return detail

    app.include_router(
        create_experiment_router(
            manager_provider=require_manager,
            repository_root=(repository_root or runtime_asset_root()).resolve(),
            workspace_root=workspace_root,
        )
    )

    @app.get("/api/v1/health", response_model=None)
    async def health() -> dict[str, str] | JSONResponse:
        try:
            with session_scope(get_session_factory()) as session:
                InspectionRepository(session).list_runs(limit=1)
        except (DatabaseNotReadyError, SQLAlchemyError) as exc:
            return JSONResponse(
                status_code=503,
                content={
                    "status": "setup_required",
                    "version": __version__,
                    "detail": str(exc),
                },
            )
        return {"status": "ok", "version": __version__}

    @app.get("/api/v1/system/readiness")
    async def readiness() -> ReadinessPayload:
        settings = get_settings()
        report = await asyncio.to_thread(lambda: ReadinessService(settings).inspect(deep=True))
        trading_status = None
        try:
            with session_scope(get_session_factory()) as session:
                trading_status = trading_status_payload(session, now=clock())
        except (DatabaseNotReadyError, SQLAlchemyError, ValueError):
            pass
        checks = (
            *(_readiness_check_payload(check) for check in report.checks),
            _operation_worker_check(app, startup_error),
        )
        if any(check.status == "blocked" for check in checks):
            status: Literal["ready", "degraded", "blocked"] = "blocked"
        elif any(check.status == "warning" for check in checks):
            status = "degraded"
        else:
            status = "ready"
        return ReadinessPayload(
            status=status,
            version=__version__,
            checked_at=utc_now(),
            checks=checks,
            csrf_token=browser_security.csrf_token,
            runtime=(
                _system_context_payload(runtime_layout)
                if runtime_layout is not None
                else None
            ),
            trading=trading_status,
        )

    @app.get("/api/v1/runs")
    async def list_runs(
        query: Annotated[str, Query(max_length=160)] = "",
        view: Literal["all", "attention", "resolved"] = "all",
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> RunListPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            repository = InspectionRepository(session)
            outcome_available = True if view == "resolved" else None
            attention_only = view == "attention"
            runs = repository.list_runs(
                limit=limit,
                offset=offset,
                query=query,
                outcome_available=outcome_available,
                attention_only=attention_only,
            )
            total = repository.count_runs(
                query=query,
                outcome_available=outcome_available,
                attention_only=attention_only,
            )
        return RunListPayload(runs=runs, total=total, limit=limit, offset=offset)

    @app.get("/api/v1/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, JsonValue]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            payload = InspectionRepository(session).get_run_detail(run_id)
        if payload is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return _normalize_run_detail(payload)

    @app.get("/api/v1/runs/{run_id}/evaluations")
    async def get_run_evaluations(run_id: str) -> dict[str, object]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            evaluations = InspectionRepository(session).get_run_evaluations(run_id)
        if evaluations is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return {"run_id": run_id, "evaluations": list(evaluations)}

    @app.get("/api/v1/markets/{market_ticker}/runs")
    async def get_market_runs(
        market_ticker: str,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, object]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            repository = InspectionRepository(session)
            runs = repository.list_market_runs(
                market_ticker,
                limit=limit,
                offset=offset,
            )
            total = repository.count_market_runs(market_ticker)
            market_exists = repository.market_exists(market_ticker)
        if not market_exists:
            raise HTTPException(status_code=404, detail=f"unknown market: {market_ticker}")
        return {
            "market_ticker": market_ticker,
            "runs": list(runs),
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    @app.get("/api/v1/markets/{market_ticker}/outcome")
    async def get_market_outcome(market_ticker: str) -> dict[str, JsonValue]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            outcome = InspectionRepository(session).get_market_outcome(market_ticker)
        if outcome is None:
            raise HTTPException(
                status_code=404,
                detail=f"no outcome recorded for market: {market_ticker}",
            )
        return outcome

    @app.post("/api/v1/forecasts", status_code=202)
    async def start_forecast(request: ForecastStartRequest) -> ForecastStartPayload:
        if not request.confirm_live_cost:
            raise HTTPException(
                status_code=422,
                detail=(
                    "Confirm the live provider envelope before starting. "
                    f"{LIVE_COST_CONFIRMATION_TEXT}"
                ),
            )
        try:
            operation = await require_manager().submit_forecast(
                market=request.market,
                expected_config_fingerprint=request.config_fingerprint,
                expected_authorization_fingerprint=(request.authorization_fingerprint),
                expected_preflight_hash=request.preflight_hash,
                idempotency_key=request.idempotency_key,
                confirm_live_cost=request.confirm_live_cost,
            )
        except MarketIdentifierError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except KalshiClientError as exc:
            status_code = 404 if exc.status_code == 404 else 502
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc
        except OperationBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationManagerClosedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except OperationStateError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail=f"Forecast preflight could not be verified: {exc}",
            ) from exc
        return ForecastStartPayload(operation=OperationPayload.from_record(operation))

    @app.post("/api/v1/forecasts/preflight")
    async def forecast_preflight(
        request: ForecastPreflightRequest,
    ) -> ForecastPreflightPayload:
        try:
            result = await get_preflight_service().inspect(request.market)
            return ForecastPreflightPayload(
                **result.model_dump(mode="python"),
                preflight_hash=sha256_json(result.model_dump(mode="json")),
            )
        except MarketIdentifierError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except KalshiClientError as exc:
            status_code = 404 if exc.status_code == 404 else 502
            raise HTTPException(status_code=status_code, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail=f"Market cannot be compiled for a price-blind forecast: {exc}",
            ) from exc

    @app.post("/api/v1/outcomes/sync", status_code=202)
    async def start_outcome_sync(request: OutcomeSyncRequest) -> OutcomeSyncPayload:
        try:
            operation = require_manager().submit_outcome_sync(
                idempotency_key=request.idempotency_key,
                limit=request.limit,
            )
        except OperationBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationManagerClosedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except OperationStateError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return OutcomeSyncPayload(operation=OperationPayload.from_record(operation))

    @app.get("/api/v1/outcomes/status")
    async def list_outcome_statuses(
        limit: Annotated[int, Query(ge=1, le=100)] = 100,
        offset: Annotated[int, Query(ge=0, le=1_000_000)] = 0,
    ) -> OutcomeStatusListPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            statuses = OutcomeRepository(session).list_statuses(
                limit=limit,
                offset=offset,
            )
        return OutcomeStatusListPayload(
            markets=tuple(OutcomeMarketStatusPayload.from_record(status) for status in statuses),
            limit=limit,
            offset=offset,
        )

    @app.get("/api/v1/outcomes/history")
    async def list_outcome_history(
        market_ticker: Annotated[str | None, Query(max_length=128)] = None,
        operation_id: Annotated[str | None, Query(max_length=64)] = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 100,
        offset: Annotated[int, Query(ge=0, le=1_000_000)] = 0,
    ) -> OutcomeHistoryPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            observations = OutcomeRepository(session).list_observations(
                market_ticker=market_ticker,
                operation_id=operation_id,
                limit=limit,
                offset=offset,
            )
        return OutcomeHistoryPayload(
            observations=tuple(
                OutcomeObservationPayload.from_record(observation) for observation in observations
            ),
            market_ticker=market_ticker,
            operation_id=operation_id,
            limit=limit,
            offset=offset,
        )

    @app.get("/api/v1/replays/catalog")
    async def list_replay_catalog() -> ReplayCatalogPayload:
        try:
            datasets = get_replay_service().list_datasets()
        except ReplayCatalogError as exc:
            raise HTTPException(
                status_code=422,
                detail=replay_error_detail(exc),
            ) from exc
        return ReplayCatalogPayload(datasets=datasets)

    @app.post("/api/v1/replays/preflight")
    async def replay_preflight(
        request: ReplayPreflightRequest,
    ) -> ReplayPreflightPayload:
        try:
            result = get_replay_service().preflight(request.catalog_id)
        except ReplayCatalogError as exc:
            raise HTTPException(
                status_code=_replay_catalog_error_status(exc),
                detail=replay_error_detail(exc),
            ) from exc
        return ReplayPreflightPayload(preflight=result)

    @app.post("/api/v1/replays", status_code=202)
    async def start_replay(request: ReplayStartRequest) -> ReplayStartPayload:
        try:
            operation = require_manager().submit_replay(
                catalog_id=request.catalog_id,
                expected_content_hash=request.content_hash,
                idempotency_key=request.idempotency_key,
            )
        except ReplayDatasetChangedError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ReplayCatalogError as exc:
            raise HTTPException(
                status_code=_replay_catalog_error_status(exc),
                detail=replay_error_detail(exc),
            ) from exc
        except OperationBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationManagerClosedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except OperationStateError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ReplayStartPayload(operation=OperationPayload.from_record(operation))

    @app.get("/api/v1/replays/{operation_id}/summary")
    async def get_replay_summary(
        operation_id: Annotated[str, ApiPath(min_length=1, max_length=64)],
    ) -> ReplaySummaryPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            operation = OperationRepository(session).get(operation_id)
        if operation is None or operation.kind is not OperationKind.REPLAY:
            raise HTTPException(
                status_code=404,
                detail=f"unknown replay operation: {operation_id}",
            )
        if operation.status is not OperationStatus.SUCCEEDED or operation.result is None:
            raise HTTPException(
                status_code=409,
                detail=f"replay operation {operation_id!r} has no completed summary",
            )
        artifact_hash = operation.result.get("summary_artifact_hash")
        if not isinstance(artifact_hash, str):
            raise HTTPException(
                status_code=409,
                detail=f"replay operation {operation_id!r} has no summary artifact",
            )
        try:
            blob_store = BlobStore(get_settings().storage.blob_dir)
            payload = blob_store.get_json(artifact_hash)
            artifact_byte_count = blob_store.byte_count(artifact_hash)
            if sha256_json(payload) != artifact_hash:
                raise ValueError("summary artifact content does not match its hash")
            summary = ReplaySummaryPayload.model_validate(
                {
                    "operation_id": operation_id,
                    "summary_artifact_hash": artifact_hash,
                    "summary": payload,
                }
            )
        except (OSError, ValueError) as exc:
            raise HTTPException(
                status_code=409,
                detail=f"replay operation {operation_id!r} has an invalid summary artifact",
            ) from exc
        with session_scope(_ready_factory(get_session_factory)) as session:
            artifact_record = session.get(ArtifactRow, artifact_hash)
        if (
            artifact_record is None
            or artifact_record.content_type != "application/json"
            or artifact_record.byte_count != artifact_byte_count
        ):
            raise HTTPException(
                status_code=409,
                detail=f"replay operation {operation_id!r} has an invalid summary artifact",
            )
        result = operation.result
        request_payload = operation.request
        summary_dataset = summary.summary.dataset
        if (
            summary_dataset is None
            or result.get("catalog_id") != request_payload.get("catalog_id")
            or result.get("dataset_id") != request_payload.get("dataset_id")
            or result.get("content_hash") != request_payload.get("content_hash")
            or result.get("mode") != request_payload.get("mode")
            or summary_dataset.dataset_id != result.get("dataset_id")
            or summary_dataset.content_hash != result.get("content_hash")
            or summary.summary.mode != result.get("mode")
            or summary.summary.total_cases != request_payload.get("total_records")
            or summary.summary.scored_cases != request_payload.get("scored_records")
            or summary.summary.total_cases != result.get("total_cases")
            or summary.summary.scored_cases != result.get("scored_cases")
            or len(summary.summary.cases) != summary.summary.total_cases
            or sum(case.final_evaluation is not None for case in summary.summary.cases)
            != summary.summary.scored_cases
            or artifact_byte_count != result.get("summary_artifact_byte_count")
        ):
            raise HTTPException(
                status_code=409,
                detail=f"replay operation {operation_id!r} summary disagrees with its result",
            )
        return summary

    @app.get("/api/v1/operations")
    async def list_operations(
        statuses: Annotated[
            tuple[OperationStatus, ...] | None,
            Query(alias="status"),
        ] = None,
        kinds: Annotated[
            tuple[OperationKind, ...] | None,
            Query(alias="kind"),
        ] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
        offset: Annotated[int, Query(ge=0)] = 0,
        snapshot_at: Annotated[AwareDatetime | None, Query()] = None,
    ) -> OperationListPayload:
        requested_at = utc_now()
        if snapshot_at is not None and snapshot_at > requested_at:
            raise HTTPException(status_code=422, detail="snapshot_at cannot be in the future")
        effective_snapshot = snapshot_at or requested_at
        with session_scope(_ready_factory(get_session_factory)) as session:
            repository = OperationRepository(session)
            operations = repository.list_operations(
                statuses=statuses,
                kinds=kinds,
                created_at_or_before=effective_snapshot,
                limit=limit,
                offset=offset,
            )
            total = repository.count_operations(
                statuses=statuses,
                kinds=kinds,
                created_at_or_before=effective_snapshot,
            )
        return OperationListPayload(
            operations=tuple(OperationPayload.from_record(item) for item in operations),
            total=total,
            limit=limit,
            offset=offset,
            snapshot_at=effective_snapshot,
        )

    @app.get("/api/v1/operations/{operation_id}")
    async def get_operation(operation_id: str) -> OperationDetailPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            detail = OperationRepository(session).get_detail(operation_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"unknown operation: {operation_id}")
        return OperationDetailPayload.from_detail(detail)

    @app.post("/api/v1/operations/{operation_id}/cancel")
    async def cancel_operation(operation_id: str) -> OperationPayload:
        try:
            operation = require_manager().request_cancellation(operation_id)
        except OperationStateError as exc:
            status = 404 if "unknown operation" in str(exc) else 409
            raise HTTPException(status_code=status, detail=str(exc)) from exc
        return OperationPayload.from_record(operation)

    @app.post("/api/v1/operations/{operation_id}/acknowledge")
    async def acknowledge_operation(operation_id: str) -> OperationDetailPayload:
        try:
            with session_scope(_ready_factory(get_session_factory)) as session:
                repository = OperationRepository(session)
                repository.acknowledge_terminal(operation_id)
                detail = repository.get_detail(operation_id)
        except OperationStateError as exc:
            status = 404 if "unknown operation" in str(exc) else 409
            raise HTTPException(status_code=status, detail=str(exc)) from exc
        if detail is None:
            raise HTTPException(status_code=404, detail=f"unknown operation: {operation_id}")
        return OperationDetailPayload.from_detail(detail)

    @app.post("/api/v1/operations/{operation_id}/retry", status_code=202)
    async def retry_operation(
        operation_id: str,
        request: OperationRetryRequest,
    ) -> OperationRetryPayload:
        with session_scope(_ready_factory(get_session_factory)) as session:
            source = OperationRepository(session).get(operation_id)
        if source is None:
            raise HTTPException(status_code=404, detail=f"unknown operation: {operation_id}")
        if not source.status.is_terminal:
            raise HTTPException(
                status_code=409,
                detail=f"operation {operation_id!r} must be terminal before it can be retried",
            )
        if request.idempotency_key == source.idempotency_key:
            raise HTTPException(
                status_code=409,
                detail="a retry requires a fresh idempotency key",
            )
        if source.kind is OperationKind.EXPERIMENT:
            if not request.confirm_live_cost:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Confirm the exact Gemini call and HTTP-attempt ceilings and "
                        "Firecrawl request and credit ceilings again before retrying."
                    ),
                )
            if (
                request.config_fingerprint is None
                or request.authorization_fingerprint is None
                or request.preflight_hash is None
            ):
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Experiment retries require fresh config and authorization "
                        "fingerprints and preflight hash from a new preflight."
                    ),
                )
            try:
                operation = await require_manager().retry_experiment(
                    operation_id,
                    expected_config_fingerprint=request.config_fingerprint,
                    expected_authorization_fingerprint=(request.authorization_fingerprint),
                    expected_preflight_hash=request.preflight_hash,
                    idempotency_key=request.idempotency_key,
                    confirm_live_cost=request.confirm_live_cost,
                )
            except ExperimentCatalogError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except ExperimentProviderContractError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except OperationBusyError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except OperationManagerClosedError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            except OperationStateError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            return OperationRetryPayload(operation=OperationPayload.from_record(operation))
        if source.kind is OperationKind.FORECAST:
            if not request.confirm_live_cost:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Confirm the exact Gemini call and HTTP-attempt ceilings and "
                        "Firecrawl request and credit ceilings again before retrying."
                    ),
                )
            if (
                request.config_fingerprint is None
                or request.authorization_fingerprint is None
                or request.preflight_hash is None
            ):
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Forecast retries require fresh config and authorization "
                        "fingerprints and preflight hash from a new preflight."
                    ),
                )
            try:
                operation = await require_manager().retry_forecast(
                    operation_id,
                    expected_config_fingerprint=request.config_fingerprint,
                    expected_authorization_fingerprint=(request.authorization_fingerprint),
                    expected_preflight_hash=request.preflight_hash,
                    idempotency_key=request.idempotency_key,
                    confirm_live_cost=request.confirm_live_cost,
                )
            except KalshiClientError as exc:
                status_code = 404 if exc.status_code == 404 else 502
                raise HTTPException(status_code=status_code, detail=str(exc)) from exc
            except MarketIdentifierError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            except OperationBusyError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except OperationManagerClosedError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            except OperationStateError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            except ValueError as exc:
                raise HTTPException(
                    status_code=422,
                    detail=f"Forecast preflight could not be verified: {exc}",
                ) from exc
            return OperationRetryPayload(operation=OperationPayload.from_record(operation))
        try:
            operation = require_manager().retry_operation(
                operation_id,
                idempotency_key=request.idempotency_key,
                confirm_live_cost=request.confirm_live_cost,
            )
        except OperationBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationManagerClosedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except OperationStateError as exc:
            status = 404 if "unknown operation" in str(exc) else 409
            raise HTTPException(status_code=status, detail=str(exc)) from exc
        return OperationRetryPayload(operation=OperationPayload.from_record(operation))

    @app.get("/api/v1/operations/{operation_id}/events")
    async def operation_events(request: Request, operation_id: str) -> StreamingResponse:
        with session_scope(_ready_factory(get_session_factory)) as session:
            if OperationRepository(session).get(operation_id) is None:
                raise HTTPException(status_code=404, detail=f"unknown operation: {operation_id}")
        after_sequence = _last_event_sequence(request)
        return StreamingResponse(
            _event_stream(
                request=request,
                factory=get_session_factory(),
                operation_id=operation_id,
                after_sequence=after_sequence,
            ),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"},
        )

    static_root = frontend_dir or frontend_dist_dir()
    assets = static_root / "assets"
    if assets.is_dir():
        app.mount("/assets", StaticFiles(directory=assets), name="assets")

    @app.get("/{path:path}", include_in_schema=False)
    async def frontend(path: str) -> FileResponse:
        if path.startswith("api/"):
            raise HTTPException(status_code=404, detail="unknown API route")
        index = static_root / "index.html"
        if not index.is_file():
            raise HTTPException(
                status_code=503,
                detail=(
                    "Oracle's precompiled browser assets are unavailable. "
                    "Reinstall Oracle or rebuild the distribution."
                ),
            )
        return FileResponse(index)

    return app


def _ready_factory(
    factory_provider: Callable[[], sessionmaker[Session]],
) -> sessionmaker[Session]:
    try:
        return factory_provider()
    except (DatabaseNotReadyError, SQLAlchemyError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


def _default_session_factory(settings: Settings) -> sessionmaker[Session]:
    database_url = settings.database.url
    parsed = make_url(database_url)
    if parsed.drivername.startswith("sqlite"):
        database = parsed.database
        database_missing = (
            database is not None
            and database not in {"", ":memory:"}
            and not Path(database).is_file()
        )
        if database_missing:
            raise DatabaseNotReadyError(
                f"database does not exist at {database}; run `oracle init-db`"
            )

    engine = create_db_engine(database_url)
    expected_version = max(migration.version for migration in MIGRATIONS)
    try:
        with engine.connect() as connection:
            actual_version = current_schema_version(connection)
    except SQLAlchemyError:
        engine.dispose()
        raise
    if actual_version != expected_version:
        engine.dispose()
        raise DatabaseNotReadyError(
            f"database schema is version {actual_version}, expected {expected_version}; "
            "run `oracle init-db`"
        )
    return create_session_factory(engine)


def _readiness_check_payload(check: ReadinessCheck) -> ReadinessCheckPayload:
    if check.status == "ok":
        mapped_status: Literal["ready", "warning", "blocked"] = "ready"
    elif check.status == "warn":
        mapped_status = "warning"
    else:
        mapped_status = "blocked"
    action = _readiness_action(check.name) if mapped_status == "blocked" else None
    return ReadinessCheckPayload(
        id=check.name.replace(" ", "_"),
        label=_readiness_label(check.name),
        status=mapped_status,
        detail=check.detail,
        action=action,
    )


def _system_context_payload(layout: RuntimeLayout) -> SystemContextPayload:
    state_sources = (
        ("database", "SQLite database", layout.workspace.database),
        ("blob_store", "Blob store", layout.workspace.blob_store),
        ("tool_cache", "Research cache", layout.workspace.tool_cache),
        ("experiments", "Experiment catalog", layout.workspace.experiments),
        ("replays", "Replay catalog", layout.workspace.replays),
        ("execution_lease", "Execution lease", layout.workspace.execution_lease),
    )
    config_sources = (
        ("settings", "Settings", layout.settings_config),
        ("tool_registry", "Tool registry", layout.tool_registry),
        ("agent_roster", "Agent roster", layout.agent_roster),
        ("prompts", "Prompts", layout.prompts),
    )
    return SystemContextPayload(
        workspace=str(layout.workspace.root),
        state_paths=tuple(
            _system_path_payload(identifier, label, source)
            for identifier, label, source in state_sources
            if source is not None
        ),
        config_sources=tuple(
            _system_path_payload(identifier, label, source)
            for identifier, label, source in config_sources
        ),
    )


def _system_path_payload(
    identifier: str,
    label: str,
    source: ConfigSource,
) -> SystemPathPayload:
    return SystemPathPayload(
        id=identifier,
        label=label,
        path=str(source.path),
        origin=source.origin,
    )


def _readiness_label(name: str) -> str:
    labels = {
        "llm": "Gemini model",
        "credentials": "Google credentials",
        "research tools": "Research tools",
        "web search": "Web search",
        "database": "Database",
        "prompts": "Prompts",
        "agent roster": "Agent roster",
        "custody": "Custody health",
        "campaign mandate": "Campaign mandate",
    }
    return labels.get(name, name.capitalize())


def _readiness_action(name: str) -> str | None:
    actions = {
        "llm": "Set GOOGLE_VERTEX_PROJECT, then reload this page.",
        "credentials": "Run gcloud auth application-default login.",
        "web search": "Set FIRECRAWL_API_KEY, then reload this page.",
        "database": "Run oracle init-db.",
        "custody": "Run the custody audit from the System page before paid work.",
        "operation worker": "Close the other Oracle process or use its browser window.",
    }
    return actions.get(name)


def _operation_worker_check(
    app: FastAPI,
    startup_error: str | None,
) -> ReadinessCheckPayload:
    manager = getattr(app.state, "operation_manager", None)
    if isinstance(manager, ForecastOperationManager):
        return ReadinessCheckPayload(
            id="operation_worker",
            label="Operation worker",
            status="ready",
            detail="This process owns the local forecasting execution lease.",
        )
    return ReadinessCheckPayload(
        id="operation_worker",
        label="Operation worker",
        status="blocked",
        detail=startup_error or "The local forecasting worker is unavailable.",
        action=_readiness_action("operation worker"),
    )


def _normalize_run_detail(payload: dict[str, JsonValue]) -> dict[str, JsonValue]:
    claims = payload.get("evidence_claims")
    if not isinstance(claims, list):
        return payload
    normalized = dict(payload)
    normalized["evidence_claims"] = [
        _normalize_evidence_claim(claim) if isinstance(claim, dict) else claim for claim in claims
    ]
    return normalized


def _normalize_evidence_claim(claim: dict[str, JsonValue]) -> dict[str, JsonValue]:
    normalized = dict(claim)
    source = claim.get("source")
    fetch = claim.get("fetch")
    source_payload = source if isinstance(source, dict) else {}
    fetch_payload = fetch if isinstance(fetch, dict) else {}
    normalized.update(
        {
            "publisher": source_payload.get("publisher"),
            "title": source_payload.get("title"),
            "canonical_uri": source_payload.get("canonical_uri"),
            "published_at": fetch_payload.get("published_at"),
        }
    )
    return normalized


def _last_event_sequence(request: Request) -> int:
    value = request.headers.get("last-event-id", "0")
    try:
        sequence = int(value)
    except ValueError:
        return 0
    return max(0, sequence)


def _replay_catalog_error_status(exc: ReplayCatalogError) -> int:
    return 404 if str(exc).startswith("unknown replay catalog ID:") else 422


async def _event_stream(
    *,
    request: Request,
    factory: sessionmaker[Session],
    operation_id: str,
    after_sequence: int,
) -> AsyncIterator[str]:
    sequence = after_sequence
    heartbeat_ticks = 0
    while not await request.is_disconnected():
        with session_scope(factory) as session:
            repository = OperationRepository(session)
            events = repository.list_events(operation_id, after_sequence=sequence)
            operation = repository.get(operation_id)
        for event in events:
            sequence = event.sequence
            payload = OperationEventPayload.from_record(event)
            yield f"id: {event.sequence}\ndata: {payload.model_dump_json()}\n\n"
        if operation is None or (operation.status.is_terminal and not events):
            return
        heartbeat_ticks += 1
        if heartbeat_ticks >= 30:
            heartbeat_ticks = 0
            yield ": keepalive\n\n"
        await asyncio.sleep(0.5)


app = create_app()
