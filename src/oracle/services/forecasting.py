from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from oracle.config import Settings
from oracle.core.time import utc_now
from oracle.core.types import RunStatus
from oracle.llm.provider import StructuredLLMClient
from oracle.market.kalshi_client import KalshiClient, parse_kalshi_market
from oracle.market.live_client import LiveKalshiMarketClient
from oracle.market.urls import parse_market_identifier
from oracle.observability.telemetry import TelemetrySink
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import (
    ForecastRunResult,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import build_run_config_snapshot
from oracle.persistence.models import ForecastRunRow
from oracle.persistence.repositories import (
    ConfigSnapshotRepository,
    ForecastRunRepository,
    MarketSnapshotRepository,
    build_run_id,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.services.readiness import validate_real_forecast_mode
from oracle.services.runtime import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    build_forecasting_engine,
    build_llm_client,
    build_recommendation_config,
    build_research_engine,
    trace_provider,
)


class ForecastRequestError(ValueError):
    """Raised when a forecast request is internally inconsistent."""


class ForecastRunConflictError(ForecastRequestError):
    """Raised when a caller-supplied run ID identifies incompatible state."""


@dataclass(frozen=True, slots=True)
class ForecastRequest:
    market: str
    market_json: Path | None = None
    persist: bool = False
    forecast_engine: ForecastEngineChoice = ForecastEngineChoice.LLM
    research_engine: ResearchEngineChoice = ResearchEngineChoice.LLM
    smoke_test: bool = False
    execution_mode: RunExecutionMode | None = None
    telemetry_sink: TelemetrySink | None = None


@dataclass(frozen=True, slots=True)
class ForecastResponse:
    market_ticker: str
    result: ForecastRunResult
    run_id: str | None

    @property
    def persisted(self) -> bool:
        return self.run_id is not None


@dataclass(frozen=True, slots=True)
class PreparedForecast:
    request: ForecastRequest
    market_ticker: str
    blob_store: BlobStore
    market_client: StaticMarketClient | LiveKalshiMarketClient
    workflow: OracleWorkflow
    llm_client: StructuredLLMClient | None
    run_id: str | None
    run_created: bool


class ForecastService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def prepare(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
        on_run_started: Callable[[str], None] | None = None,
    ) -> PreparedForecast:
        if run_id is not None and not request.persist:
            raise ForecastRequestError("run_id requires a persisted forecast request")
        identifier = parse_market_identifier(request.market)
        forecast_engine, research_engine = _engine_choices(request)
        execution_mode = _request_execution_mode(request)
        if not request.smoke_test:
            validate_real_forecast_mode(
                forecast_engine_choice=forecast_engine,
                research_engine_choice=research_engine,
                settings=self._settings,
            )

        blob_store = BlobStore(self._settings.storage.blob_dir)
        market_client = build_market_client(
            identifier_ticker=identifier.ticker,
            market_json=request.market_json,
            settings=self._settings,
            blob_store=blob_store,
        )
        run_start: PersistedRunStart | None = (
            start_persisted_run(
                settings=self._settings,
                market_ticker=identifier.ticker,
                run_id=run_id,
                execution_mode=execution_mode,
            )
            if request.persist
            else None
        )
        llm_client: StructuredLLMClient | None = None
        try:
            if run_start is not None and on_run_started is not None:
                on_run_started(run_start.run_id)
            llm_client = (
                build_llm_client(self._settings)
                if forecast_engine is ForecastEngineChoice.LLM
                else None
            )
            workflow = OracleWorkflow(
                market_client=market_client,
                research_engine=build_research_engine(
                    research_engine,
                    self._settings,
                    blob_store,
                    llm_client=llm_client,
                ),
                forecasting_engine=build_forecasting_engine(
                    forecast_engine,
                    self._settings,
                    llm_client=llm_client,
                ),
                recommendation_config=build_recommendation_config(self._settings),
                telemetry_sink=request.telemetry_sink,
                llm_trace_provider=trace_provider(llm_client),
                execution_mode=execution_mode,
            )
        except Exception as exc:
            if run_start is not None and run_start.created:
                persist_forecast_failure(
                    settings=self._settings,
                    run_id=run_start.run_id,
                    workflow=None,
                    llm_client=llm_client,
                    blob_store=blob_store,
                    market_client=market_client,
                    exc=exc,
                )
            raise

        return PreparedForecast(
            request=request,
            market_ticker=identifier.ticker,
            blob_store=blob_store,
            market_client=market_client,
            workflow=workflow,
            llm_client=llm_client,
            run_id=run_start.run_id if run_start is not None else None,
            run_created=run_start.created if run_start is not None else False,
        )

    async def execute(self, prepared: PreparedForecast) -> ForecastResponse:
        if prepared.run_id is not None and not prepared.run_created:
            raise ForecastRunConflictError(
                f"run_id {prepared.run_id!r} is already owned by another execution"
            )
        try:
            result = await prepared.workflow.run(prepared.market_ticker)
        except asyncio.CancelledError as exc:
            self._persist_failure(
                prepared,
                exc,
                error_message="Forecast execution was cancelled before completion.",
            )
            raise
        except Exception as exc:
            self._persist_failure(prepared, exc)
            raise

        if prepared.run_id is not None:
            persist_forecast_result(
                settings=self._settings,
                blob_store=prepared.blob_store,
                market_client=prepared.market_client,
                run_id=prepared.run_id,
                result=result,
            )
        return ForecastResponse(
            market_ticker=prepared.market_ticker,
            result=result,
            run_id=prepared.run_id,
        )

    async def run(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
    ) -> ForecastResponse:
        return await self.execute(self.prepare(request, run_id=run_id))

    def _persist_failure(
        self,
        prepared: PreparedForecast,
        exc: BaseException,
        *,
        error_message: str | None = None,
    ) -> None:
        if prepared.run_id is None:
            return
        persist_forecast_failure(
            settings=self._settings,
            run_id=prepared.run_id,
            workflow=prepared.workflow,
            llm_client=prepared.llm_client,
            blob_store=prepared.blob_store,
            market_client=prepared.market_client,
            exc=exc,
            error_message=error_message,
        )


def _engine_choices(
    request: ForecastRequest,
) -> tuple[ForecastEngineChoice, ResearchEngineChoice]:
    if request.smoke_test:
        return ForecastEngineChoice.DETERMINISTIC, ResearchEngineChoice.DETERMINISTIC
    return request.forecast_engine, request.research_engine


def _request_execution_mode(request: ForecastRequest) -> RunExecutionMode:
    if request.smoke_test:
        if request.execution_mode not in {None, RunExecutionMode.SMOKE}:
            raise ForecastRequestError(
                "smoke_test cannot use a non-smoke execution mode"
            )
        return RunExecutionMode.SMOKE
    if request.execution_mode is None:
        return RunExecutionMode.LIVE
    if request.execution_mode not in {
        RunExecutionMode.LIVE,
        RunExecutionMode.EXPERIMENT,
    }:
        raise ForecastRequestError(
            "forecast service execution mode must be live or experiment"
        )
    return request.execution_mode


def build_market_client(
    *,
    identifier_ticker: str,
    market_json: Path | None,
    settings: Settings,
    blob_store: BlobStore,
) -> StaticMarketClient | LiveKalshiMarketClient:
    if market_json is not None:
        payload = json.loads(market_json.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ForecastRequestError("market_json must contain a JSON object")
        market = parse_kalshi_market(payload)
        if market.ticker != identifier_ticker:
            raise ForecastRequestError(
                f"market_json ticker {market.ticker} does not match requested {identifier_ticker}"
            )
        return StaticMarketClient(market)

    return LiveKalshiMarketClient(
        client=KalshiClient(
            base_url=settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        ),
        blob_store=blob_store,
    )


def persist_forecast_result(
    *,
    settings: Settings,
    blob_store: BlobStore,
    market_client: StaticMarketClient | LiveKalshiMarketClient,
    run_id: str,
    result: ForecastRunResult,
) -> None:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        existing_run = session.get(ForecastRunRow, run_id)
        config_hash = (
            existing_run.config_hash
            if existing_run is not None
            else ConfigSnapshotRepository(session).save(
                build_run_config_snapshot(
                    settings,
                    execution_mode=result.execution_mode,
                )
            )
        )
        if isinstance(market_client, LiveKalshiMarketClient):
            snapshot_repository = MarketSnapshotRepository(session, blob_store)
            for ingestion in market_client.ingestions:
                snapshot_repository.save_ingestion(ingestion)
        ForecastRunRepository(session, blob_store).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )


@dataclass(frozen=True, slots=True)
class PersistedRunStart:
    run_id: str
    created: bool


def start_persisted_run(
    *,
    settings: Settings,
    market_ticker: str,
    run_id: str | None = None,
    execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED,
) -> PersistedRunStart:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    config_snapshot = build_run_config_snapshot(
        settings,
        execution_mode=execution_mode,
    )
    resolved_run_id = run_id or build_run_id(market_ticker, config_snapshot)
    _validate_run_id(resolved_run_id)
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(config_snapshot)
        existing = session.get(ForecastRunRow, resolved_run_id)
        if existing is not None:
            _validate_existing_run(
                existing,
                market_ticker=market_ticker,
                config_hash=config_hash,
                execution_mode=execution_mode,
            )
            return PersistedRunStart(run_id=resolved_run_id, created=False)
        ForecastRunRepository(session).start_run(
            run_id=resolved_run_id,
            requested_market=market_ticker,
            config_hash=config_hash,
            started_at=utc_now(),
            execution_mode=execution_mode,
        )
    return PersistedRunStart(run_id=resolved_run_id, created=True)


def _validate_run_id(run_id: str) -> None:
    if not run_id or run_id.strip() != run_id:
        raise ForecastRequestError("run_id must be a non-empty value without outer whitespace")
    if len(run_id) > 64:
        raise ForecastRequestError("run_id must contain at most 64 characters")


def _validate_existing_run(
    run: ForecastRunRow,
    *,
    market_ticker: str,
    config_hash: str,
    execution_mode: RunExecutionMode,
) -> None:
    if run.requested_market != market_ticker or run.config_hash != config_hash:
        raise ForecastRunConflictError(
            f"run_id {run.id!r} is already assigned to a different forecast request"
        )
    if run.execution_mode != execution_mode.value:
        raise ForecastRunConflictError(
            f"run_id {run.id!r} is already assigned to a different execution mode"
        )
    if run.status != RunStatus.RUNNING.value:
        raise ForecastRunConflictError(
            f"run_id {run.id!r} is already {run.status}; completed traces are immutable"
        )


def persist_forecast_failure(
    *,
    settings: Settings,
    run_id: str,
    workflow: OracleWorkflow | None,
    llm_client: StructuredLLMClient | None,
    blob_store: BlobStore | None,
    market_client: StaticMarketClient | LiveKalshiMarketClient | None,
    exc: BaseException,
    error_message: str | None = None,
) -> None:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    provider = trace_provider(llm_client)
    workflow_calls = (
        getattr(workflow, "llm_calls", None) if workflow is not None else None
    )
    with session_scope(factory) as session:
        if blob_store is not None and isinstance(market_client, LiveKalshiMarketClient):
            snapshot_repository = MarketSnapshotRepository(session, blob_store)
            for ingestion in market_client.ingestions:
                snapshot_repository.save_ingestion(ingestion)
        ForecastRunRepository(session).mark_failed(
            run_id=run_id,
            failed_at=utc_now(),
            error_type=type(exc).__name__,
            error_message=(error_message or str(exc) or type(exc).__name__)[:2000],
            stage_events=workflow.stage_events if workflow is not None else (),
            llm_calls=(
                workflow_calls
                if isinstance(workflow_calls, tuple)
                else provider.llm_call_records
                if provider is not None
                else ()
            ),
            checkpoint=(
                getattr(workflow, "checkpoint", None) if workflow is not None else None
            ),
        )
