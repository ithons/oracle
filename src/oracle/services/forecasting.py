from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from pydantic import ValidationError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RunStatus
from oracle.llm.provider import StructuredLLMClient
from oracle.market.kalshi_client import KalshiClient, parse_kalshi_market
from oracle.market.live_client import LiveKalshiMarketClient
from oracle.market.schemas import ForecastQuestion
from oracle.market.urls import parse_market_identifier
from oracle.observability.telemetry import TelemetrySink
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import (
    ForecastRunResult,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import (
    build_run_config_snapshot,
    check_implementation_identity,
)
from oracle.persistence.models import (
    ForecastRunRow,
    OperationKind,
    OperationStatus,
)
from oracle.persistence.repositories import (
    ConfigSnapshotRepository,
    ForecastRunRepository,
    MarketSnapshotRepository,
    OperationRepository,
    build_config_hash,
    build_run_id,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.gathering import (
    MAX_SCRAPE_REQUESTS_PER_RUN,
    MAX_SEARCH_REQUESTS_PER_RUN,
)
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.preflight import (
    GEMINI_CALLS_PER_AGENT_PER_FORECAST,
    RESEARCH_GEMINI_CALLS_PER_FORECAST,
    ForecastPreflight,
    forecast_question_from_preflight,
)
from oracle.services.readiness import validate_real_forecast_mode
from oracle.services.runtime import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    build_forecasting_engine,
    build_llm_client,
    build_recommendation_config,
    build_research_engine,
    paid_runtime_input_blockers,
    trace_provider,
)
from oracle.tools.web import (
    FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
    FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
)

logger = logging.getLogger(__name__)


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
    question_validator: Callable[[ForecastQuestion], None] | None = None
    expected_config_fingerprint: str | None = None
    operation_id: str | None = None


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
    def __init__(
        self,
        settings: Settings,
        *,
        session_factory: sessionmaker[Session] | None = None,
    ) -> None:
        self._settings = settings
        self._session_factory = session_factory

    def prepare(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
        on_run_started: Callable[[str], None] | None = None,
    ) -> PreparedForecast:
        if run_id is not None and not request.persist:
            raise ForecastRequestError("run_id requires a persisted forecast request")
        if request.expected_config_fingerprint is not None and not request.persist:
            raise ForecastRequestError(
                "expected_config_fingerprint requires a persisted forecast request"
            )
        if request.operation_id is not None and not request.persist:
            raise ForecastRequestError("operation_id requires a persisted forecast request")
        identifier = parse_market_identifier(request.market)
        forecast_engine, research_engine = _engine_choices(request)
        execution_mode = _request_execution_mode(request)
        question_validator = request.question_validator
        if not request.smoke_test:
            if request.market_json is not None:
                raise ForecastRequestError(
                    "live provider work cannot use a caller-supplied market payload"
                )
            if request.expected_config_fingerprint is None:
                raise ForecastRequestError(
                    "live provider work requires an exact authorized configuration"
                )
            implementation = check_implementation_identity()
            if not implementation.matches_frozen_snapshot:
                raise ForecastRequestError(
                    "Oracle source changed after process start; restart Oracle before paid work"
                )
            validate_real_forecast_mode(
                forecast_engine_choice=forecast_engine,
                research_engine_choice=research_engine,
                settings=self._settings,
            )
            question_validator = self._validate_paid_operation(
                request,
                market_ticker=identifier.ticker,
                execution_mode=execution_mode,
                requested_run_id=run_id,
                require_link=False,
            )

        runtime_inputs = capture_runtime_inputs(
            self._settings,
            bind_vertex_credentials=not request.smoke_test,
        )
        if not request.smoke_test:
            captured_blockers = paid_runtime_input_blockers(
                self._settings,
                runtime_inputs,
            )
            if captured_blockers:
                raise ForecastRequestError(
                    "captured paid runtime is blocked: "
                    f"{'; '.join(captured_blockers)}"
                )
        config_snapshot = build_run_config_snapshot(
            self._settings,
            execution_mode=execution_mode,
            runtime_inputs=runtime_inputs,
        )
        config_fingerprint = build_config_hash(config_snapshot)
        if (
            request.expected_config_fingerprint is not None
            and config_fingerprint != request.expected_config_fingerprint
        ):
            raise ForecastRequestError(
                "runtime configuration changed after provider authorization"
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
                expected_config_hash=request.expected_config_fingerprint,
                config_snapshot=config_snapshot,
            )
            if request.persist
            else None
        )
        llm_client: StructuredLLMClient | None = None
        try:
            if run_start is not None and on_run_started is not None:
                on_run_started(run_start.run_id)
            llm_client = (
                build_llm_client(
                    self._settings,
                    runtime_inputs=runtime_inputs,
                )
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
                    runtime_inputs=runtime_inputs,
                ),
                forecasting_engine=build_forecasting_engine(
                    forecast_engine,
                    self._settings,
                    llm_client=llm_client,
                    runtime_inputs=runtime_inputs,
                ),
                recommendation_config=build_recommendation_config(self._settings),
                telemetry_sink=request.telemetry_sink,
                llm_trace_provider=trace_provider(llm_client),
                execution_mode=execution_mode,
                question_validator=question_validator,
            )
            if run_start is not None:
                current_runtime_inputs = capture_runtime_inputs(
                    self._settings,
                    bind_vertex_credentials=not request.smoke_test,
                )
                current_config_hash = build_config_hash(
                    build_run_config_snapshot(
                        self._settings,
                        execution_mode=execution_mode,
                        runtime_inputs=current_runtime_inputs,
                    )
                )
                if current_config_hash != run_start.config_hash:
                    raise ForecastRequestError(
                        "runtime configuration changed while preparing the forecast"
                    )
        except Exception as exc:
            if run_start is not None and run_start.created:
                try:
                    persist_forecast_failure(
                        settings=self._settings,
                        run_id=run_start.run_id,
                        workflow=None,
                        llm_client=llm_client,
                        blob_store=blob_store,
                        market_client=market_client,
                        exc=exc,
                    )
                except Exception as persistence_exc:
                    logger.error(
                        "Forecast run %r failed during preparation with %s, then "
                        "failure-trace persistence failed with %s.",
                        run_start.run_id,
                        type(exc).__name__,
                        type(persistence_exc).__name__,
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
            if not prepared.request.smoke_test:
                implementation = check_implementation_identity()
                if not implementation.matches_frozen_snapshot:
                    raise ForecastRequestError(
                        "Oracle source changed after preparation; restart Oracle before paid work"
                    )
                self._validate_paid_operation(
                    prepared.request,
                    market_ticker=prepared.market_ticker,
                    execution_mode=_request_execution_mode(prepared.request),
                    requested_run_id=prepared.run_id,
                    require_link=True,
                )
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
            try:
                persist_forecast_result(
                    settings=self._settings,
                    blob_store=prepared.blob_store,
                    market_client=prepared.market_client,
                    run_id=prepared.run_id,
                    result=result,
                )
            except Exception as exc:
                self._persist_result_failure(prepared, exc)
                raise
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

    def _validate_paid_operation(
        self,
        request: ForecastRequest,
        *,
        market_ticker: str,
        execution_mode: RunExecutionMode,
        requested_run_id: str | None,
        require_link: bool,
    ) -> Callable[[ForecastQuestion], None]:
        if request.operation_id is None or self._session_factory is None:
            raise ForecastRequestError(
                "paid provider work requires a running browser operation"
            )
        with session_scope(self._session_factory) as session:
            operation = OperationRepository(session).get(request.operation_id)
        if operation is None:
            raise ForecastRequestError("authorized browser operation does not exist")
        if operation.status is not OperationStatus.RUNNING:
            raise ForecastRequestError(
                "authorized browser operation is no longer running"
            )
        if requested_run_id is None:
            raise ForecastRequestError("paid provider work requires an exact run ID")
        operation_request = operation.request
        generation = operation_request.get("confirmation_generation")
        if (
            operation_request.get("live_cost_confirmed") is not True
            or type(generation) is not int
            or generation < 1
        ):
            raise ForecastRequestError(
                "browser operation has no valid live-cost confirmation"
            )
        if execution_mode is RunExecutionMode.LIVE:
            expected_run_id = f"run_{request.operation_id.removeprefix('op_')}"
            if requested_run_id != expected_run_id:
                raise ForecastRequestError(
                    "forecast run ID does not match its browser operation"
                )
            if (
                operation.run_id != requested_run_id
                and (require_link or operation.run_id is not None)
            ):
                raise ForecastRequestError(
                    "forecast browser operation is not linked to this run"
                )
            preflight = _validate_forecast_operation_authorization(
                operation_kind=operation.kind,
                operation_request=operation_request,
                market_ticker=market_ticker,
                expected_config_fingerprint=request.expected_config_fingerprint,
            )
            return _forecast_question_validator(preflight)
        if execution_mode is RunExecutionMode.EXPERIMENT:
            expected_run_id = _experiment_run_id(request.operation_id, market_ticker)
            if requested_run_id != expected_run_id:
                raise ForecastRequestError(
                    "experiment run ID does not match its authorized market"
                )
            contract_fingerprint = _validate_experiment_operation_authorization(
                operation_kind=operation.kind,
                operation_request=operation_request,
                market_ticker=market_ticker,
                expected_config_fingerprint=request.expected_config_fingerprint,
            )
            return _experiment_question_validator(contract_fingerprint)
        raise ForecastRequestError("paid provider work has an invalid execution mode")

    def _persist_failure(
        self,
        prepared: PreparedForecast,
        exc: BaseException,
        *,
        error_message: str | None = None,
    ) -> None:
        if prepared.run_id is None:
            return
        try:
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
        except Exception as persistence_exc:
            logger.error(
                "Forecast run %r failed with %s, then failure-trace persistence failed with %s.",
                prepared.run_id,
                type(exc).__name__,
                type(persistence_exc).__name__,
            )

    def _persist_result_failure(
        self,
        prepared: PreparedForecast,
        exc: Exception,
    ) -> None:
        if prepared.run_id is None:
            return
        try:
            persisted = persist_forecast_failure(
                settings=self._settings,
                run_id=prepared.run_id,
                workflow=prepared.workflow,
                llm_client=prepared.llm_client,
                blob_store=prepared.blob_store,
                market_client=prepared.market_client,
                exc=exc,
                only_if_running=True,
            )
        except Exception as persistence_exc:
            logger.error(
                "Forecast run %r failed result persistence with %s, then failure-trace "
                "persistence failed with %s.",
                prepared.run_id,
                type(exc).__name__,
                type(persistence_exc).__name__,
            )
            return
        if not persisted:
            logger.warning(
                "Forecast run %r was already terminal after result persistence raised %s; "
                "the existing terminal state was preserved.",
                prepared.run_id,
                type(exc).__name__,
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
            raise ForecastRequestError("smoke_test cannot use a non-smoke execution mode")
        return RunExecutionMode.SMOKE
    if request.execution_mode is None:
        return RunExecutionMode.LIVE
    if request.execution_mode not in {
        RunExecutionMode.LIVE,
        RunExecutionMode.EXPERIMENT,
    }:
        raise ForecastRequestError("forecast service execution mode must be live or experiment")
    return request.execution_mode


def _validate_forecast_operation_authorization(
    *,
    operation_kind: OperationKind,
    operation_request: dict[str, JsonValue],
    market_ticker: str,
    expected_config_fingerprint: str | None,
) -> ForecastPreflight:
    if operation_kind is not OperationKind.FORECAST:
        raise ForecastRequestError("browser operation is not a forecast authorization")
    raw_preflight = operation_request.get("authorized_preflight")
    if not isinstance(raw_preflight, dict):
        raise ForecastRequestError("forecast operation has no authorized preflight")
    try:
        preflight = ForecastPreflight.model_validate(raw_preflight)
    except ValidationError as exc:
        raise ForecastRequestError("forecast operation preflight is invalid") from exc
    normalized = cast(dict[str, JsonValue], preflight.model_dump(mode="json"))
    config_fingerprint = _required_operation_sha256(
        operation_request,
        "config_fingerprint",
    )
    authorization_fingerprint = _required_operation_sha256(
        operation_request,
        "authorization_fingerprint",
    )
    preflight_hash = _required_operation_sha256(operation_request, "preflight_hash")
    if (
        raw_preflight != normalized
        or not preflight.ready
        or operation_request.get("market") != market_ticker
        or preflight.market_ticker != market_ticker
        or expected_config_fingerprint != config_fingerprint
        or preflight.config_fingerprint != config_fingerprint
        or preflight.authorization_fingerprint != authorization_fingerprint
        or sha256_json(normalized) != preflight_hash
    ):
        raise ForecastRequestError("forecast browser authorization no longer matches")
    return preflight


def _validate_experiment_operation_authorization(
    *,
    operation_kind: OperationKind,
    operation_request: dict[str, JsonValue],
    market_ticker: str,
    expected_config_fingerprint: str | None,
) -> str:
    if operation_kind is not OperationKind.EXPERIMENT:
        raise ForecastRequestError("browser operation is not an experiment authorization")
    catalog_id = _required_operation_string(operation_request, "catalog_id")
    config_fingerprint = _required_operation_sha256(
        operation_request,
        "config_fingerprint",
    )
    tickers = _required_operation_string_list(operation_request, "tickers")
    market_count = _required_operation_int(operation_request, "market_count", minimum=1)
    contract_fingerprints = _required_operation_sha256_list(
        operation_request,
        "market_contract_fingerprints",
    )
    provider = _required_operation_string(operation_request, "provider")
    model = _required_operation_string(operation_request, "model")
    thinking_level = _required_operation_string(operation_request, "thinking_level")
    agent_count = _required_operation_int(operation_request, "agent_count", minimum=1)
    agent_roster_fingerprint = _required_operation_sha256(
        operation_request,
        "agent_roster_fingerprint",
    )
    runtime_fingerprint = _required_operation_sha256(
        operation_request,
        "runtime_config_fingerprint",
    )
    max_retries = _required_operation_int(operation_request, "max_retries", minimum=0)
    gemini_calls_per_market = _required_operation_int(
        operation_request,
        "gemini_calls_per_market",
        minimum=1,
    )
    gemini_call_ceiling = _required_operation_int(
        operation_request,
        "gemini_call_ceiling",
        minimum=1,
    )
    gemini_provider_request_ceiling = _required_operation_int(
        operation_request,
        "gemini_provider_request_ceiling",
        minimum=1,
    )
    firecrawl_search_request_ceiling = _required_operation_int(
        operation_request,
        "firecrawl_search_request_ceiling",
        minimum=0,
    )
    firecrawl_scrape_request_ceiling = _required_operation_int(
        operation_request,
        "firecrawl_scrape_request_ceiling",
        minimum=0,
    )
    firecrawl_credit_ceiling = _required_operation_int(
        operation_request,
        "firecrawl_credit_ceiling",
        minimum=0,
    )
    authorization_fingerprint = _required_operation_sha256(
        operation_request,
        "authorization_fingerprint",
    )
    _required_operation_sha256(operation_request, "preflight_hash")
    _required_operation_int(
        operation_request,
        "confirmation_generation",
        minimum=1,
    )

    authorization_payload: dict[str, JsonValue] = {
        "catalog_id": catalog_id,
        "config_fingerprint": config_fingerprint,
        "tickers": list(tickers),
        "provider": provider,
        "model": model,
        "thinking_level": thinking_level,
        "agent_count": agent_count,
        "agent_roster_fingerprint": agent_roster_fingerprint,
        "runtime_config_fingerprint": runtime_fingerprint,
        "market_contract_fingerprints": list(contract_fingerprints),
        "max_retries": max_retries,
        "gemini_calls_per_market": gemini_calls_per_market,
        "gemini_call_ceiling": gemini_call_ceiling,
        "gemini_provider_request_ceiling": gemini_provider_request_ceiling,
        "firecrawl_search_request_ceiling": firecrawl_search_request_ceiling,
        "firecrawl_scrape_request_ceiling": firecrawl_scrape_request_ceiling,
        "firecrawl_credit_ceiling": firecrawl_credit_ceiling,
    }
    expected_calls_per_market = (
        RESEARCH_GEMINI_CALLS_PER_FORECAST
        + GEMINI_CALLS_PER_AGENT_PER_FORECAST * agent_count
    )
    expected_search_requests = MAX_SEARCH_REQUESTS_PER_RUN * market_count
    expected_scrape_requests = MAX_SCRAPE_REQUESTS_PER_RUN * market_count
    expected_firecrawl_credits = (
        expected_search_requests * FIRECRAWL_SEARCH_CREDIT_ESTIMATE
        + expected_scrape_requests * FIRECRAWL_SCRAPE_CREDIT_ESTIMATE
    )
    if (
        market_count != len(tickers)
        or len(set(tickers)) != len(tickers)
        or market_ticker not in tickers
        or len(contract_fingerprints) != len(tickers)
        or expected_config_fingerprint != runtime_fingerprint
        or provider != "vertex"
        or model != GEMINI_MODEL
        or thinking_level != GEMINI_THINKING_LEVEL
        or operation_request.get("uses_live_gemini") is not True
        or operation_request.get("uses_firecrawl") is not True
        or operation_request.get("uses_network") is not True
        or operation_request.get("live_cost_confirmed") is not True
        or gemini_calls_per_market != expected_calls_per_market
        or gemini_call_ceiling != expected_calls_per_market * market_count
        or gemini_provider_request_ceiling
        != gemini_call_ceiling * (max_retries + 1)
        or firecrawl_search_request_ceiling != expected_search_requests
        or firecrawl_scrape_request_ceiling != expected_scrape_requests
        or firecrawl_credit_ceiling != expected_firecrawl_credits
        or sha256_json(authorization_payload) != authorization_fingerprint
    ):
        raise ForecastRequestError("experiment browser authorization no longer matches")
    market_index = tickers.index(market_ticker)
    return contract_fingerprints[market_index]


def _forecast_question_validator(
    preflight: ForecastPreflight,
) -> Callable[[ForecastQuestion], None]:
    expected = forecast_question_from_preflight(preflight)

    def validate(question: ForecastQuestion) -> None:
        if question != expected:
            raise ForecastRequestError(
                "live market contract changed after provider authorization"
            )

    return validate


def _experiment_question_validator(
    expected_fingerprint: str,
) -> Callable[[ForecastQuestion], None]:
    def validate(question: ForecastQuestion) -> None:
        payload = cast(JsonValue, question.model_dump(mode="json"))
        if sha256_json(payload) != expected_fingerprint:
            raise ForecastRequestError(
                "experiment market contract changed after provider authorization"
            )

    return validate


def _required_operation_sha256(
    operation_request: dict[str, JsonValue],
    key: str,
) -> str:
    value = operation_request.get(key)
    if not _is_sha256(value):
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    return cast(str, value)


def _required_operation_string(
    operation_request: dict[str, JsonValue],
    key: str,
) -> str:
    value = operation_request.get(key)
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    return value


def _required_operation_int(
    operation_request: dict[str, JsonValue],
    key: str,
    *,
    minimum: int,
) -> int:
    value = operation_request.get(key)
    if type(value) is not int or value < minimum:
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    return value


def _required_operation_string_list(
    operation_request: dict[str, JsonValue],
    key: str,
) -> tuple[str, ...]:
    value = operation_request.get(key)
    if not isinstance(value, list) or not value:
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    if not all(
        isinstance(item, str) and bool(item.strip()) and item == item.strip()
        for item in value
    ):
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    return tuple(cast(str, item) for item in value)


def _required_operation_sha256_list(
    operation_request: dict[str, JsonValue],
    key: str,
) -> tuple[str, ...]:
    values = _required_operation_string_list(operation_request, key)
    if not all(_is_sha256(value) for value in values):
        raise ForecastRequestError(f"browser operation has an invalid {key}")
    return values


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _experiment_run_id(operation_id: str, market_ticker: str) -> str:
    digest = sha256_json(
        {
            "operation_id": operation_id,
            "market_ticker": market_ticker,
        }
    )
    return f"run_exp_{digest[:48]}"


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
    config_hash: str


def start_persisted_run(
    *,
    settings: Settings,
    market_ticker: str,
    run_id: str | None = None,
    execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED,
    expected_config_hash: str | None = None,
    config_snapshot: dict[str, JsonValue] | None = None,
) -> PersistedRunStart:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    snapshot = config_snapshot or build_run_config_snapshot(
        settings,
        execution_mode=execution_mode,
    )
    config_hash = build_config_hash(snapshot)
    if expected_config_hash is not None:
        _validate_config_hash(expected_config_hash)
        if config_hash != expected_config_hash:
            raise ForecastRequestError("runtime configuration changed after provider authorization")
    resolved_run_id = run_id or build_run_id(market_ticker, snapshot)
    _validate_run_id(resolved_run_id)
    with session_scope(factory) as session:
        persisted_config_hash = ConfigSnapshotRepository(session).save(snapshot)
        if persisted_config_hash != config_hash:
            raise ForecastRequestError("persisted config snapshot hash is inconsistent")
        existing = session.get(ForecastRunRow, resolved_run_id)
        if existing is not None:
            _validate_existing_run(
                existing,
                market_ticker=market_ticker,
                config_hash=config_hash,
                execution_mode=execution_mode,
            )
            return PersistedRunStart(
                run_id=resolved_run_id,
                created=False,
                config_hash=config_hash,
            )
        ForecastRunRepository(session).start_run(
            run_id=resolved_run_id,
            requested_market=market_ticker,
            config_hash=config_hash,
            started_at=utc_now(),
            execution_mode=execution_mode,
        )
    return PersistedRunStart(
        run_id=resolved_run_id,
        created=True,
        config_hash=config_hash,
    )


def _validate_config_hash(value: str) -> None:
    if len(value) != 64 or any(character not in "0123456789abcdef" for character in value):
        raise ForecastRequestError("expected_config_fingerprint must be a lowercase SHA-256 digest")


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
    only_if_running: bool = False,
) -> bool:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    provider = trace_provider(llm_client)
    workflow_calls = getattr(workflow, "llm_calls", None) if workflow is not None else None
    with session_scope(factory) as session:
        existing_run = session.get(ForecastRunRow, run_id)
        if (
            only_if_running
            and existing_run is not None
            and existing_run.status != RunStatus.RUNNING.value
        ):
            return False
        if blob_store is not None and isinstance(market_client, LiveKalshiMarketClient):
            snapshot_repository = MarketSnapshotRepository(session, blob_store)
            for ingestion in market_client.ingestions:
                snapshot_repository.save_ingestion(ingestion)
        ForecastRunRepository(session, blob_store).mark_failed(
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
            checkpoint=(getattr(workflow, "checkpoint", None) if workflow is not None else None),
        )
    return True
