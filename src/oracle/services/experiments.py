from __future__ import annotations

import asyncio
import logging
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, Protocol, cast

from pydantic import Field, ValidationError, model_validator
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import (
    GEMINI_MODEL,
    GEMINI_THINKING_LEVEL,
    HISTORICAL_GEMINI_MODELS,
    GeminiThinkingLevel,
    HistoricalGeminiModel,
    Settings,
)
from oracle.core.hashing import sha256_json, sha256_text
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, RunStatus
from oracle.experiments.edge_audit import (
    EdgeAuditBasketExecution,
    EdgeAuditCompletedMarket,
    EdgeAuditExperimentConfig,
    EdgeAuditExperimentRecord,
    EdgeAuditExperimentSummary,
    EdgeAuditFailure,
    EdgeAuditForecastExecution,
    EdgeAuditMarketSpec,
    EdgeAuditProgress,
    MarketListingClient,
    build_experiment_summary,
    load_edge_audit_config,
    resolve_edge_audit_ticker,
    run_edge_audit_basket,
)
from oracle.forecasting.schemas import AgentSpec
from oracle.market.compiler import MarketCompiler
from oracle.market.kalshi_client import parse_kalshi_market
from oracle.market.liveness import MarketLivenessError, require_active_market
from oracle.market.quarantine import PriceLeakageError
from oracle.market.schemas import ForecastQuestion
from oracle.observability.telemetry import TelemetrySink
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.manifest import build_run_config_snapshot
from oracle.persistence.models import ForecastRunRow, LLMCallRow, ToolCallRow
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.gathering import (
    MAX_SCRAPE_REQUESTS_PER_RUN,
    MAX_SEARCH_REQUESTS_PER_RUN,
    ResearchGatheringError,
)
from oracle.runtime_assets import runtime_asset_root
from oracle.runtime_inputs import RuntimeInputs, capture_runtime_inputs
from oracle.services.forecasting import ForecastRequest, ForecastResponse, ForecastService
from oracle.services.preflight import forecast_gemini_call_ceiling, forecast_gemini_call_floor
from oracle.services.runtime import paid_runtime_input_blockers
from oracle.tools.schemas import ToolCostCeilingError, ToolResultPayload
from oracle.tools.web import (
    FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
    FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
)

EXPERIMENT_CATALOG_DIRECTORY: Final = Path("config/experiments")
MAX_EXPERIMENT_CONFIG_BYTES: Final = 256 * 1024
EDGE_AUDIT_ARTIFACT_SCHEMA: Final = "oracle.edge_audit.summary.v1"
logger = logging.getLogger(__name__)


class ExperimentCatalogError(ValueError):
    pass


class ExperimentConfigInvalidError(ExperimentCatalogError):
    pass


class ExperimentConfigChangedError(ExperimentCatalogError):
    pass


class ExperimentAuthorizationChangedError(ExperimentCatalogError):
    pass


class ExperimentBasketUnavailableError(ExperimentCatalogError):
    pass


class ExperimentProviderContractError(RuntimeError):
    pass


class ExperimentMarketClient(MarketListingClient, Protocol):
    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        raise NotImplementedError


class CostedEdgeAuditMarketRunner(Protocol):
    provider: str
    model: str
    thinking_level: str
    agent_count: int
    agent_roster_fingerprint: str
    runtime_config_fingerprint: str
    max_retries: int
    firecrawl_enabled: bool

    def run_id_for(self, market_ticker: str) -> str:
        raise NotImplementedError

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
        *,
        authorized_contract_fingerprint: str,
    ) -> EdgeAuditForecastExecution:
        raise NotImplementedError

    def load_run_usage(self, market_ticker: str) -> ExperimentRunUsageTrace | None:
        raise NotImplementedError


class ExperimentForecastService(Protocol):
    async def run(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
    ) -> ForecastResponse:
        raise NotImplementedError


class ExperimentCatalogEntry(OracleModel):
    catalog_id: str
    source_path: str
    experiment_id: str | None = None
    config_fingerprint: str | None = Field(default=None, min_length=64, max_length=64)
    basket_size: int = Field(ge=0)
    tickers: tuple[str, ...] = ()
    min_valid_markets: int | None = Field(default=None, ge=1)
    valid: bool
    validation_issues: tuple[str, ...] = ()


class ExperimentMarketAvailability(OracleModel):
    ticker: str
    available: bool
    blocker: str | None = None
    contract_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )

    @model_validator(mode="after")
    def validate_contract_binding(self) -> ExperimentMarketAvailability:
        if self.available != (self.contract_fingerprint is not None):
            raise ValueError("available experiment markets require an exact contract fingerprint")
        return self


class ExperimentPreflight(OracleModel):
    experiment: ExperimentCatalogEntry
    markets: tuple[EdgeAuditMarketSpec, ...]
    availability_checked: bool
    market_availability: tuple[ExperimentMarketAvailability, ...]
    verified_market_count: int = Field(ge=0)
    ready: bool
    blockers: tuple[str, ...]
    authorization_fingerprint: str | None = Field(
        default=None,
        min_length=64,
        max_length=64,
    )
    provider: Literal["vertex"] = "vertex"
    model: HistoricalGeminiModel = GEMINI_MODEL
    thinking_level: GeminiThinkingLevel = GEMINI_THINKING_LEVEL
    agent_count: int = Field(ge=1)
    agent_roster_fingerprint: str = Field(min_length=64, max_length=64)
    runtime_config_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    gemini_calls_per_market: int = Field(ge=1)
    gemini_call_ceiling: int = Field(ge=0)
    gemini_provider_request_ceiling: int = Field(ge=0)
    firecrawl_search_request_ceiling: int = Field(ge=0)
    firecrawl_scrape_request_ceiling: int = Field(ge=0)
    firecrawl_credit_ceiling: int = Field(ge=0)
    confirmation_text: str


class ExperimentObservedUsage(OracleModel):
    complete: bool
    gemini_calls: int = Field(ge=0)
    gemini_provider_requests: int = Field(ge=0)
    firecrawl_search_requests: int = Field(ge=0)
    firecrawl_scrape_requests: int = Field(ge=0)
    firecrawl_reported_or_estimated_credits: int = Field(ge=0)


class ExperimentRunUsageTrace(OracleModel):
    run_id: str = Field(min_length=1, max_length=64)
    status: RunStatus
    observed_usage: ExperimentObservedUsage


class ExperimentIncompleteUsageReceipt(OracleModel):
    schema_version: Literal["oracle.experiment.incomplete-usage.v1"] = (
        "oracle.experiment.incomplete-usage.v1"
    )
    catalog_id: str
    config_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    authorization_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    requested_markets: int = Field(ge=1)
    observed_usage: ExperimentObservedUsage

    @model_validator(mode="after")
    def require_incomplete_usage(self) -> ExperimentIncompleteUsageReceipt:
        if self.observed_usage.complete:
            raise ValueError("incomplete experiment usage receipts must remain incomplete")
        return self


class EdgeAuditSummaryArtifact(OracleModel):
    schema_version: Literal["oracle.edge_audit.summary.v1"] = EDGE_AUDIT_ARTIFACT_SCHEMA
    catalog_id: str
    config_fingerprint: str = Field(min_length=64, max_length=64)
    model: HistoricalGeminiModel = GEMINI_MODEL
    thinking_level: GeminiThinkingLevel = GEMINI_THINKING_LEVEL
    authorized_preflight: ExperimentPreflight
    basket: tuple[EdgeAuditMarketSpec, ...]
    records: tuple[EdgeAuditExperimentRecord, ...]
    failures: tuple[EdgeAuditFailure, ...]
    summary: EdgeAuditExperimentSummary
    observed_usage: ExperimentObservedUsage


class ExperimentExecutionReceipt(OracleModel):
    catalog_id: str
    experiment_id: str
    config_fingerprint: str = Field(min_length=64, max_length=64)
    authorization_fingerprint: str = Field(min_length=64, max_length=64)
    requested_markets: int = Field(ge=1)
    completed_markets: int = Field(ge=0)
    failed_markets: int = Field(ge=0)
    cohort_complete: bool
    summary_artifact_hash: str = Field(min_length=64, max_length=64)
    summary_artifact_byte_count: int = Field(ge=0)
    observed_usage: ExperimentObservedUsage


@dataclass(frozen=True, slots=True)
class ExperimentExecutionResult:
    receipt: ExperimentExecutionReceipt
    completed_runs: tuple[EdgeAuditCompletedMarket, ...]
    failures: tuple[EdgeAuditFailure, ...]


@dataclass(frozen=True, slots=True)
class _PreparedExperiment:
    entry: ExperimentCatalogEntry
    config: EdgeAuditExperimentConfig | None


@dataclass(frozen=True, slots=True)
class _ExperimentCandidate:
    catalog_id: str
    path: Path
    catalog_root: Path
    boundary_root: Path


@dataclass(frozen=True, slots=True)
class _ValidatedMarketRunner:
    runner: CostedEdgeAuditMarketRunner
    expected_gemini_calls: int
    contract_fingerprints: tuple[tuple[str, str], ...]

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
    ) -> EdgeAuditForecastExecution:
        contract_fingerprints = dict(self.contract_fingerprints)
        expected_contract = contract_fingerprints.get(spec.ticker)
        if expected_contract is None:
            raise ExperimentAuthorizationChangedError(
                f"experiment market {spec.ticker} has no authorized contract"
            )
        execution = await self.runner.run_market(
            spec,
            resolved_ticker,
            authorized_contract_fingerprint=expected_contract,
        )
        _validate_market_execution(
            execution,
            min_calls=forecast_gemini_call_floor(self.runner.agent_count),
            max_calls=self.expected_gemini_calls,
            max_retries=self.runner.max_retries,
        )
        return execution


class ForecastServiceMarketRunner:
    def __init__(
        self,
        settings: Settings,
        *,
        operation_id: str,
        telemetry_sink: TelemetrySink | None = None,
        forecast_service: ExperimentForecastService | None = None,
        session_factory: sessionmaker[Session] | None = None,
        runtime_inputs: RuntimeInputs | None = None,
    ) -> None:
        normalized_operation_id = operation_id.strip()
        if not normalized_operation_id or len(normalized_operation_id) > 200:
            raise ValueError("experiment operation ID must contain from 1 through 200 characters")
        inputs = runtime_inputs or capture_runtime_inputs(
            settings,
            bind_vertex_credentials=True,
        )
        agents = inputs.agents
        self.provider = settings.llm.provider
        self.model = settings.llm.model
        self.thinking_level = settings.llm.thinking_level
        self.agent_count = len(agents)
        self.agent_roster_fingerprint = _agent_roster_fingerprint(agents)
        self.runtime_config_fingerprint = sha256_json(
            build_run_config_snapshot(
                settings,
                execution_mode=RunExecutionMode.EXPERIMENT,
                runtime_inputs=inputs,
            )
        )
        self.max_retries = settings.llm.max_retries
        self.firecrawl_enabled = (
            settings.tools.live_web_enabled
            and inputs.provider_routing.firecrawl_api_key is not None
        )
        self.runtime_blockers = paid_runtime_input_blockers(settings, inputs)
        self._settings = settings
        self._operation_id = normalized_operation_id
        self._telemetry_sink = telemetry_sink
        self._session_factory = session_factory or _default_session_factory(settings)
        self._blob_store = BlobStore(settings.storage.blob_dir)
        self._service = forecast_service or ForecastService(
            settings,
            session_factory=self._session_factory,
        )
        self._agents = agents

    def run_id_for(self, market_ticker: str) -> str:
        return experiment_run_id(self._operation_id, market_ticker)

    def load_run_usage(self, market_ticker: str) -> ExperimentRunUsageTrace | None:
        run_id = self.run_id_for(market_ticker)
        try:
            with session_scope(self._session_factory) as session:
                run = session.get(ForecastRunRow, run_id)
                if run is None:
                    return None
                if run.execution_mode != RunExecutionMode.EXPERIMENT.value:
                    raise ExperimentProviderContractError(
                        "persisted experiment usage trace has the wrong execution mode"
                    )
                calls = tuple(
                    session.scalars(
                        select(LLMCallRow)
                        .where(LLMCallRow.run_id == run_id)
                        .order_by(LLMCallRow.sequence)
                    )
                )
                tools = tuple(
                    session.scalars(
                        select(ToolCallRow)
                        .where(ToolCallRow.run_id == run_id)
                        .order_by(ToolCallRow.id)
                    )
                )
                status = RunStatus(run.status)
            usage = _usage_from_persisted_rows(
                status=status,
                calls=calls,
                tools=tools,
                blob_store=self._blob_store,
            )
        except ExperimentProviderContractError:
            raise
        except Exception as exc:
            raise ExperimentProviderContractError(
                "persisted experiment usage trace failed integrity validation"
            ) from exc
        return ExperimentRunUsageTrace(
            run_id=run_id,
            status=status,
            observed_usage=usage,
        )

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
        *,
        authorized_contract_fingerprint: str,
    ) -> EdgeAuditForecastExecution:
        if spec.ticker != resolved_ticker:
            raise ExperimentProviderContractError(
                "experiment runner refuses substituted market tickers"
            )
        if not _is_sha256(authorized_contract_fingerprint):
            raise ExperimentAuthorizationChangedError(
                "experiment market has an invalid authorized contract fingerprint"
            )
        current_agents = capture_runtime_inputs(self._settings).agents
        if current_agents != self._agents:
            raise ExperimentAuthorizationChangedError(
                "experiment agent roster changed after cost authorization"
            )
        run_id = self.run_id_for(resolved_ticker)
        created_at = utc_now()
        response = await self._service.run(
            ForecastRequest(
                market=resolved_ticker,
                execution_mode=RunExecutionMode.EXPERIMENT,
                telemetry_sink=self._telemetry_sink,
                expected_config_fingerprint=self.runtime_config_fingerprint,
                operation_id=self._operation_id,
            ),
            run_id=run_id,
        )
        if response.run_id != run_id or response.market_ticker != resolved_ticker:
            raise ExperimentProviderContractError(
                "persisted experiment forecast returned inconsistent run identity"
            )
        return EdgeAuditForecastExecution(
            run_id=run_id,
            created_at=created_at,
            result=response.result,
        )


class ExperimentCatalog:
    def __init__(
        self,
        repository_root: Path | None = None,
        *,
        workspace_root: Path | None = None,
    ) -> None:
        self._repository_root = (repository_root or runtime_asset_root()).resolve(strict=True)
        if not self._repository_root.is_dir():
            raise ExperimentCatalogError("experiment repository root must be a directory")
        resolved_workspace = (
            workspace_root.resolve(strict=True) if workspace_root is not None else None
        )
        if resolved_workspace is not None and not resolved_workspace.is_dir():
            raise ExperimentCatalogError("experiment workspace root must be a directory")
        self._boundary_roots = tuple(
            dict.fromkeys(
                root for root in (self._repository_root, resolved_workspace) if root is not None
            )
        )
        for boundary_root in self._boundary_roots:
            self._resolve_catalog_root(boundary_root)

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return tuple(self._prepare(candidate).entry for candidate in self._candidates())

    def inspect(self, catalog_id: str) -> ExperimentCatalogEntry:
        return self._prepared_by_id(catalog_id).entry

    def _load_for_execution(self, catalog_id: str) -> _PreparedExperiment:
        return self._prepared_by_id(catalog_id)

    def _prepared_by_id(self, catalog_id: str) -> _PreparedExperiment:
        candidates = {candidate.catalog_id: candidate for candidate in self._candidates()}
        candidate = candidates.get(catalog_id)
        if candidate is None:
            raise ExperimentCatalogError(f"unknown experiment catalog ID: {catalog_id}")
        return self._prepare(candidate)

    def _candidates(self) -> tuple[_ExperimentCandidate, ...]:
        candidates: list[_ExperimentCandidate] = []
        known: dict[str, _ExperimentCandidate] = {}
        for boundary_root in self._boundary_roots:
            root = self._resolve_catalog_root(boundary_root)
            if root is None:
                continue
            for path in sorted(root.iterdir(), key=lambda candidate: candidate.name):
                if path.suffix.lower() != ".toml":
                    continue
                if path.is_symlink():
                    raise ExperimentCatalogError(
                        f"experiment catalog entries cannot be symlinks: {path.name}"
                    )
                resolved = path.resolve(strict=True)
                if not resolved.is_file() or not resolved.is_relative_to(root):
                    raise ExperimentCatalogError(
                        f"experiment catalog entry escapes its root: {path.name}"
                    )
                candidate = _ExperimentCandidate(
                    catalog_id=_catalog_id(path.name),
                    path=resolved,
                    catalog_root=root,
                    boundary_root=boundary_root,
                )
                existing = known.get(candidate.catalog_id)
                if existing is not None:
                    if existing.path == candidate.path:
                        continue
                    raise ExperimentCatalogError(
                        f"experiment catalog ID collision across roots: {candidate.catalog_id}"
                    )
                known[candidate.catalog_id] = candidate
                candidates.append(candidate)
        return tuple(sorted(candidates, key=lambda candidate: candidate.path.name))

    def _resolve_catalog_root(self, boundary_root: Path) -> Path | None:
        path = boundary_root / EXPERIMENT_CATALOG_DIRECTORY
        if path.is_symlink():
            raise ExperimentCatalogError("experiment catalog directory cannot be a symlink")
        if not path.exists():
            return None
        resolved = path.resolve(strict=True)
        if not resolved.is_dir() or not resolved.is_relative_to(boundary_root):
            raise ExperimentCatalogError("experiment catalog directory escapes the repository")
        return resolved

    def _prepare(self, candidate: _ExperimentCandidate) -> _PreparedExperiment:
        path = candidate.path
        catalog_id = candidate.catalog_id
        source_path = path.relative_to(candidate.boundary_root).as_posix()
        try:
            root = self._resolve_catalog_root(candidate.boundary_root)
            if root is None or path.is_symlink():
                raise ExperimentCatalogError("experiment catalog entry changed during inspection")
            resolved = path.resolve(strict=True)
            if (
                resolved != path
                or root != candidate.catalog_root
                or not resolved.is_file()
                or not resolved.is_relative_to(root)
            ):
                raise ExperimentCatalogError("experiment catalog entry changed during inspection")
            if path.stat().st_size > MAX_EXPERIMENT_CONFIG_BYTES:
                raise ExperimentCatalogError(
                    f"experiment config exceeds {MAX_EXPERIMENT_CONFIG_BYTES} bytes"
                )
            config = load_edge_audit_config(path)
            fingerprint = _config_fingerprint(config)
            issues = _config_issues(config)
            return _PreparedExperiment(
                entry=ExperimentCatalogEntry(
                    catalog_id=catalog_id,
                    source_path=source_path,
                    experiment_id=config.experiment_id,
                    config_fingerprint=fingerprint,
                    basket_size=len(config.markets),
                    tickers=tuple(market.ticker for market in config.markets),
                    min_valid_markets=config.min_valid_markets,
                    valid=not issues,
                    validation_issues=issues,
                ),
                config=config,
            )
        except (OSError, ValueError, ValidationError, tomllib.TOMLDecodeError) as exc:
            issue = _safe_catalog_error(exc, repository_root=candidate.boundary_root)
            return _PreparedExperiment(
                entry=ExperimentCatalogEntry(
                    catalog_id=catalog_id,
                    source_path=source_path,
                    basket_size=0,
                    valid=False,
                    validation_issues=(issue,),
                ),
                config=None,
            )


class EdgeAuditExperimentService:
    def __init__(
        self,
        *,
        catalog: ExperimentCatalog,
        blob_store: BlobStore,
        listing_client: ExperimentMarketClient,
        market_runner: CostedEdgeAuditMarketRunner,
    ) -> None:
        _validate_runner_contract(market_runner)
        self._catalog = catalog
        self._blob_store = blob_store
        self._listing_client = listing_client
        self._market_runner = market_runner
        self._compiler = MarketCompiler()

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return self._catalog.list_experiments()

    def local_preflight(self, catalog_id: str) -> ExperimentPreflight:
        return self._build_preflight(
            self._catalog._load_for_execution(catalog_id),
            availability=None,
        )

    async def preflight(
        self,
        catalog_id: str,
        *,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ExperimentPreflight:
        return await self._availability_preflight(
            self._catalog._load_for_execution(catalog_id),
            is_cancelled=is_cancelled,
        )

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
        if expected_preflight_hash is not None and not _is_sha256(expected_preflight_hash):
            raise ValueError("expected experiment preflight hash must be a SHA-256 digest")
        prepared = self._catalog._load_for_execution(catalog_id)
        if prepared.entry.config_fingerprint != expected_config_fingerprint:
            raise ExperimentConfigChangedError(f"experiment {catalog_id!r} changed after preflight")
        if not prepared.entry.valid or prepared.config is None:
            local_preflight = self._build_preflight(prepared, availability=None)
            details = "; ".join(local_preflight.blockers) or "validation failed"
            raise ExperimentConfigInvalidError(f"experiment {catalog_id!r} is invalid: {details}")
        preflight = await self._availability_preflight(
            prepared,
            is_cancelled=is_cancelled,
        )
        if not preflight.ready:
            details = "; ".join(preflight.blockers) or "validation failed"
            raise ExperimentBasketUnavailableError(
                f"experiment {catalog_id!r} is not available: {details}"
            )
        if (
            expected_preflight_hash is not None
            and sha256_json(preflight.model_dump(mode="json")) != expected_preflight_hash
        ):
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} exact preflight changed after confirmation"
            )
        if preflight.authorization_fingerprint != expected_authorization_fingerprint:
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} cost authorization changed after preflight"
            )

        try:
            execution = await run_edge_audit_basket(
                prepared.config,
                listing_client=self._listing_client,
                market_runner=_ValidatedMarketRunner(
                    runner=self._market_runner,
                    expected_gemini_calls=preflight.gemini_calls_per_market,
                    contract_fingerprints=_authorized_contract_fingerprints(preflight),
                ),
                on_progress=on_progress,
                is_cancelled=is_cancelled,
                is_fatal=_is_fatal_experiment_error,
                failure_message=_public_market_failure_message,
                verified_tickers=tuple(
                    market.ticker for market in preflight.market_availability if market.available
                ),
            )
            observed_usage = _production_observed_usage(
                config=prepared.config,
                execution=execution,
                runner=self._market_runner,
            )
            validate_observed_usage(
                preflight=preflight,
                observed=observed_usage,
            )
            summary = build_experiment_summary(
                experiment_id=prepared.config.experiment_id,
                output_path=None,
                records=execution.records,
                failures=execution.failures,
                min_valid_markets=prepared.config.min_valid_markets,
            )
            artifact = EdgeAuditSummaryArtifact(
                catalog_id=catalog_id,
                config_fingerprint=expected_config_fingerprint,
                authorized_preflight=preflight,
                basket=prepared.config.markets,
                records=execution.records,
                failures=execution.failures,
                summary=summary,
                observed_usage=observed_usage,
            )
            artifact_payload = cast(dict[str, JsonValue], artifact.model_dump(mode="json"))
            artifact_hash = self._blob_store.put_json(artifact_payload)
            receipt = ExperimentExecutionReceipt(
                catalog_id=catalog_id,
                experiment_id=prepared.config.experiment_id,
                config_fingerprint=expected_config_fingerprint,
                authorization_fingerprint=expected_authorization_fingerprint,
                requested_markets=len(prepared.config.markets),
                completed_markets=len(execution.completed),
                failed_markets=len(execution.failures),
                cohort_complete=summary.cohort_complete,
                summary_artifact_hash=artifact_hash,
                summary_artifact_byte_count=self._blob_store.byte_count(artifact_hash),
                observed_usage=observed_usage,
            )
            return ExperimentExecutionResult(
                receipt=receipt,
                completed_runs=execution.completed,
                failures=execution.failures,
            )
        except asyncio.CancelledError as exc:
            _attach_incomplete_usage_receipt(
                exc,
                catalog_id=catalog_id,
                config_fingerprint=expected_config_fingerprint,
                authorization_fingerprint=expected_authorization_fingerprint,
                config=prepared.config,
                runner=self._market_runner,
            )
            raise
        except Exception as exc:
            _attach_incomplete_usage_receipt(
                exc,
                catalog_id=catalog_id,
                config_fingerprint=expected_config_fingerprint,
                authorization_fingerprint=expected_authorization_fingerprint,
                config=prepared.config,
                runner=self._market_runner,
            )
            raise

    async def _availability_preflight(
        self,
        prepared: _PreparedExperiment,
        *,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ExperimentPreflight:
        if not prepared.entry.valid or prepared.config is None:
            return self._build_preflight(prepared, availability=None)
        availability: list[ExperimentMarketAvailability] = []
        for spec in prepared.config.markets:
            _raise_if_experiment_cancelled(is_cancelled)
            try:
                resolved = await resolve_edge_audit_ticker(spec, self._listing_client)
                if resolved != spec.ticker:
                    raise ExperimentProviderContractError(
                        "market availability response did not match the configured ticker"
                    )
                raw_payload = await self._listing_client.get_live_market_payload(spec.ticker)
                raw_market = raw_payload.get("market", raw_payload)
                if not isinstance(raw_market, dict):
                    raise ExperimentProviderContractError(
                        "Kalshi market response does not contain a market object"
                    )
                market = parse_kalshi_market(cast(dict[str, Any], raw_market))
                if market.ticker != spec.ticker:
                    raise ExperimentProviderContractError(
                        f"Kalshi returned market {market.ticker} for requested {spec.ticker}"
                    )
                require_active_market(market)
                contract_fingerprint = _question_contract_fingerprint(
                    self._compiler.compile_question(market)
                )
            except Exception as exc:
                _raise_if_experiment_cancelled(is_cancelled)
                availability.append(
                    ExperimentMarketAvailability(
                        ticker=spec.ticker,
                        available=False,
                        blocker=_availability_blocker(exc),
                    )
                )
                continue
            _raise_if_experiment_cancelled(is_cancelled)
            availability.append(
                ExperimentMarketAvailability(
                    ticker=spec.ticker,
                    available=True,
                    contract_fingerprint=contract_fingerprint,
                )
            )
        return self._build_preflight(prepared, availability=tuple(availability))

    def _build_preflight(
        self,
        prepared: _PreparedExperiment,
        *,
        availability: tuple[ExperimentMarketAvailability, ...] | None,
    ) -> ExperimentPreflight:
        entry = prepared.entry
        availability_checked = availability is not None
        all_markets_verified = (
            availability is not None
            and len(availability) == entry.basket_size
            and all(market.available for market in availability)
        )
        market_count = entry.basket_size if entry.valid and all_markets_verified else 0
        calls_per_market = forecast_gemini_call_ceiling(self._market_runner.agent_count)
        gemini_calls = calls_per_market * market_count
        search_requests = MAX_SEARCH_REQUESTS_PER_RUN * market_count
        scrape_requests = MAX_SCRAPE_REQUESTS_PER_RUN * market_count
        firecrawl_credits = (
            search_requests * FIRECRAWL_SEARCH_CREDIT_ESTIMATE
            + scrape_requests * FIRECRAWL_SCRAPE_CREDIT_ESTIMATE
        )
        blockers = list(entry.validation_issues)
        blockers.extend(getattr(self._market_runner, "runtime_blockers", ()))
        if entry.valid and availability is None:
            blockers.append("market availability has not been checked")
        elif availability is not None:
            blockers.extend(
                f"{market.ticker}: {market.blocker or 'market is unavailable'}"
                for market in availability
                if not market.available
            )
        authorization_fingerprint = (
            _authorization_fingerprint(
                entry=entry,
                markets=prepared.config.markets if prepared.config is not None else (),
                provider=self._market_runner.provider,
                agent_count=self._market_runner.agent_count,
                agent_roster_fingerprint=self._market_runner.agent_roster_fingerprint,
                runtime_config_fingerprint=(self._market_runner.runtime_config_fingerprint),
                market_contract_fingerprints=tuple(
                    cast(str, market.contract_fingerprint) for market in availability or ()
                ),
                max_retries=self._market_runner.max_retries,
                gemini_calls_per_market=calls_per_market,
                gemini_call_ceiling=gemini_calls,
                gemini_provider_request_ceiling=(
                    gemini_calls * (self._market_runner.max_retries + 1)
                ),
                firecrawl_search_request_ceiling=search_requests,
                firecrawl_scrape_request_ceiling=scrape_requests,
                firecrawl_credit_ceiling=firecrawl_credits,
            )
            if (
                entry.valid
                and prepared.config is not None
                and all_markets_verified
                and not blockers
            )
            else None
        )
        return ExperimentPreflight(
            experiment=entry,
            markets=prepared.config.markets if prepared.config is not None else (),
            availability_checked=availability_checked,
            market_availability=availability or (),
            verified_market_count=sum(1 for market in availability or () if market.available),
            ready=(
                entry.valid
                and prepared.config is not None
                and all_markets_verified
                and not blockers
            ),
            blockers=tuple(blockers),
            authorization_fingerprint=authorization_fingerprint,
            provider="vertex",
            agent_count=self._market_runner.agent_count,
            agent_roster_fingerprint=self._market_runner.agent_roster_fingerprint,
            runtime_config_fingerprint=(self._market_runner.runtime_config_fingerprint),
            gemini_calls_per_market=calls_per_market,
            gemini_call_ceiling=gemini_calls,
            gemini_provider_request_ceiling=(gemini_calls * (self._market_runner.max_retries + 1)),
            firecrawl_search_request_ceiling=search_requests,
            firecrawl_scrape_request_ceiling=scrape_requests,
            firecrawl_credit_ceiling=firecrawl_credits,
            confirmation_text=(
                f"This campaign can make {gemini_calls} Gemini logical generation calls "
                f"({gemini_calls * (self._market_runner.max_retries + 1)} provider "
                f"HTTP attempts including retries), {search_requests} Firecrawl "
                f"searches, and {scrape_requests} Firecrawl scrapes, using at most "
                f"{firecrawl_credits} Firecrawl credits before cache hits."
            ),
        )


def _catalog_id(filename: str) -> str:
    return f"experiment_{sha256_text(filename)[:24]}"


def _config_fingerprint(config: EdgeAuditExperimentConfig) -> str:
    payload = cast(JsonValue, config.model_dump(mode="json"))
    return sha256_json(payload)


def _question_contract_fingerprint(question: ForecastQuestion) -> str:
    return sha256_json(cast(JsonValue, question.model_dump(mode="json")))


def _authorized_contract_fingerprints(
    preflight: ExperimentPreflight,
) -> tuple[tuple[str, str], ...]:
    expected_tickers = tuple(market.ticker for market in preflight.markets)
    actual_tickers = tuple(market.ticker for market in preflight.market_availability)
    if expected_tickers != actual_tickers:
        raise ExperimentAuthorizationChangedError(
            "experiment market contracts do not match the authorized market set"
        )
    contracts: list[tuple[str, str]] = []
    for market in preflight.market_availability:
        if not market.available or market.contract_fingerprint is None:
            raise ExperimentAuthorizationChangedError(
                f"experiment market {market.ticker} has no authorized contract"
            )
        contracts.append((market.ticker, market.contract_fingerprint))
    return tuple(contracts)


def _authorization_fingerprint(
    *,
    entry: ExperimentCatalogEntry,
    markets: tuple[EdgeAuditMarketSpec, ...],
    provider: str,
    agent_count: int,
    agent_roster_fingerprint: str,
    runtime_config_fingerprint: str,
    market_contract_fingerprints: tuple[str, ...],
    max_retries: int,
    gemini_calls_per_market: int,
    gemini_call_ceiling: int,
    gemini_provider_request_ceiling: int,
    firecrawl_search_request_ceiling: int,
    firecrawl_scrape_request_ceiling: int,
    firecrawl_credit_ceiling: int,
) -> str:
    if entry.config_fingerprint is None:
        raise ExperimentConfigInvalidError(
            "cannot authorize an experiment without a config fingerprint"
        )
    payload: dict[str, JsonValue] = {
        "catalog_id": entry.catalog_id,
        "config_fingerprint": entry.config_fingerprint,
        "tickers": [market.ticker for market in markets],
        "provider": provider,
        "model": GEMINI_MODEL,
        "thinking_level": GEMINI_THINKING_LEVEL,
        "agent_count": agent_count,
        "agent_roster_fingerprint": agent_roster_fingerprint,
        "runtime_config_fingerprint": runtime_config_fingerprint,
        "market_contract_fingerprints": list(market_contract_fingerprints),
        "max_retries": max_retries,
        "gemini_calls_per_market": gemini_calls_per_market,
        "gemini_call_ceiling": gemini_call_ceiling,
        "gemini_provider_request_ceiling": gemini_provider_request_ceiling,
        "firecrawl_search_request_ceiling": firecrawl_search_request_ceiling,
        "firecrawl_scrape_request_ceiling": firecrawl_scrape_request_ceiling,
        "firecrawl_credit_ceiling": firecrawl_credit_ceiling,
    }
    return sha256_json(payload)


def _validate_runner_contract(runner: CostedEdgeAuditMarketRunner) -> None:
    if runner.provider != "vertex":
        raise ExperimentProviderContractError(
            "edge audit runner must use the Vertex Gemini provider"
        )
    if runner.model != GEMINI_MODEL:
        raise ExperimentProviderContractError(
            f"edge audit runner must use {GEMINI_MODEL}, got {runner.model}"
        )
    if runner.thinking_level != GEMINI_THINKING_LEVEL:
        raise ExperimentProviderContractError(
            "edge audit runner must use Gemini thinking level high"
        )
    if type(runner.agent_count) is not int or runner.agent_count < 1:
        raise ExperimentProviderContractError("edge audit runner must have at least one agent")
    if not _is_sha256(runner.agent_roster_fingerprint):
        raise ExperimentProviderContractError(
            "edge audit runner must expose a canonical agent roster fingerprint"
        )
    if not _is_sha256(runner.runtime_config_fingerprint):
        raise ExperimentProviderContractError(
            "edge audit runner must expose a canonical runtime config fingerprint"
        )
    if type(runner.max_retries) is not int or runner.max_retries < 0:
        raise ExperimentProviderContractError(
            "edge audit runner max_retries must be a nonnegative integer"
        )
    if runner.firecrawl_enabled is not True:
        raise ExperimentProviderContractError("edge audit runner must use live Firecrawl")
    if not callable(getattr(runner, "run_id_for", None)) or not callable(
        getattr(runner, "load_run_usage", None)
    ):
        raise ExperimentProviderContractError(
            "edge audit runner must expose deterministic persisted usage traces"
        )


def _agent_roster_fingerprint(agents: tuple[AgentSpec, ...]) -> str:
    payload: JsonValue = [
        cast(dict[str, JsonValue], agent.model_dump(mode="json")) for agent in agents
    ]
    return sha256_json(payload)


def _default_session_factory(settings: Settings) -> sessionmaker[Session]:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    return create_session_factory(engine)


def _is_sha256(value: str) -> bool:
    return len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def experiment_run_id(operation_id: str, market_ticker: str) -> str:
    digest = sha256_json(
        {
            "operation_id": operation_id,
            "market_ticker": market_ticker,
        }
    )
    return f"run_exp_{digest[:48]}"


def derive_observed_usage(
    *,
    completed: tuple[EdgeAuditCompletedMarket, ...],
    failures: tuple[EdgeAuditFailure, ...],
) -> ExperimentObservedUsage:
    gemini_calls = 0
    gemini_provider_requests = 0
    search_requests = 0
    scrape_requests = 0
    firecrawl_credits = 0
    usage_complete = not failures
    for completed_market in completed:
        result = completed_market.execution.result
        gemini_calls += len(result.llm_calls)
        for call in result.llm_calls:
            if call.provider_request_count is None:
                usage_complete = False
            else:
                gemini_provider_requests += call.provider_request_count
            if call.status != "completed":
                usage_complete = False
        for tool_result in result.tool_results:
            if tool_result.cached or tool_result.request.tool_id not in {
                "web_search",
                "web_fetch",
            }:
                continue
            if not tool_result.succeeded:
                usage_complete = False
            if tool_result.request.tool_id == "web_search":
                search_requests += 1
                credit_value = tool_result.payload.raw_output.get("credits_used")
            else:
                scrape_requests += 1
                credit_value = tool_result.payload.raw_output.get("credits_used")
            if credit_value is None:
                credit_value = tool_result.payload.raw_output.get("estimated_credits")
            if type(credit_value) is int and credit_value >= 0:
                firecrawl_credits += credit_value
            else:
                usage_complete = False
    return ExperimentObservedUsage(
        complete=usage_complete,
        gemini_calls=gemini_calls,
        gemini_provider_requests=gemini_provider_requests,
        firecrawl_search_requests=search_requests,
        firecrawl_scrape_requests=scrape_requests,
        firecrawl_reported_or_estimated_credits=firecrawl_credits,
    )


def _production_observed_usage(
    *,
    config: EdgeAuditExperimentConfig,
    execution: EdgeAuditBasketExecution,
    runner: CostedEdgeAuditMarketRunner,
) -> ExperimentObservedUsage:
    traces = _configured_run_usage(config=config, runner=runner)
    traces_by_ticker = {ticker: trace for ticker, trace in traces if trace is not None}
    for completed in execution.completed:
        ticker = completed.requested.ticker
        trace = traces_by_ticker.get(ticker)
        expected_usage = derive_observed_usage(completed=(completed,), failures=())
        if (
            trace is None
            or trace.run_id != completed.execution.run_id
            or trace.status is not RunStatus.COMPLETED
            or trace.observed_usage != expected_usage
        ):
            raise ExperimentProviderContractError(
                "persisted experiment usage disagrees with its completed in-memory trace"
            )
    return _combine_run_usage(
        traces=tuple(trace for _, trace in traces if trace is not None),
        complete=(
            not execution.failures
            and len(traces_by_ticker) == len(config.markets)
            and all(
                trace.status is RunStatus.COMPLETED and trace.observed_usage.complete
                for trace in traces_by_ticker.values()
            )
        ),
    )


def _configured_run_usage(
    *,
    config: EdgeAuditExperimentConfig,
    runner: CostedEdgeAuditMarketRunner,
) -> tuple[tuple[str, ExperimentRunUsageTrace | None], ...]:
    traces: list[tuple[str, ExperimentRunUsageTrace | None]] = []
    for spec in config.markets:
        trace = runner.load_run_usage(spec.ticker)
        if trace is not None and trace.run_id != runner.run_id_for(spec.ticker):
            raise ExperimentProviderContractError(
                "persisted experiment usage trace has an inconsistent run ID"
            )
        traces.append((spec.ticker, trace))
    return tuple(traces)


def _combine_run_usage(
    *,
    traces: tuple[ExperimentRunUsageTrace, ...],
    complete: bool,
) -> ExperimentObservedUsage:
    return ExperimentObservedUsage(
        complete=complete,
        gemini_calls=sum(trace.observed_usage.gemini_calls for trace in traces),
        gemini_provider_requests=sum(
            trace.observed_usage.gemini_provider_requests for trace in traces
        ),
        firecrawl_search_requests=sum(
            trace.observed_usage.firecrawl_search_requests for trace in traces
        ),
        firecrawl_scrape_requests=sum(
            trace.observed_usage.firecrawl_scrape_requests for trace in traces
        ),
        firecrawl_reported_or_estimated_credits=sum(
            trace.observed_usage.firecrawl_reported_or_estimated_credits for trace in traces
        ),
    )


def _usage_from_persisted_rows(
    *,
    status: RunStatus,
    calls: tuple[LLMCallRow, ...],
    tools: tuple[ToolCallRow, ...],
    blob_store: BlobStore,
) -> ExperimentObservedUsage:
    if any(
        call.provider != "vertex-gemini"
        or call.model not in HISTORICAL_GEMINI_MODELS
        or call.metadata_json.get("provider_thinking_level") != GEMINI_THINKING_LEVEL
        for call in calls
    ):
        raise ExperimentProviderContractError(
            "persisted failed-run usage contains an unauthorized Gemini trace"
        )
    usage_complete = status is RunStatus.COMPLETED and all(
        call.status == "completed" for call in calls
    )
    provider_requests = 0
    for call in calls:
        if call.provider_request_count is None:
            usage_complete = False
        else:
            provider_requests += call.provider_request_count
    search_requests = 0
    scrape_requests = 0
    credits = 0
    for tool in tools:
        if tool.cached or tool.tool_id not in {"web_search", "web_fetch"}:
            continue
        if tool.output_hash is None:
            raise ExperimentProviderContractError("persisted web tool trace has no output payload")
        raw_payload = blob_store.get_json(tool.output_hash)
        if sha256_json(raw_payload) != tool.output_hash:
            raise ExperimentProviderContractError("persisted web tool payload hash is inconsistent")
        payload = ToolResultPayload.model_validate(raw_payload)
        raw_output = payload.raw_output
        provider = raw_output.get("provider")
        if provider not in {None, "firecrawl"} or (tool.succeeded and provider != "firecrawl"):
            raise ExperimentProviderContractError(
                "persisted experiment web usage used a non-Firecrawl provider"
            )
        if not tool.succeeded:
            usage_complete = False
            if provider != "firecrawl":
                continue
        if tool.tool_id == "web_search":
            search_requests += 1
        else:
            scrape_requests += 1
        credit_value = raw_output.get("credits_used")
        if credit_value is None:
            credit_value = raw_output.get("estimated_credits")
        if type(credit_value) is int and credit_value >= 0:
            credits += credit_value
        else:
            usage_complete = False
    return ExperimentObservedUsage(
        complete=usage_complete,
        gemini_calls=len(calls),
        gemini_provider_requests=provider_requests,
        firecrawl_search_requests=search_requests,
        firecrawl_scrape_requests=scrape_requests,
        firecrawl_reported_or_estimated_credits=credits,
    )


def _is_fatal_experiment_error(exc: Exception) -> bool:
    return isinstance(
        exc,
        (
            ExperimentProviderContractError,
            ExperimentAuthorizationChangedError,
            MarketLivenessError,
            ToolCostCeilingError,
        ),
    )


def _attach_incomplete_usage_receipt(
    exc: BaseException,
    *,
    catalog_id: str,
    config_fingerprint: str,
    authorization_fingerprint: str,
    config: EdgeAuditExperimentConfig,
    runner: CostedEdgeAuditMarketRunner,
) -> None:
    verified_traces: list[ExperimentRunUsageTrace] = []
    for spec in config.markets:
        try:
            trace = runner.load_run_usage(spec.ticker)
            if trace is not None and trace.run_id == runner.run_id_for(spec.ticker):
                verified_traces.append(trace)
        except Exception as load_error:
            logger.warning(
                "Could not load the integrity-checked experiment usage trace for %s after %s.",
                spec.ticker,
                type(load_error).__name__,
            )
            continue
    usage = _combine_run_usage(traces=tuple(verified_traces), complete=False)
    receipt = ExperimentIncompleteUsageReceipt(
        catalog_id=catalog_id,
        config_fingerprint=config_fingerprint,
        authorization_fingerprint=authorization_fingerprint,
        requested_markets=len(config.markets),
        observed_usage=usage,
    )
    exc.__dict__["oracle_experiment_usage_receipt"] = receipt


def experiment_incomplete_usage_receipt(
    exc: BaseException,
) -> ExperimentIncompleteUsageReceipt | None:
    receipt = getattr(exc, "oracle_experiment_usage_receipt", None)
    return receipt if isinstance(receipt, ExperimentIncompleteUsageReceipt) else None


def attach_execution_incomplete_usage_receipt(
    exc: BaseException,
    result: ExperimentExecutionResult,
) -> None:
    receipt = result.receipt
    exc.__dict__["oracle_experiment_usage_receipt"] = ExperimentIncompleteUsageReceipt(
        catalog_id=receipt.catalog_id,
        config_fingerprint=receipt.config_fingerprint,
        authorization_fingerprint=receipt.authorization_fingerprint,
        requested_markets=receipt.requested_markets,
        observed_usage=receipt.observed_usage.model_copy(update={"complete": False}),
    )


def validate_observed_usage(
    *,
    preflight: ExperimentPreflight,
    observed: ExperimentObservedUsage,
) -> None:
    ceilings = (
        (observed.gemini_calls, preflight.gemini_call_ceiling, "Gemini calls"),
        (
            observed.gemini_provider_requests,
            preflight.gemini_provider_request_ceiling,
            "Gemini provider requests",
        ),
        (
            observed.firecrawl_search_requests,
            preflight.firecrawl_search_request_ceiling,
            "Firecrawl searches",
        ),
        (
            observed.firecrawl_scrape_requests,
            preflight.firecrawl_scrape_request_ceiling,
            "Firecrawl scrapes",
        ),
        (
            observed.firecrawl_reported_or_estimated_credits,
            preflight.firecrawl_credit_ceiling,
            "Firecrawl credits",
        ),
    )
    for actual, ceiling, label in ceilings:
        if actual > ceiling:
            raise ExperimentProviderContractError(
                f"{label} exceeded the confirmed ceiling: {actual} > {ceiling}"
            )


def _validate_market_execution(
    execution: EdgeAuditForecastExecution,
    *,
    min_calls: int,
    max_calls: int,
    max_retries: int,
) -> None:
    result = execution.result
    if result.execution_mode is not RunExecutionMode.EXPERIMENT:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} did not use experiment execution mode"
        )
    calls = result.llm_calls
    # Re-asks of unusable forecast outputs add calls up to the confirmed ceiling.
    if not min_calls <= len(calls) <= max_calls:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} recorded {len(calls)} Gemini calls; "
            f"expected {min_calls} to {max_calls}"
        )
    unexpected_models = sorted({call.model for call in calls if call.model != GEMINI_MODEL})
    if unexpected_models:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} used unsupported Gemini models: "
            f"{', '.join(unexpected_models)}"
        )
    unexpected_providers = sorted(
        {call.provider for call in calls if call.provider != "vertex-gemini"}
    )
    if unexpected_providers:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} used unsupported LLM providers: "
            f"{', '.join(unexpected_providers)}"
        )
    if any(call.metadata.get("provider_thinking_level") != GEMINI_THINKING_LEVEL for call in calls):
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} did not record Gemini thinking level high"
        )
    if len({call.sequence for call in calls}) != len(calls):
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} contains duplicate Gemini trace sequences"
        )
    if any(call.retry_count > max_retries for call in calls):
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} exceeded the configured Gemini retry limit"
        )
    for tool_result in result.tool_results:
        if (
            tool_result.cached
            or not tool_result.succeeded
            or tool_result.request.tool_id not in {"web_search", "web_fetch"}
        ):
            continue
        if tool_result.payload.raw_output.get("provider") != "firecrawl":
            raise ExperimentProviderContractError(
                f"run {execution.run_id!r} used a non-Firecrawl web provider"
            )


def _config_issues(config: EdgeAuditExperimentConfig) -> tuple[str, ...]:
    issues: list[str] = []
    if config.min_valid_markets > len(config.markets):
        issues.append("min_valid_markets exceeds the experiment market count")
    if config.output_dir.is_absolute() or ".." in config.output_dir.parts:
        issues.append("experiment output_dir must be repository-relative")
    return tuple(issues)


def _public_market_failure_message(exc: Exception) -> str:
    message = " ".join(str(exc).split())
    if message.startswith("configured market is not open:"):
        return message[:500]
    if message.startswith("experiment runner returned a forecast for "):
        return message[:500]
    causes = tuple(_exception_chain(exc))
    if any(isinstance(cause, PriceLeakageError) for cause in causes):
        return (
            "Forecast skipped because research evidence failed the blind price quarantine. "
            "No recommendation was produced."
        )
    if any(isinstance(cause, ResearchGatheringError) for cause in causes):
        return (
            "Forecast skipped because Oracle could not gather sufficient clean evidence. "
            "No recommendation was produced."
        )
    if any(isinstance(cause, ToolCostCeilingError) for cause in causes):
        return (
            "Forecast skipped because the authorized provider budget was exhausted. "
            "No recommendation was produced."
        )
    return f"Market execution failed safely ({type(exc).__name__}). No recommendation was produced."


def _exception_chain(exc: BaseException) -> tuple[BaseException, ...]:
    causes: list[BaseException] = []
    current: BaseException | None = exc
    while current is not None and current not in causes:
        causes.append(current)
        current = current.__cause__ or current.__context__
    return tuple(causes)


def _availability_blocker(exc: Exception) -> str:
    message = " ".join(str(exc).split())
    if message.startswith("configured market is not open:"):
        return message[:500]
    if isinstance(exc, MarketLivenessError):
        return message[:500]
    return f"market availability check failed ({type(exc).__name__})"


def _raise_if_experiment_cancelled(
    is_cancelled: Callable[[], bool] | None,
) -> None:
    if is_cancelled is not None and is_cancelled():
        raise asyncio.CancelledError


def _safe_catalog_error(exc: Exception, *, repository_root: Path) -> str:
    message = " ".join(str(exc).split()).replace(str(repository_root), "<repository>")
    return (message or type(exc).__name__)[:500]
