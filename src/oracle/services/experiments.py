from __future__ import annotations

import asyncio
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, Protocol, cast

from pydantic import Field, ValidationError

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, Settings
from oracle.core.hashing import sha256_json, sha256_text
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel
from oracle.experiments.edge_audit import (
    EdgeAuditCompletedMarket,
    EdgeAuditExperimentConfig,
    EdgeAuditExperimentRecord,
    EdgeAuditExperimentSummary,
    EdgeAuditFailure,
    EdgeAuditForecastExecution,
    EdgeAuditMarketRunner,
    EdgeAuditMarketSpec,
    EdgeAuditProgress,
    MarketListingClient,
    build_experiment_summary,
    load_edge_audit_config,
    resolve_edge_audit_ticker,
    run_edge_audit_basket,
)
from oracle.forecasting.roster import load_agent_roster
from oracle.forecasting.schemas import AgentSpec
from oracle.observability.telemetry import TelemetrySink
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.research.gathering import (
    MAX_SCRAPE_REQUESTS_PER_RUN,
    MAX_SEARCH_REQUESTS_PER_RUN,
)
from oracle.services.forecasting import ForecastRequest, ForecastResponse, ForecastService
from oracle.tools.web import (
    FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
    FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
)

EXPERIMENT_CATALOG_DIRECTORY: Final = Path("config/experiments")
MAX_EXPERIMENT_CONFIG_BYTES: Final = 256 * 1024
RESEARCH_GEMINI_CALLS_PER_MARKET: Final = 2
GEMINI_CALLS_PER_AGENT_PER_MARKET: Final = 4
EDGE_AUDIT_ARTIFACT_SCHEMA: Final = "oracle.edge_audit.summary.v1"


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


class CostedEdgeAuditMarketRunner(EdgeAuditMarketRunner, Protocol):
    provider: str
    model: str
    thinking_level: str
    agent_count: int
    agent_roster_fingerprint: str
    max_retries: int
    firecrawl_enabled: bool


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
    model: Literal["gemini-3.6-flash"] = GEMINI_MODEL
    thinking_level: Literal["high"] = GEMINI_THINKING_LEVEL
    agent_count: int = Field(ge=1)
    agent_roster_fingerprint: str = Field(min_length=64, max_length=64)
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


class EdgeAuditSummaryArtifact(OracleModel):
    schema_version: Literal["oracle.edge_audit.summary.v1"] = EDGE_AUDIT_ARTIFACT_SCHEMA
    catalog_id: str
    config_fingerprint: str = Field(min_length=64, max_length=64)
    model: Literal["gemini-3.6-flash"] = GEMINI_MODEL
    thinking_level: Literal["high"] = GEMINI_THINKING_LEVEL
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
class _ValidatedMarketRunner:
    runner: CostedEdgeAuditMarketRunner
    expected_gemini_calls: int

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
    ) -> EdgeAuditForecastExecution:
        execution = await self.runner.run_market(spec, resolved_ticker)
        _validate_market_execution(
            execution,
            expected_calls=self.expected_gemini_calls,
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
    ) -> None:
        normalized_operation_id = operation_id.strip()
        if not normalized_operation_id or len(normalized_operation_id) > 200:
            raise ValueError("experiment operation ID must contain from 1 through 200 characters")
        agents = load_agent_roster(settings.forecasting.agent_registry_path)
        self.provider = settings.llm.provider
        self.model = settings.llm.model
        self.thinking_level = settings.llm.thinking_level
        self.agent_count = len(agents)
        self.agent_roster_fingerprint = _agent_roster_fingerprint(agents)
        self.max_retries = settings.llm.max_retries
        self.firecrawl_enabled = (
            settings.tools.live_web_enabled and not settings.tools.bootstrap_enabled
        )
        self._settings = settings
        self._operation_id = normalized_operation_id
        self._telemetry_sink = telemetry_sink
        self._service = forecast_service or ForecastService(settings)
        self._agents = agents

    def run_id_for(self, market_ticker: str) -> str:
        return experiment_run_id(self._operation_id, market_ticker)

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
    ) -> EdgeAuditForecastExecution:
        if spec.ticker != resolved_ticker:
            raise ExperimentProviderContractError(
                "experiment runner refuses substituted market tickers"
            )
        current_agents = load_agent_roster(self._settings.forecasting.agent_registry_path)
        if current_agents != self._agents:
            raise ExperimentAuthorizationChangedError(
                "experiment agent roster changed after cost authorization"
            )
        run_id = self.run_id_for(resolved_ticker)
        created_at = utc_now()
        response = await self._service.run(
            ForecastRequest(
                market=resolved_ticker,
                persist=True,
                execution_mode=RunExecutionMode.EXPERIMENT,
                telemetry_sink=self._telemetry_sink,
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
    def __init__(self, repository_root: Path) -> None:
        self._repository_root = repository_root.resolve(strict=True)
        if not self._repository_root.is_dir():
            raise ExperimentCatalogError("experiment repository root must be a directory")
        self._resolve_catalog_root()

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return tuple(self._prepare(path).entry for _, path in self._candidates())

    def inspect(self, catalog_id: str) -> ExperimentCatalogEntry:
        return self._prepared_by_id(catalog_id).entry

    def _load_for_execution(self, catalog_id: str) -> _PreparedExperiment:
        return self._prepared_by_id(catalog_id)

    def _prepared_by_id(self, catalog_id: str) -> _PreparedExperiment:
        candidates = dict(self._candidates())
        path = candidates.get(catalog_id)
        if path is None:
            raise ExperimentCatalogError(f"unknown experiment catalog ID: {catalog_id}")
        return self._prepare(path)

    def _candidates(self) -> tuple[tuple[str, Path], ...]:
        root = self._resolve_catalog_root()
        if root is None:
            return ()
        candidates: list[tuple[str, Path]] = []
        known_ids: set[str] = set()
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
            catalog_id = _catalog_id(path.name)
            if catalog_id in known_ids:
                raise ExperimentCatalogError("experiment catalog ID collision")
            known_ids.add(catalog_id)
            candidates.append((catalog_id, resolved))
        return tuple(candidates)

    def _resolve_catalog_root(self) -> Path | None:
        path = self._repository_root / EXPERIMENT_CATALOG_DIRECTORY
        if path.is_symlink():
            raise ExperimentCatalogError("experiment catalog directory cannot be a symlink")
        if not path.exists():
            return None
        resolved = path.resolve(strict=True)
        if not resolved.is_dir() or not resolved.is_relative_to(self._repository_root):
            raise ExperimentCatalogError("experiment catalog directory escapes the repository")
        return resolved

    def _prepare(self, path: Path) -> _PreparedExperiment:
        catalog_id = _catalog_id(path.name)
        source_path = path.relative_to(self._repository_root).as_posix()
        try:
            root = self._resolve_catalog_root()
            if root is None or path.is_symlink():
                raise ExperimentCatalogError("experiment catalog entry changed during inspection")
            resolved = path.resolve(strict=True)
            if resolved != path or not resolved.is_file() or not resolved.is_relative_to(root):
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
            issue = _safe_catalog_error(exc, repository_root=self._repository_root)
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
        listing_client: MarketListingClient,
        market_runner: CostedEdgeAuditMarketRunner,
    ) -> None:
        _validate_runner_contract(market_runner)
        self._catalog = catalog
        self._blob_store = blob_store
        self._listing_client = listing_client
        self._market_runner = market_runner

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
        if expected_preflight_hash is not None and not _is_sha256(
            expected_preflight_hash
        ):
            raise ValueError("expected experiment preflight hash must be a SHA-256 digest")
        prepared = self._catalog._load_for_execution(catalog_id)
        if prepared.entry.config_fingerprint != expected_config_fingerprint:
            raise ExperimentConfigChangedError(
                f"experiment {catalog_id!r} changed after preflight"
            )
        if not prepared.entry.valid or prepared.config is None:
            local_preflight = self._build_preflight(prepared, availability=None)
            details = "; ".join(local_preflight.blockers) or "validation failed"
            raise ExperimentConfigInvalidError(
                f"experiment {catalog_id!r} is invalid: {details}"
            )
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
            and sha256_json(preflight.model_dump(mode="json"))
            != expected_preflight_hash
        ):
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} exact preflight changed after confirmation"
            )
        if preflight.authorization_fingerprint != expected_authorization_fingerprint:
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} cost authorization changed after preflight"
            )

        execution = await run_edge_audit_basket(
            prepared.config,
            listing_client=self._listing_client,
            market_runner=_ValidatedMarketRunner(
                runner=self._market_runner,
                expected_gemini_calls=preflight.gemini_calls_per_market,
            ),
            on_progress=on_progress,
            is_cancelled=is_cancelled,
            is_fatal=lambda exc: isinstance(
                exc,
                (ExperimentProviderContractError, ExperimentAuthorizationChangedError),
            ),
            failure_message=_public_market_failure_message,
            verified_tickers=tuple(
                market.ticker
                for market in preflight.market_availability
                if market.available
            ),
        )
        observed_usage = derive_observed_usage(
            completed=execution.completed,
            failures=execution.failures,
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
                    available=resolved == spec.ticker,
                    blocker=(
                        None
                        if resolved == spec.ticker
                        else "market availability response did not match the configured ticker"
                    ),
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
        calls_per_market = (
            RESEARCH_GEMINI_CALLS_PER_MARKET
            + GEMINI_CALLS_PER_AGENT_PER_MARKET * self._market_runner.agent_count
        )
        gemini_calls = calls_per_market * market_count
        search_requests = MAX_SEARCH_REQUESTS_PER_RUN * market_count
        scrape_requests = MAX_SCRAPE_REQUESTS_PER_RUN * market_count
        firecrawl_credits = (
            search_requests * FIRECRAWL_SEARCH_CREDIT_ESTIMATE
            + scrape_requests * FIRECRAWL_SCRAPE_CREDIT_ESTIMATE
        )
        blockers = list(entry.validation_issues)
        if entry.valid and availability is None:
            blockers.append("market availability has not been verified")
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
            if entry.valid and prepared.config is not None and all_markets_verified
            else None
        )
        return ExperimentPreflight(
            experiment=entry,
            markets=prepared.config.markets if prepared.config is not None else (),
            availability_checked=availability_checked,
            market_availability=availability or (),
            verified_market_count=sum(
                1 for market in availability or () if market.available
            ),
            ready=(
                entry.valid
                and prepared.config is not None
                and all_markets_verified
            ),
            blockers=tuple(blockers),
            authorization_fingerprint=authorization_fingerprint,
            provider="vertex",
            agent_count=self._market_runner.agent_count,
            agent_roster_fingerprint=self._market_runner.agent_roster_fingerprint,
            gemini_calls_per_market=calls_per_market,
            gemini_call_ceiling=gemini_calls,
            gemini_provider_request_ceiling=(
                gemini_calls * (self._market_runner.max_retries + 1)
            ),
            firecrawl_search_request_ceiling=search_requests,
            firecrawl_scrape_request_ceiling=scrape_requests,
            firecrawl_credit_ceiling=firecrawl_credits,
            confirmation_text=(
                f"This basket can make {gemini_calls} Gemini generation calls "
                f"({gemini_calls * (self._market_runner.max_retries + 1)} provider "
                f"requests including retries), {search_requests} Firecrawl searches, "
                f"and {scrape_requests} Firecrawl scrapes, using at most "
                f"{firecrawl_credits} Firecrawl credits before cache hits."
            ),
        )


def _catalog_id(filename: str) -> str:
    return f"experiment_{sha256_text(filename)[:24]}"


def _config_fingerprint(config: EdgeAuditExperimentConfig) -> str:
    payload = cast(JsonValue, config.model_dump(mode="json"))
    return sha256_json(payload)


def _authorization_fingerprint(
    *,
    entry: ExperimentCatalogEntry,
    markets: tuple[EdgeAuditMarketSpec, ...],
    provider: str,
    agent_count: int,
    agent_roster_fingerprint: str,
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
    if type(runner.max_retries) is not int or runner.max_retries < 0:
        raise ExperimentProviderContractError(
            "edge audit runner max_retries must be a nonnegative integer"
        )
    if runner.firecrawl_enabled is not True:
        raise ExperimentProviderContractError("edge audit runner must use live Firecrawl")


def _agent_roster_fingerprint(agents: tuple[AgentSpec, ...]) -> str:
    payload: JsonValue = [
        cast(dict[str, JsonValue], agent.model_dump(mode="json"))
        for agent in agents
    ]
    return sha256_json(payload)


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
        gemini_provider_requests += sum(1 + call.retry_count for call in result.llm_calls)
        for tool_result in result.tool_results:
            if tool_result.cached or tool_result.request.tool_id not in {
                "web_search",
                "web_fetch",
            }:
                continue
            if tool_result.request.tool_id == "web_search":
                search_requests += 1
                credit_key = "credits_used"
            else:
                scrape_requests += 1
                credit_key = "estimated_credits"
            credit_value = tool_result.payload.raw_output.get(credit_key)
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
    expected_calls: int,
    max_retries: int,
) -> None:
    result = execution.result
    if result.execution_mode is not RunExecutionMode.EXPERIMENT:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} did not use experiment execution mode"
        )
    calls = result.llm_calls
    if len(calls) != expected_calls:
        raise ExperimentProviderContractError(
            f"run {execution.run_id!r} recorded {len(calls)} Gemini calls; "
            f"expected {expected_calls}"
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
    if any(
        call.metadata.get("provider_thinking_level") != GEMINI_THINKING_LEVEL
        for call in calls
    ):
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
        issues.append("min_valid_markets exceeds the experiment basket size")
    if config.output_dir.is_absolute() or ".." in config.output_dir.parts:
        issues.append("experiment output_dir must be repository-relative")
    return tuple(issues)


def _public_market_failure_message(exc: Exception) -> str:
    message = " ".join(str(exc).split())
    if message.startswith("configured market is not open:"):
        return message[:500]
    if message.startswith("experiment runner returned a forecast for "):
        return message[:500]
    return "Market execution failed. Inspect the local Oracle process for details."


def _availability_blocker(exc: Exception) -> str:
    message = " ".join(str(exc).split())
    if message.startswith("configured market is not open:"):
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
