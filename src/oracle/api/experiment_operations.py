from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol, cast
from uuid import uuid4

from pydantic import Field, ValidationError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.hashing import sha256_json, sha256_text
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, StageStatus
from oracle.experiments.edge_audit import (
    EdgeAuditCompletedMarket,
    EdgeAuditProgress,
    build_experiment_summary,
    record_from_result,
)
from oracle.market.kalshi_client import KalshiClient
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ArtifactRow, OperationKind, OperationStatus
from oracle.persistence.repositories import (
    ArtifactRepository,
    OperationRecord,
    OperationRepository,
    OperationStateError,
)
from oracle.persistence.session import session_scope
from oracle.services.execution import OperationBusyError
from oracle.services.experiments import (
    CostedEdgeAuditMarketRunner,
    EdgeAuditExperimentService,
    EdgeAuditSummaryArtifact,
    ExperimentAuthorizationChangedError,
    ExperimentBasketUnavailableError,
    ExperimentCatalog,
    ExperimentCatalogEntry,
    ExperimentConfigChangedError,
    ExperimentExecutionReceipt,
    ExperimentExecutionResult,
    ExperimentObservedUsage,
    ExperimentPreflight,
    ExperimentProviderContractError,
    ForecastServiceMarketRunner,
    attach_execution_incomplete_usage_receipt,
    derive_observed_usage,
    experiment_run_id,
    validate_observed_usage,
)


class ExperimentOperationNotFoundError(ValueError):
    pass


class ExperimentSummaryUnavailableError(ValueError):
    pass


class ExperimentOperationService(Protocol):
    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        raise NotImplementedError

    async def preflight(
        self,
        catalog_id: str,
        *,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ExperimentPreflight:
        raise NotImplementedError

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
        raise NotImplementedError


class ExperimentServiceFactory(Protocol):
    def create(self, operation_id: str) -> ExperimentOperationService:
        raise NotImplementedError


class LiveExperimentServiceFactory:
    def __init__(
        self,
        *,
        settings: Settings,
        repository_root: Path,
        workspace_root: Path | None = None,
        blob_store: BlobStore,
        session_factory: sessionmaker[Session],
    ) -> None:
        self._settings = settings
        self._repository_root = repository_root
        self._workspace_root = workspace_root
        self._blob_store = blob_store
        self._session_factory = session_factory

    def create(self, operation_id: str) -> ExperimentOperationService:
        return EdgeAuditExperimentService(
            catalog=ExperimentCatalog(
                self._repository_root,
                workspace_root=self._workspace_root,
            ),
            blob_store=self._blob_store,
            listing_client=KalshiClient(
                self._settings.kalshi.base_url,
                timeout_seconds=self._settings.kalshi.timeout_seconds,
            ),
            market_runner=cast(
                CostedEdgeAuditMarketRunner,
                ForecastServiceMarketRunner(
                    self._settings,
                    operation_id=operation_id,
                    session_factory=self._session_factory,
                ),
            ),
        )


class ExperimentCatalogPayload(OracleModel):
    experiments: tuple[ExperimentCatalogEntry, ...]


class ExperimentPreflightRequest(OracleModel):
    catalog_id: str = Field(min_length=1, max_length=256)


class ExperimentPreflightPayload(OracleModel):
    preflight: ExperimentPreflight
    preflight_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class ExperimentStartRequest(OracleModel):
    catalog_id: str = Field(min_length=1, max_length=256)
    config_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    authorization_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    preflight_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    idempotency_key: str = Field(min_length=8, max_length=128)
    confirm_live_cost: bool


class ExperimentSummaryPayload(OracleModel):
    operation_id: str = Field(min_length=1, max_length=64)
    summary_artifact_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    summary: EdgeAuditSummaryArtifact


@dataclass(frozen=True, slots=True)
class VerifiedExperimentSummary:
    payload: ExperimentSummaryPayload
    artifact_byte_count: int


class ExperimentOperationCoordinator:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        blob_store: BlobStore,
        service_factory: ExperimentServiceFactory,
    ) -> None:
        self._session_factory = session_factory
        self._blob_store = blob_store
        self._service_factory = service_factory

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        return self._service_factory.create("experiment-catalog").list_experiments()

    async def preflight(self, catalog_id: str) -> ExperimentPreflight:
        _require_bounded_string(
            catalog_id,
            label="experiment catalog ID",
            minimum=1,
            maximum=256,
        )
        operation_id = f"preflight_{sha256_text(catalog_id)[:32]}"
        return await self._service_factory.create(operation_id).preflight(catalog_id)

    async def submit(
        self,
        *,
        catalog_id: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
        before_new_operation: Callable[[], None],
    ) -> OperationRecord:
        self._validate_submission(
            catalog_id=catalog_id,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            idempotency_key=idempotency_key,
            confirm_live_cost=confirm_live_cost,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_launch(
                    existing,
                    catalog_id=catalog_id,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            before_new_operation()
            _require_idle(repository)

        operation_id = f"op_{uuid4().hex}"
        request = await self._authorized_request(
            operation_id=operation_id,
            catalog_id=catalog_id,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            confirmation_generation=1,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_launch(
                    existing,
                    catalog_id=catalog_id,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            _require_idle(repository)
            return repository.submit(
                operation_id=operation_id,
                kind=OperationKind.EXPERIMENT,
                idempotency_key=idempotency_key,
                request=request,
            )

    async def retry(
        self,
        operation_id: str,
        *,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
        before_new_operation: Callable[[], None],
    ) -> OperationRecord:
        _require_bounded_string(
            operation_id,
            label="operation ID",
            minimum=1,
            maximum=64,
        )
        _require_sha256(expected_config_fingerprint, label="experiment config fingerprint")
        _require_sha256(
            expected_authorization_fingerprint,
            label="experiment authorization fingerprint",
        )
        _require_sha256(expected_preflight_hash, label="experiment preflight hash")
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        if not confirm_live_cost:
            raise OperationStateError(
                "experiment retries require a new confirmation of live provider cost"
            )

        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            source = _retry_source(repository, operation_id, idempotency_key)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_retry(
                    existing,
                    source=source,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            before_new_operation()
            _require_idle(repository)
            catalog_id = _required_string(source.request, "catalog_id", maximum=256)
            generation = _required_int(
                source.request,
                "confirmation_generation",
                minimum=1,
                maximum=1_000_000,
            )

        new_operation_id = f"op_{uuid4().hex}"
        request = await self._authorized_request(
            operation_id=new_operation_id,
            catalog_id=catalog_id,
            expected_config_fingerprint=expected_config_fingerprint,
            expected_authorization_fingerprint=expected_authorization_fingerprint,
            expected_preflight_hash=expected_preflight_hash,
            confirmation_generation=generation + 1,
        )
        with session_scope(self._session_factory) as session:
            repository = OperationRepository(session)
            source = _retry_source(repository, operation_id, idempotency_key)
            existing = repository.get_by_idempotency_key(idempotency_key)
            if existing is not None:
                return _verify_existing_retry(
                    existing,
                    source=source,
                    config_fingerprint=expected_config_fingerprint,
                    authorization_fingerprint=expected_authorization_fingerprint,
                    preflight_hash=expected_preflight_hash,
                )
            _require_idle(repository)
            return repository.retry_terminal(
                operation_id,
                new_operation_id=new_operation_id,
                idempotency_key=idempotency_key,
                request=request,
            )

    async def execute(
        self,
        operation: OperationRecord,
        *,
        on_progress: Callable[[EdgeAuditProgress], None],
        is_cancelled: Callable[[], bool],
    ) -> ExperimentExecutionResult:
        request = operation.request
        _validate_cost_boundary(request)
        catalog_id = _required_string(request, "catalog_id", maximum=256)
        result = await self._service_factory.create(operation.operation_id).execute(
            catalog_id,
            expected_config_fingerprint=_required_sha256(request, "config_fingerprint"),
            expected_authorization_fingerprint=_required_sha256(
                request,
                "authorization_fingerprint",
            ),
            expected_preflight_hash=_required_sha256(request, "preflight_hash"),
            on_progress=on_progress,
            is_cancelled=is_cancelled,
        )
        try:
            if is_cancelled():
                raise asyncio.CancelledError
            _validate_execution_result(
                operation,
                result,
                blob_store=self._blob_store,
            )
        except BaseException as exc:
            attach_execution_incomplete_usage_receipt(exc, result)
            raise
        return result

    def complete(
        self,
        operation: OperationRecord,
        result: ExperimentExecutionResult,
    ) -> None:
        try:
            _validate_execution_result(
                operation,
                result,
                blob_store=self._blob_store,
            )
            with session_scope(self._session_factory) as session:
                repository = OperationRepository(session)
                current = repository.get(operation.operation_id)
                if current is None:
                    raise OperationStateError(f"unknown operation: {operation.operation_id}")
                if current.status in {
                    OperationStatus.CANCEL_REQUESTED,
                    OperationStatus.CANCELLED,
                }:
                    raise asyncio.CancelledError
                ArtifactRepository(session, self._blob_store).register_blob(
                    result.receipt.summary_artifact_hash,
                    content_type="application/json",
                    created_at=utc_now(),
                )
                repository.mark_succeeded(
                    operation.operation_id,
                    result=_receipt_payload(result),
                )
        except BaseException as exc:
            attach_execution_incomplete_usage_receipt(exc, result)
            raise

    def read_summary(self, operation_id: str) -> VerifiedExperimentSummary:
        with session_scope(self._session_factory) as session:
            operation = OperationRepository(session).get(operation_id)
        if operation is None or operation.kind is not OperationKind.EXPERIMENT:
            raise ExperimentOperationNotFoundError(f"unknown experiment operation: {operation_id}")
        if operation.status is not OperationStatus.SUCCEEDED or operation.result is None:
            raise ExperimentSummaryUnavailableError(
                f"experiment operation {operation_id!r} has no completed summary"
            )
        try:
            receipt = ExperimentExecutionReceipt.model_validate(operation.result)
        except ValidationError as exc:
            raise OperationStateError(
                f"experiment operation {operation_id!r} has an invalid summary receipt"
            ) from exc
        summary, byte_count = _load_and_validate_artifact(
            operation,
            receipt,
            blob_store=self._blob_store,
        )
        with session_scope(self._session_factory) as session:
            artifact = session.get(ArtifactRow, receipt.summary_artifact_hash)
        if (
            artifact is None
            or artifact.content_type != "application/json"
            or artifact.byte_count != byte_count
        ):
            raise OperationStateError(
                f"experiment operation {operation_id!r} has an invalid summary artifact"
            )
        return VerifiedExperimentSummary(
            payload=ExperimentSummaryPayload(
                operation_id=operation_id,
                summary_artifact_hash=receipt.summary_artifact_hash,
                summary=summary,
            ),
            artifact_byte_count=byte_count,
        )

    async def _authorized_request(
        self,
        *,
        operation_id: str,
        catalog_id: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        confirmation_generation: int,
    ) -> dict[str, JsonValue]:
        preflight = await self._service_factory.create(operation_id).preflight(catalog_id)
        current_config = preflight.experiment.config_fingerprint
        if current_config != expected_config_fingerprint:
            raise ExperimentConfigChangedError(f"experiment {catalog_id!r} changed after preflight")
        if not preflight.ready:
            details = "; ".join(preflight.blockers) or "validation failed"
            raise ExperimentBasketUnavailableError(
                f"experiment {catalog_id!r} is not available: {details}"
            )
        if preflight.authorization_fingerprint != expected_authorization_fingerprint:
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} cost authorization changed after preflight"
            )
        current_preflight_hash = sha256_json(preflight.model_dump(mode="json"))
        if current_preflight_hash != expected_preflight_hash:
            raise ExperimentAuthorizationChangedError(
                f"experiment {catalog_id!r} exact preflight changed after confirmation"
            )
        experiment_id = preflight.experiment.experiment_id
        if experiment_id is None:
            raise OperationStateError("experiment preflight has no experiment ID")
        max_retries = _preflight_max_retries(preflight)
        market_contract_fingerprints = _preflight_contract_fingerprints(preflight)
        return {
            "catalog_id": catalog_id,
            "experiment_id": experiment_id,
            "config_fingerprint": expected_config_fingerprint,
            "authorization_fingerprint": expected_authorization_fingerprint,
            "preflight_hash": expected_preflight_hash,
            "provider": preflight.provider,
            "model": preflight.model,
            "thinking_level": preflight.thinking_level,
            "agent_count": preflight.agent_count,
            "agent_roster_fingerprint": preflight.agent_roster_fingerprint,
            "runtime_config_fingerprint": preflight.runtime_config_fingerprint,
            "max_retries": max_retries,
            "market_count": len(preflight.markets),
            "tickers": [market.ticker for market in preflight.markets],
            "market_contract_fingerprints": list(market_contract_fingerprints),
            "gemini_calls_per_market": preflight.gemini_calls_per_market,
            "gemini_call_ceiling": preflight.gemini_call_ceiling,
            "gemini_provider_request_ceiling": preflight.gemini_provider_request_ceiling,
            "firecrawl_search_request_ceiling": preflight.firecrawl_search_request_ceiling,
            "firecrawl_scrape_request_ceiling": preflight.firecrawl_scrape_request_ceiling,
            "firecrawl_credit_ceiling": preflight.firecrawl_credit_ceiling,
            "uses_live_gemini": True,
            "uses_firecrawl": True,
            "uses_network": True,
            "live_cost_confirmation": preflight.confirmation_text,
            "live_cost_confirmed": True,
            "confirmation_generation": confirmation_generation,
        }

    @staticmethod
    def _validate_submission(
        *,
        catalog_id: str,
        expected_config_fingerprint: str,
        expected_authorization_fingerprint: str,
        expected_preflight_hash: str,
        idempotency_key: str,
        confirm_live_cost: bool,
    ) -> None:
        _require_bounded_string(
            catalog_id,
            label="experiment catalog ID",
            minimum=1,
            maximum=256,
        )
        _require_sha256(expected_config_fingerprint, label="experiment config fingerprint")
        _require_sha256(
            expected_authorization_fingerprint,
            label="experiment authorization fingerprint",
        )
        _require_sha256(expected_preflight_hash, label="experiment preflight hash")
        _require_bounded_string(
            idempotency_key,
            label="idempotency key",
            minimum=8,
            maximum=128,
        )
        if not confirm_live_cost:
            raise OperationStateError("experiment submission requires live cost confirmation")


class OperationExperimentSink:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        operation_id: str,
    ) -> None:
        self._session_factory = session_factory
        self._operation_id = operation_id

    def __call__(self, progress: EdgeAuditProgress) -> None:
        finished = (
            progress.completed_markets + progress.failed_markets == progress.market_count
            and progress.stage in {"completed", "failed"}
        )
        payload: dict[str, JsonValue] = {
            "market_stage": progress.stage,
            "market_index": progress.market_index,
            "market_count": progress.market_count,
            "requested_ticker": progress.requested_ticker,
            "completed_markets": progress.completed_markets,
            "failed_markets": progress.failed_markets,
        }
        if progress.resolved_ticker is not None:
            payload["resolved_ticker"] = progress.resolved_ticker
        with session_scope(self._session_factory) as session:
            OperationRepository(session).record_stage(
                self._operation_id,
                stage_name="experiment_markets",
                status=StageStatus.COMPLETED if finished else StageStatus.RUNNING,
                payload=payload,
            )


def _validate_execution_result(
    operation: OperationRecord,
    result: ExperimentExecutionResult,
    *,
    blob_store: BlobStore,
) -> None:
    receipt = ExperimentExecutionReceipt.model_validate(result.receipt.model_dump(mode="json"))
    summary, _ = _load_and_validate_artifact(
        operation,
        receipt,
        blob_store=blob_store,
    )
    _validate_completed_run_provenance(
        operation,
        summary,
        result.completed_runs,
    )
    completed_usage = derive_observed_usage(
        completed=result.completed_runs,
        failures=(),
    )
    usage_matches = (
        completed_usage == summary.observed_usage
        if not result.failures
        else (
            not summary.observed_usage.complete
            and _usage_contains(summary.observed_usage, completed_usage)
        )
    )
    if (
        tuple(completed.record for completed in result.completed_runs) != summary.records
        or result.failures != summary.failures
        or not usage_matches
    ):
        raise OperationStateError("experiment execution result disagrees with its summary artifact")


def _usage_contains(
    total: ExperimentObservedUsage,
    subset: ExperimentObservedUsage,
) -> bool:
    return (
        total.gemini_calls >= subset.gemini_calls
        and total.gemini_provider_requests >= subset.gemini_provider_requests
        and total.firecrawl_search_requests >= subset.firecrawl_search_requests
        and total.firecrawl_scrape_requests >= subset.firecrawl_scrape_requests
        and total.firecrawl_reported_or_estimated_credits
        >= subset.firecrawl_reported_or_estimated_credits
    )


def _load_and_validate_artifact(
    operation: OperationRecord,
    receipt: ExperimentExecutionReceipt,
    *,
    blob_store: BlobStore,
) -> tuple[EdgeAuditSummaryArtifact, int]:
    _require_sha256(receipt.summary_artifact_hash, label="experiment summary artifact hash")
    try:
        raw_payload = blob_store.get_json(receipt.summary_artifact_hash)
        byte_count = blob_store.byte_count(receipt.summary_artifact_hash)
    except (OSError, ValueError) as exc:
        raise OperationStateError(
            "experiment execution did not produce a readable summary artifact"
        ) from exc
    try:
        summary = EdgeAuditSummaryArtifact.model_validate(raw_payload)
    except ValidationError as exc:
        raise OperationStateError("experiment summary artifact has an invalid schema") from exc
    if (
        sha256_json(raw_payload) != receipt.summary_artifact_hash
        or byte_count != receipt.summary_artifact_byte_count
    ):
        raise OperationStateError("experiment summary artifact failed integrity validation")
    _validate_summary_identity(operation, receipt, summary)
    return summary, byte_count


def _validate_summary_identity(
    operation: OperationRecord,
    receipt: ExperimentExecutionReceipt,
    artifact: EdgeAuditSummaryArtifact,
) -> None:
    request = operation.request
    catalog_id = _required_string(request, "catalog_id", maximum=256)
    experiment_id = _required_string(request, "experiment_id", maximum=100)
    config_fingerprint = _required_sha256(request, "config_fingerprint")
    authorization_fingerprint = _required_sha256(request, "authorization_fingerprint")
    preflight_hash = _required_sha256(request, "preflight_hash")
    market_count = _required_int(request, "market_count", minimum=1, maximum=10_000)
    tickers = _required_string_list(request, "tickers", expected_count=market_count)
    authorized = artifact.authorized_preflight
    availability = authorized.market_availability
    min_valid_markets = authorized.experiment.min_valid_markets
    if min_valid_markets is None:
        raise OperationStateError("experiment summary artifact has no authorized cohort threshold")
    expected_summary = build_experiment_summary(
        experiment_id=experiment_id,
        output_path=None,
        records=artifact.records,
        failures=artifact.failures,
        min_valid_markets=min_valid_markets,
    )
    try:
        validate_observed_usage(
            preflight=authorized,
            observed=artifact.observed_usage,
        )
    except ExperimentProviderContractError as exc:
        raise OperationStateError(
            "experiment summary artifact exceeds its authorized provider ceiling"
        ) from exc
    if (
        receipt.catalog_id != catalog_id
        or receipt.experiment_id != experiment_id
        or receipt.config_fingerprint != config_fingerprint
        or receipt.authorization_fingerprint != authorization_fingerprint
        or receipt.requested_markets != market_count
        or receipt.completed_markets != len(artifact.records)
        or receipt.failed_markets != len(artifact.failures)
        or receipt.completed_markets + receipt.failed_markets != market_count
        or receipt.cohort_complete != artifact.summary.cohort_complete
        or artifact.catalog_id != catalog_id
        or artifact.config_fingerprint != config_fingerprint
        or artifact.summary.experiment_id != experiment_id
        or artifact.summary != expected_summary
        or artifact.summary.valid_records != receipt.completed_markets
        or artifact.summary.failures != artifact.failures
        or artifact.observed_usage != receipt.observed_usage
        or artifact.basket != authorized.markets
        or tuple(market.ticker for market in artifact.basket) != tickers
        or not authorized.ready
        or authorized.authorization_fingerprint != authorization_fingerprint
        or authorized.experiment.experiment_id != experiment_id
        or authorized.experiment.config_fingerprint != config_fingerprint
        or tuple(market.ticker for market in authorized.markets) != tickers
        or tuple(market.ticker for market in availability) != tickers
        or not all(market.available for market in availability)
        or request.get("provider") != authorized.provider
        or request.get("model") != authorized.model
        or request.get("thinking_level") != authorized.thinking_level
        or request.get("agent_count") != authorized.agent_count
        or request.get("agent_roster_fingerprint") != authorized.agent_roster_fingerprint
        or request.get("runtime_config_fingerprint") != authorized.runtime_config_fingerprint
        or request.get("market_contract_fingerprints")
        != list(_preflight_contract_fingerprints(authorized))
        or request.get("max_retries") != _preflight_max_retries(authorized)
        or request.get("gemini_calls_per_market") != authorized.gemini_calls_per_market
        or request.get("gemini_call_ceiling") != authorized.gemini_call_ceiling
        or request.get("gemini_provider_request_ceiling")
        != authorized.gemini_provider_request_ceiling
        or request.get("firecrawl_search_request_ceiling")
        != authorized.firecrawl_search_request_ceiling
        or request.get("firecrawl_scrape_request_ceiling")
        != authorized.firecrawl_scrape_request_ceiling
        or request.get("firecrawl_credit_ceiling") != authorized.firecrawl_credit_ceiling
        or request.get("live_cost_confirmation") != authorized.confirmation_text
        or sha256_json(authorized.model_dump(mode="json")) != preflight_hash
        or any(
            record.experiment_id != experiment_id
            or record.requested_ticker not in tickers
            or record.market_ticker != record.requested_ticker
            or record.run_id != experiment_run_id(operation.operation_id, record.requested_ticker)
            for record in artifact.records
        )
        or any(
            failure.requested_ticker not in tickers
            or failure.resolved_ticker not in {None, failure.requested_ticker}
            for failure in artifact.failures
        )
        or not _has_exact_market_partition(tickers, artifact)
    ):
        raise OperationStateError(
            "experiment summary artifact disagrees with its submitted request"
        )


def _validate_completed_run_provenance(
    operation: OperationRecord,
    artifact: EdgeAuditSummaryArtifact,
    completed_runs: tuple[EdgeAuditCompletedMarket, ...],
) -> None:
    authorized_markets = {market.ticker: market for market in artifact.authorized_preflight.markets}
    experiment_id = artifact.summary.experiment_id
    for completed in completed_runs:
        ticker = completed.requested.ticker
        expected_record = record_from_result(
            experiment_id=experiment_id,
            requested_ticker=ticker,
            run_id=completed.execution.run_id,
            result=completed.execution.result,
            label=completed.requested.label,
            domain=completed.requested.domain,
            created_at=completed.execution.created_at,
        )
        if (
            authorized_markets.get(ticker) != completed.requested
            or completed.resolved_ticker != ticker
            or completed.execution.run_id != experiment_run_id(operation.operation_id, ticker)
            or completed.execution.result.execution_mode is not RunExecutionMode.EXPERIMENT
            or completed.execution.result.question.market_ticker != ticker
            or completed.record != expected_record
        ):
            raise OperationStateError(
                "experiment completed run disagrees with its persisted forecast trace"
            )


def _has_exact_market_partition(
    tickers: tuple[str, ...],
    artifact: EdgeAuditSummaryArtifact,
) -> bool:
    observed = tuple(record.requested_ticker for record in artifact.records) + tuple(
        failure.requested_ticker for failure in artifact.failures
    )
    return (
        len(set(tickers)) == len(tickers)
        and len(observed) == len(tickers)
        and set(observed) == set(tickers)
    )


def _receipt_payload(result: ExperimentExecutionResult) -> dict[str, JsonValue]:
    return cast(
        dict[str, JsonValue],
        result.receipt.model_dump(mode="json"),
    )


def _validate_cost_boundary(request: Mapping[str, JsonValue]) -> None:
    if (
        request.get("uses_live_gemini") is not True
        or request.get("uses_firecrawl") is not True
        or request.get("uses_network") is not True
        or request.get("live_cost_confirmed") is not True
    ):
        raise OperationStateError(
            "experiment operation request does not preserve its live-cost boundary"
        )
    _required_string(request, "live_cost_confirmation", maximum=1000)
    _required_int(
        request,
        "confirmation_generation",
        minimum=1,
        maximum=1_000_000,
    )
    expected_authorization = _required_sha256(
        request,
        "authorization_fingerprint",
    )
    if _request_authorization_fingerprint(request) != expected_authorization:
        raise OperationStateError(
            "experiment operation request has inconsistent cost authorization"
        )


def _request_authorization_fingerprint(
    request: Mapping[str, JsonValue],
) -> str:
    market_count = _required_int(request, "market_count", minimum=1, maximum=10_000)
    tickers = _required_string_list(
        request,
        "tickers",
        expected_count=market_count,
    )
    payload: dict[str, JsonValue] = {
        "catalog_id": _required_string(request, "catalog_id", maximum=256),
        "config_fingerprint": _required_sha256(request, "config_fingerprint"),
        "tickers": list(tickers),
        "provider": _required_string(request, "provider", maximum=64),
        "model": _required_string(request, "model", maximum=128),
        "thinking_level": _required_string(request, "thinking_level", maximum=32),
        "agent_count": _required_int(
            request,
            "agent_count",
            minimum=1,
            maximum=10_000,
        ),
        "agent_roster_fingerprint": _required_sha256(
            request,
            "agent_roster_fingerprint",
        ),
        "runtime_config_fingerprint": _required_sha256(
            request,
            "runtime_config_fingerprint",
        ),
        "market_contract_fingerprints": list(
            _required_sha256_list(
                request,
                "market_contract_fingerprints",
                expected_count=market_count,
            )
        ),
        "max_retries": _required_int(
            request,
            "max_retries",
            minimum=0,
            maximum=100,
        ),
        "gemini_calls_per_market": _required_int(
            request,
            "gemini_calls_per_market",
            minimum=1,
            maximum=100_000,
        ),
        "gemini_call_ceiling": _required_int(
            request,
            "gemini_call_ceiling",
            minimum=1,
            maximum=1_000_000_000,
        ),
        "gemini_provider_request_ceiling": _required_int(
            request,
            "gemini_provider_request_ceiling",
            minimum=1,
            maximum=1_000_000_000,
        ),
        "firecrawl_search_request_ceiling": _required_int(
            request,
            "firecrawl_search_request_ceiling",
            minimum=0,
            maximum=1_000_000_000,
        ),
        "firecrawl_scrape_request_ceiling": _required_int(
            request,
            "firecrawl_scrape_request_ceiling",
            minimum=0,
            maximum=1_000_000_000,
        ),
        "firecrawl_credit_ceiling": _required_int(
            request,
            "firecrawl_credit_ceiling",
            minimum=0,
            maximum=1_000_000_000,
        ),
    }
    return sha256_json(payload)


def _preflight_max_retries(preflight: ExperimentPreflight) -> int:
    calls = preflight.gemini_call_ceiling
    requests = preflight.gemini_provider_request_ceiling
    if calls <= 0 or requests < calls or requests % calls != 0:
        raise OperationStateError("experiment preflight has inconsistent Gemini request ceilings")
    return requests // calls - 1


def _preflight_contract_fingerprints(
    preflight: ExperimentPreflight,
) -> tuple[str, ...]:
    expected_tickers = tuple(market.ticker for market in preflight.markets)
    availability_tickers = tuple(market.ticker for market in preflight.market_availability)
    fingerprints = tuple(market.contract_fingerprint for market in preflight.market_availability)
    if expected_tickers != availability_tickers or any(
        fingerprint is None for fingerprint in fingerprints
    ):
        raise OperationStateError(
            "experiment preflight has inconsistent market contract authorization"
        )
    return cast(tuple[str, ...], fingerprints)


def _retry_source(
    repository: OperationRepository,
    operation_id: str,
    idempotency_key: str,
) -> OperationRecord:
    source = repository.get(operation_id)
    if source is None:
        raise OperationStateError(f"unknown operation: {operation_id}")
    if source.kind is not OperationKind.EXPERIMENT:
        raise OperationStateError(f"operation {operation_id!r} is not an experiment operation")
    if not source.status.is_terminal:
        raise OperationStateError(
            f"operation {operation_id!r} must be terminal before it can be retried"
        )
    if idempotency_key == source.idempotency_key:
        raise OperationStateError("a retry requires a fresh idempotency key")
    return source


def _verify_existing_launch(
    existing: OperationRecord,
    *,
    catalog_id: str,
    config_fingerprint: str,
    authorization_fingerprint: str,
    preflight_hash: str,
) -> OperationRecord:
    if (
        existing.kind is not OperationKind.EXPERIMENT
        or existing.request.get("catalog_id") != catalog_id
        or existing.request.get("config_fingerprint") != config_fingerprint
        or existing.request.get("authorization_fingerprint") != authorization_fingerprint
        or existing.request.get("preflight_hash") != preflight_hash
        or existing.request.get("live_cost_confirmed") is not True
        or existing.request.get("confirmation_generation") != 1
    ):
        raise OperationStateError(
            f"idempotency key {existing.idempotency_key!r} was already used for "
            "a different operation"
        )
    return existing


def _verify_existing_retry(
    existing: OperationRecord,
    *,
    source: OperationRecord,
    config_fingerprint: str,
    authorization_fingerprint: str,
    preflight_hash: str,
) -> OperationRecord:
    if (
        existing.kind is not OperationKind.EXPERIMENT
        or existing.retry_of_operation_id != source.operation_id
        or existing.request.get("config_fingerprint") != config_fingerprint
        or existing.request.get("authorization_fingerprint") != authorization_fingerprint
        or existing.request.get("preflight_hash") != preflight_hash
        or existing.request.get("live_cost_confirmed") is not True
    ):
        raise OperationStateError(
            f"idempotency key {existing.idempotency_key!r} was already used for "
            "a different operation"
        )
    return existing


def _require_idle(repository: OperationRepository) -> None:
    if repository.list_active_operations(limit=1):
        raise OperationBusyError(
            "Oracle is already running work. Wait for it to finish or cancel it."
        )


def _required_string(
    payload: Mapping[str, JsonValue],
    key: str,
    *,
    maximum: int,
) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value or len(value) > maximum:
        raise OperationStateError(f"operation request has an invalid {key}")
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


def _required_string_list(
    payload: Mapping[str, JsonValue],
    key: str,
    *,
    expected_count: int,
) -> tuple[str, ...]:
    value = payload.get(key)
    if (
        not isinstance(value, list)
        or len(value) != expected_count
        or any(not isinstance(item, str) or not item for item in value)
    ):
        raise OperationStateError(f"operation request has an invalid {key}")
    return tuple(cast(list[str], value))


def _required_sha256_list(
    payload: Mapping[str, JsonValue],
    key: str,
    *,
    expected_count: int,
) -> tuple[str, ...]:
    values = _required_string_list(
        payload,
        key,
        expected_count=expected_count,
    )
    for value in values:
        _require_sha256(value, label=f"operation request {key}")
    return values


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
