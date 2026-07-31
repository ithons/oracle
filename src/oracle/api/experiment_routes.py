from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Protocol

from fastapi import APIRouter, HTTPException
from fastapi import Path as ApiPath
from pydantic import ValidationError

from oracle.api.experiment_operations import (
    ExperimentCatalogPayload,
    ExperimentOperationNotFoundError,
    ExperimentPreflightPayload,
    ExperimentPreflightRequest,
    ExperimentStartRequest,
    ExperimentSummaryPayload,
    ExperimentSummaryUnavailableError,
    VerifiedExperimentSummary,
)
from oracle.api.jobs import OperationManagerClosedError
from oracle.api.schemas import OperationPayload
from oracle.core.hashing import sha256_json
from oracle.core.types import OracleModel
from oracle.persistence.repositories import OperationRecord, OperationStateError
from oracle.services.execution import OperationBusyError
from oracle.services.experiments import (
    ExperimentAuthorizationChangedError,
    ExperimentBasketUnavailableError,
    ExperimentCatalogEntry,
    ExperimentCatalogError,
    ExperimentConfigChangedError,
    ExperimentPreflight,
    ExperimentProviderContractError,
)


class ExperimentStartPayload(OracleModel):
    operation: OperationPayload


class BrowserExperimentManager(Protocol):
    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        raise NotImplementedError

    async def preflight_experiment(self, catalog_id: str) -> ExperimentPreflight:
        raise NotImplementedError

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
        raise NotImplementedError

    def read_experiment_summary(
        self,
        operation_id: str,
    ) -> VerifiedExperimentSummary:
        raise NotImplementedError


def create_experiment_router(
    *,
    manager_provider: Callable[[], BrowserExperimentManager],
    repository_root: Path,
    workspace_root: Path | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/experiments", tags=["experiments"])

    @router.get("/catalog")
    async def list_experiment_catalog() -> ExperimentCatalogPayload:
        try:
            experiments = manager_provider().list_experiments()
        except ExperimentCatalogError as exc:
            raise HTTPException(
                status_code=422,
                detail=_safe_catalog_detail(exc, repository_root, workspace_root),
            ) from exc
        except ExperimentProviderContractError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ExperimentCatalogPayload(experiments=experiments)

    @router.post("/preflight")
    async def preflight_experiment(
        request: ExperimentPreflightRequest,
    ) -> ExperimentPreflightPayload:
        try:
            preflight = await manager_provider().preflight_experiment(request.catalog_id)
        except ExperimentCatalogError as exc:
            raise HTTPException(
                status_code=_catalog_error_status(exc),
                detail=_safe_catalog_detail(exc, repository_root, workspace_root),
            ) from exc
        except ExperimentProviderContractError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ExperimentPreflightPayload(
            preflight=preflight,
            preflight_hash=sha256_json(preflight.model_dump(mode="json")),
        )

    @router.post("", status_code=202)
    async def start_experiment(
        request: ExperimentStartRequest,
    ) -> ExperimentStartPayload:
        if not request.confirm_live_cost:
            raise HTTPException(
                status_code=422,
                detail="Confirm the exact live Gemini and Firecrawl cost before starting.",
            )
        try:
            operation = await manager_provider().submit_experiment(
                catalog_id=request.catalog_id,
                expected_config_fingerprint=request.config_fingerprint,
                expected_authorization_fingerprint=(request.authorization_fingerprint),
                expected_preflight_hash=request.preflight_hash,
                idempotency_key=request.idempotency_key,
                confirm_live_cost=request.confirm_live_cost,
            )
        except (ExperimentConfigChangedError, ExperimentAuthorizationChangedError) as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ExperimentBasketUnavailableError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ExperimentCatalogError as exc:
            raise HTTPException(
                status_code=_catalog_error_status(exc),
                detail=_safe_catalog_detail(exc, repository_root, workspace_root),
            ) from exc
        except ExperimentProviderContractError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationBusyError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OperationManagerClosedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        except OperationStateError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return ExperimentStartPayload(operation=OperationPayload.from_record(operation))

    @router.get("/{operation_id}/summary")
    async def get_experiment_summary(
        operation_id: Annotated[str, ApiPath(min_length=1, max_length=64)],
    ) -> ExperimentSummaryPayload:
        try:
            verified = manager_provider().read_experiment_summary(operation_id)
        except ExperimentOperationNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ExperimentSummaryUnavailableError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except (OperationStateError, ValidationError) as exc:
            raise HTTPException(
                status_code=409,
                detail=f"experiment operation {operation_id!r} has an invalid summary artifact",
            ) from exc
        return verified.payload

    return router


def _catalog_error_status(exc: ExperimentCatalogError) -> int:
    return 404 if str(exc).startswith("unknown experiment catalog ID:") else 422


def _safe_catalog_detail(
    exc: ExperimentCatalogError,
    repository_root: Path,
    workspace_root: Path | None,
) -> str:
    detail = str(exc).replace(str(repository_root.resolve()), ".")
    if workspace_root is not None:
        detail = detail.replace(str(workspace_root.resolve()), ".")
    return detail
