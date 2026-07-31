from __future__ import annotations

from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from oracle.evaluation.debt import (
    EVALUATION_DEBT_VIEW_LIMIT,
    EvaluationCoverageStatus,
    EvaluationDebtIntegrityError,
    EvaluationDebtReport,
    EvaluationDebtViewTooLargeError,
    read_evaluation_debt,
)
from oracle.persistence.repositories import (
    EvaluationConflictError,
    EvaluationProvenanceError,
    OperationStateError,
)

MAX_MARKET_TICKER_LENGTH = 128


def create_evaluation_debt_router(
    session_factory_provider: Callable[[], sessionmaker[Session]],
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/evaluations", tags=["evaluations"])

    @router.get("/debt")
    def evaluation_debt(
        status: Annotated[
            list[EvaluationCoverageStatus] | None,
            Query(),
        ] = None,
        market: Annotated[str | None, Query()] = None,
        retryable: bool | None = None,
        limit: Annotated[
            int,
            Query(
                ge=EVALUATION_DEBT_VIEW_LIMIT,
                le=EVALUATION_DEBT_VIEW_LIMIT,
            ),
        ] = EVALUATION_DEBT_VIEW_LIMIT,
        offset: Annotated[int, Query(ge=0, le=0)] = 0,
    ) -> EvaluationDebtReport:
        normalized_market = _market_filter(market)
        try:
            report = read_evaluation_debt(
                session_factory_provider(),
                statuses=tuple(status) if status else None,
                market=normalized_market,
                retryable=retryable,
                limit=limit,
                offset=offset,
            )
        except EvaluationDebtViewTooLargeError as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    "More than 500 runs match this evaluation view. "
                    "Narrow the status, market, or retryable filters."
                ),
            ) from exc
        except (
            EvaluationConflictError,
            EvaluationDebtIntegrityError,
            EvaluationProvenanceError,
            OperationStateError,
            ValueError,
        ) as exc:
            raise HTTPException(
                status_code=409,
                detail="Stored evaluation history failed debt integrity validation.",
            ) from exc
        except SQLAlchemyError as exc:
            raise HTTPException(
                status_code=503,
                detail="Evaluation debt records are unavailable.",
            ) from exc
        return report

    return router


def _market_filter(market: str | None) -> str | None:
    if market is None:
        return None
    normalized = market.strip()
    if not 1 <= len(normalized) <= MAX_MARKET_TICKER_LENGTH:
        raise HTTPException(
            status_code=422,
            detail="market must contain from 1 through 128 characters",
        )
    return normalized
