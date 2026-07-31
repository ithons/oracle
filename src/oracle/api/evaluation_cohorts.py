from __future__ import annotations

from collections.abc import Callable

from fastapi import APIRouter, HTTPException, Query
from pydantic import Field
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import ForecastPhase, OracleModel
from oracle.evaluation.schemas import EvaluationCohortSummary, EvaluationTargetKind
from oracle.evaluation.service import MAX_CALIBRATION_BUCKETS, summarize_evaluation_cohorts
from oracle.persistence.repositories import EvaluationConflictError, EvaluationRepository
from oracle.persistence.session import session_scope

MAX_COHORT_SUMMARIES_PER_PAGE = 500
MAX_COHORT_SUMMARY_OFFSET = 1_000_000


class EvaluationCohortListPayload(OracleModel):
    summaries: tuple[EvaluationCohortSummary, ...]
    total: int = Field(ge=0)
    limit: int = Field(ge=1, le=MAX_COHORT_SUMMARIES_PER_PAGE)
    offset: int = Field(ge=0, le=MAX_COHORT_SUMMARY_OFFSET)
    bucket_count: int = Field(ge=1, le=MAX_CALIBRATION_BUCKETS)


class EvaluationCohortService:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def list_summaries(
        self,
        *,
        cohort_id: str | None = None,
        target_kind: EvaluationTargetKind | None = None,
        agent_id: str | None = None,
        phase: ForecastPhase | None = None,
        domain: str | None = None,
        bucket_count: int = 10,
        limit: int = 100,
        offset: int = 0,
    ) -> EvaluationCohortListPayload:
        with session_scope(self._session_factory) as session:
            records = EvaluationRepository(session).list_evaluation_records()
        summaries = summarize_evaluation_cohorts(records, bucket_count=bucket_count)
        normalized_agent_id = agent_id.strip() if agent_id is not None else None
        normalized_domain = domain.strip().casefold() if domain is not None else None
        filtered = tuple(
            summary
            for summary in summaries
            if (cohort_id is None or summary.cohort_id == cohort_id)
            and (target_kind is None or summary.target_kind is target_kind)
            and (normalized_agent_id is None or summary.agent_id == normalized_agent_id)
            and (phase is None or summary.phase is phase)
            and (normalized_domain is None or summary.cohort.domain == normalized_domain)
        )
        return EvaluationCohortListPayload(
            summaries=filtered[offset : offset + limit],
            total=len(filtered),
            limit=limit,
            offset=offset,
            bucket_count=bucket_count,
        )


def create_evaluation_cohort_router(
    session_factory_provider: Callable[[], sessionmaker[Session]],
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/evaluations", tags=["evaluations"])

    @router.get("/cohorts")
    async def list_evaluation_cohorts(
        cohort_id: str | None = Query(
            default=None,
            min_length=64,
            max_length=64,
            pattern=r"^[0-9a-f]{64}$",
        ),
        target_kind: EvaluationTargetKind | None = None,
        agent_id: str | None = Query(default=None, min_length=1, max_length=128),
        phase: ForecastPhase | None = None,
        domain: str | None = Query(default=None, min_length=1, max_length=128),
        bucket_count: int = Query(default=10, ge=1, le=MAX_CALIBRATION_BUCKETS),
        limit: int = Query(default=100, ge=1, le=MAX_COHORT_SUMMARIES_PER_PAGE),
        offset: int = Query(default=0, ge=0, le=MAX_COHORT_SUMMARY_OFFSET),
    ) -> EvaluationCohortListPayload:
        try:
            return EvaluationCohortService(session_factory_provider()).list_summaries(
                cohort_id=cohort_id,
                target_kind=target_kind,
                agent_id=agent_id,
                phase=phase,
                domain=domain,
                bucket_count=bucket_count,
                limit=limit,
                offset=offset,
            )
        except (EvaluationConflictError, ValueError) as exc:
            raise HTTPException(
                status_code=409,
                detail="Stored evaluation records violate cohort summary invariants.",
            ) from exc

    return router
