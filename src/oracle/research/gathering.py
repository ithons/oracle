from __future__ import annotations

from oracle.core.hashing import sha256_text
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase
from oracle.evidence.schemas import (
    ResearchCoverage,
    ResearchTaskCoverage,
    ResearchTaskStatus,
)
from oracle.market.quarantine import assert_price_blind
from oracle.research.schemas import ResearchPlan
from oracle.research.source_cache import SourceDocument
from oracle.tools.executor import ToolExecutor
from oracle.tools.schemas import ToolExecutionResult, ToolRequest


class ResearchGatheringError(RuntimeError):
    pass


class ResearchDocumentGatherer:
    def __init__(
        self,
        tool_executor: ToolExecutor | None = None,
        *,
        allow_bootstrap_fallback: bool = True,
    ) -> None:
        self._tool_executor = tool_executor
        self._allow_bootstrap_fallback = allow_bootstrap_fallback
        self._tool_results: list[ToolExecutionResult] = []
        self._coverage: ResearchCoverage | None = None

    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        return tuple(self._tool_results)

    @property
    def coverage(self) -> ResearchCoverage:
        if self._coverage is None:
            raise ResearchGatheringError("research coverage is unavailable before gathering")
        return self._coverage

    async def gather_documents(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        self._tool_results = []
        self._coverage = None
        if self._tool_executor is None:
            return self._bootstrap_or_raise(plan)

        documents: list[SourceDocument] = []
        task_coverage: list[ResearchTaskCoverage] = []
        for task in plan.tasks:
            specs = self._tool_executor.available_for_domains(
                task.tool_domains,
                ForecastPhase.BLIND,
            )
            attempted_tool_ids = tuple(spec.tool_id for spec in specs)
            successful_tool_ids: list[str] = []
            task_documents: list[SourceDocument] = []
            errors: list[str] = []
            bootstrap_used = False
            if not specs:
                errors.append("no registered blind-safe tools matched this task")
            for spec in specs:
                result = await self._tool_executor.execute(
                    ToolRequest(
                        request_id=_tool_request_id(task.task_id, spec.tool_id),
                        tool_id=spec.tool_id,
                        phase=ForecastPhase.BLIND,
                        query=task.question,
                        task_id=task.task_id,
                        dedup_key=task.dedup_key,
                        freshness_required=task.freshness_required,
                        parameters={
                            "market_ticker": plan.market_ticker,
                            "priority": task.priority.value,
                        },
                    )
                )
                self._tool_results.append(result)
                if not result.succeeded or not result.payload.documents:
                    errors.append(_tool_failure_summary(result))
                    continue
                successful_tool_ids.append(spec.tool_id)
                result_is_bootstrap = result.payload.raw_output.get("mode") == "bootstrap"
                bootstrap_used = bootstrap_used or result_is_bootstrap
                fetched_at = result.cache_created_at or utc_now()
                for document in result.payload.documents:
                    task_documents.append(
                        document.model_copy(
                            update={
                                "fetched_at": document.fetched_at or fetched_at,
                                "metadata": {
                                    **document.metadata,
                                    "task_id": task.task_id,
                                    "dedup_key": task.dedup_key,
                                    "tool_id": spec.tool_id,
                                    "tool_cache_key": result.cache_key,
                                    "tool_cache_hit": result.cached,
                                    "tool_cache_created_at": (
                                        result.cache_created_at.isoformat()
                                        if result.cache_created_at is not None
                                        else None
                                    ),
                                    "tool_cache_expires_at": (
                                        result.cache_expires_at.isoformat()
                                        if result.cache_expires_at is not None
                                        else None
                                    ),
                                },
                            }
                        )
                    )
            documents.extend(task_documents)
            task_coverage.append(
                ResearchTaskCoverage(
                    task_id=task.task_id,
                    status=(
                        ResearchTaskStatus.DEGRADED
                        if task_documents and (bootstrap_used or errors)
                        else ResearchTaskStatus.COMPLETED
                        if task_documents
                        else ResearchTaskStatus.FAILED
                    ),
                    attempted_tool_ids=attempted_tool_ids,
                    successful_tool_ids=tuple(successful_tool_ids),
                    document_count=len(task_documents),
                    errors=tuple(errors),
                    bootstrap_used=bootstrap_used,
                )
            )
        self._coverage = _coverage(tuple(task_coverage))
        if documents:
            assert_price_blind(documents)
            return tuple(documents)
        return self._bootstrap_or_raise(plan)

    def _bootstrap_or_raise(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        if self._allow_bootstrap_fallback:
            fetched_at = utc_now()
            documents = tuple(
                document.model_copy(update={"fetched_at": fetched_at})
                for document in bootstrap_documents(plan)
            )
            prior_by_task = (
                {task.task_id: task for task in self._coverage.tasks}
                if self._coverage is not None
                else {}
            )
            self._coverage = _coverage(
                tuple(
                    _bootstrap_task_coverage(
                        task.task_id,
                        prior_by_task.get(task.task_id),
                    )
                    for task in plan.tasks
                )
            )
            assert_price_blind(documents)
            return documents
        if self._coverage is None:
            self._coverage = _coverage(
                tuple(
                    ResearchTaskCoverage(
                        task_id=task.task_id,
                        status=ResearchTaskStatus.FAILED,
                        document_count=0,
                        errors=("no research tool executor is configured",),
                    )
                    for task in plan.tasks
                )
            )
        failures = tuple(
            result
            for result in self._tool_results
            if not result.succeeded or not result.payload.documents
        )
        failure_summary = "; ".join(
            _tool_failure_summary(result) for result in failures[:8]
        )
        raise ResearchGatheringError(
            "live research produced no source documents"
            + (f": {failure_summary}" if failure_summary else "")
        )


def bootstrap_documents(plan: ResearchPlan) -> tuple[SourceDocument, ...]:
    return tuple(
        SourceDocument(
            uri=f"local://research/{plan.market_ticker}/{task.dedup_key}",
            title=f"Bootstrap research for {task.dedup_key}",
            publisher="oracle",
            content=f"Research task pending live tool integration: {task.question}",
            credibility=0.45,
            metadata={"task_id": task.task_id, "dedup_key": task.dedup_key},
        )
        for task in plan.tasks
    )


def _tool_request_id(task_id: str, tool_id: str) -> str:
    return f"toolreq_{sha256_text(f'{task_id}:{tool_id}')[:24]}"


def _tool_failure_summary(result: ToolExecutionResult) -> str:
    if result.error is not None:
        return f"{result.request.tool_id} failed with {result.error}"
    return f"{result.request.tool_id} returned no documents"


def _coverage(tasks: tuple[ResearchTaskCoverage, ...]) -> ResearchCoverage:
    return ResearchCoverage(
        tasks=tasks,
        degraded=any(task.status is not ResearchTaskStatus.COMPLETED for task in tasks),
    )


def _bootstrap_task_coverage(
    task_id: str,
    prior: ResearchTaskCoverage | None,
) -> ResearchTaskCoverage:
    return ResearchTaskCoverage(
        task_id=task_id,
        status=ResearchTaskStatus.DEGRADED,
        attempted_tool_ids=prior.attempted_tool_ids if prior is not None else (),
        successful_tool_ids=(),
        document_count=1,
        errors=(
            prior.errors
            if prior is not None
            else ("no research tool executor is configured",)
        ),
        bootstrap_used=True,
    )
