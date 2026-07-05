from __future__ import annotations

from oracle.core.hashing import sha256_text
from oracle.core.types import ForecastPhase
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

    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        return tuple(self._tool_results)

    async def gather_documents(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        self._tool_results = []
        if self._tool_executor is None:
            return self._bootstrap_or_raise(plan)

        documents: list[SourceDocument] = []
        for task in plan.tasks:
            specs = self._tool_executor.available_for_domains(
                task.tool_domains,
                ForecastPhase.BLIND,
            )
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
                documents.extend(
                    document.model_copy(
                        update={
                            "metadata": {
                                **document.metadata,
                                "tool_cache_key": result.cache_key,
                                "tool_cache_hit": result.cached,
                            }
                        }
                    )
                    for document in result.payload.documents
                )
        if documents:
            return tuple(documents)
        return self._bootstrap_or_raise(plan)

    def _bootstrap_or_raise(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        if self._allow_bootstrap_fallback:
            return bootstrap_documents(plan)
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
