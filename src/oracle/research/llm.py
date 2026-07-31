from __future__ import annotations

from pydantic import BaseModel

from oracle.core.hashing import sha256_text
from oracle.core.time import utc_now
from oracle.evidence.schemas import EvidenceClaim, EvidenceGraph, ResearchCoverage
from oracle.llm.prompts import PromptRegistry
from oracle.llm.provider import StructuredLLMClient
from oracle.market.quarantine import assert_price_blind
from oracle.market.schemas import ForecastQuestion
from oracle.research.drafts import (
    EvidenceClaimDraft,
    EvidenceGraphDraft,
    ResearchPlanDraft,
    ResearchTaskDraft,
)
from oracle.research.gathering import ResearchDocumentGatherer
from oracle.research.planner import contextualized_research_question, expand_tool_domains_for_text
from oracle.research.schemas import ResearchPlan, ResearchTask
from oracle.research.source_cache import CachedSourceDocument, SourceCache
from oracle.research.verification import verify_supporting_excerpt
from oracle.tools.executor import ToolExecutor
from oracle.tools.schemas import ToolExecutionResult


class StructuredLLMResearchPlanner:
    def __init__(
        self,
        *,
        client: StructuredLLMClient,
        prompts: PromptRegistry,
    ) -> None:
        self._client = client
        self._prompts = prompts

    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        assert_price_blind(question)
        rendered = self._prompts.get("research_plan").render(
            {
                "current_date": _current_date(),
                "question_json": _json(question),
            }
        )
        draft = await self._client.complete_schema(
            prompt_name=rendered.name,
            prompt_version=rendered.version,
            messages=rendered.messages,
            response_model=ResearchPlanDraft,
            metadata={
                "market_ticker": question.market_ticker,
                "input_hash": rendered.input_hash,
            },
        )
        plan = ResearchPlan(
            market_ticker=question.market_ticker,
            tasks=tuple(_task_from_draft(question, task) for task in draft.tasks),
            notes=draft.notes,
        )
        assert_price_blind(plan)
        return plan


class StructuredLLMResearchEngine:
    def __init__(
        self,
        *,
        client: StructuredLLMClient,
        prompts: PromptRegistry,
        source_cache: SourceCache,
        tool_executor: ToolExecutor | None = None,
        allow_bootstrap_fallback: bool = True,
    ) -> None:
        self._planner = StructuredLLMResearchPlanner(client=client, prompts=prompts)
        self._extractor = StructuredLLMEvidenceExtractor(client=client, prompts=prompts)
        self._source_cache = source_cache
        self._gatherer = ResearchDocumentGatherer(
            tool_executor,
            allow_bootstrap_fallback=allow_bootstrap_fallback,
        )

    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        return self._gatherer.tool_results

    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        return await self._planner.plan(question)

    async def gather(self, plan: ResearchPlan) -> EvidenceGraph:
        assert_price_blind(plan)
        documents = await self._gatherer.gather_documents(plan)
        cached_documents = self._source_cache.put_many(documents)
        return await self._extractor.extract(
            plan=plan,
            documents=cached_documents,
            coverage=self._gatherer.coverage,
        )


class StructuredLLMEvidenceExtractor:
    def __init__(
        self,
        *,
        client: StructuredLLMClient,
        prompts: PromptRegistry,
    ) -> None:
        self._client = client
        self._prompts = prompts

    async def extract(
        self,
        *,
        plan: ResearchPlan,
        documents: tuple[CachedSourceDocument, ...],
        coverage: ResearchCoverage | None = None,
    ) -> EvidenceGraph:
        assert_price_blind(
            {
                "plan": plan,
                "documents": documents,
            }
        )
        rendered = self._prompts.get("evidence_extract").render(
            {
                "current_date": _current_date(),
                "plan_json": _json(plan),
                "documents_json": _json_tuple(
                    tuple(document.document for document in documents)
                ),
                "sources_json": _json_tuple(tuple(document.source for document in documents)),
                "fetches_json": _json_tuple(tuple(document.fetch for document in documents)),
            }
        )
        draft = await self._client.complete_schema(
            prompt_name=rendered.name,
            prompt_version=rendered.version,
            messages=rendered.messages,
            response_model=EvidenceGraphDraft,
            metadata={
                "market_ticker": plan.market_ticker,
                "input_hash": rendered.input_hash,
            },
        )
        known_source_ids = {document.source.source_id for document in documents}
        claims = tuple(
            claim
            for claim_draft in draft.claims
            if (
                claim := _verified_claim_from_draft(
                    claim_draft,
                    documents=documents,
                    known_source_ids=known_source_ids,
                )
            )
            is not None
        )
        graph = EvidenceGraph(
            claims=claims,
            sources=tuple(
                {document.source.source_id: document.source for document in documents}.values()
            ),
            fetches=tuple(
                {document.fetch.fetch_id: document.fetch for document in documents}.values()
            ),
            research_coverage=coverage,
        )
        assert_price_blind(graph)
        return graph


def _task_from_draft(question: ForecastQuestion, draft: ResearchTaskDraft) -> ResearchTask:
    key = draft.key.strip().lower().replace(" ", "_")
    dedup_key = f"{question.market_ticker}:{key}"
    task_question = contextualized_research_question(draft.question, question)
    return ResearchTask(
        task_id=sha256_text(dedup_key)[:16],
        question=task_question,
        priority=draft.priority,
        tool_domains=expand_tool_domains_for_text(draft.tool_domains, task_question),
        freshness_required=draft.freshness_required,
        dedup_key=dedup_key,
    )


def _claim_id(source_id: str, fetch_id: str | None, text: str) -> str:
    fetch_part = fetch_id or ""
    return f"claim_{sha256_text(f'{source_id}:{fetch_part}:{text}')[:24]}"


def _verified_claim_from_draft(
    draft: EvidenceClaimDraft,
    *,
    documents: tuple[CachedSourceDocument, ...],
    known_source_ids: set[str],
) -> EvidenceClaim | None:
    verification = verify_supporting_excerpt(
        source_id=draft.source_id,
        fetch_id=draft.fetch_id,
        supporting_excerpt=draft.supporting_excerpt,
        documents=documents,
    )
    if verification.source_id not in known_source_ids:
        return None
    return EvidenceClaim(
        claim_id=_claim_id(verification.source_id, verification.fetch_id, draft.text),
        text=draft.text,
        source_id=verification.source_id,
        fetch_id=verification.fetch_id,
        supporting_excerpt=draft.supporting_excerpt,
        excerpt_verified=verification.verified,
        provenance_issue=verification.provenance_issue,
        stance=draft.stance,
        confidence=draft.confidence,
        credibility=draft.credibility,
        recency=draft.recency,
        importance=draft.importance,
        supports=draft.supports,
        contradicts=draft.contradicts,
        extracted_at=utc_now(),
    )


def _json(model: BaseModel) -> str:
    return model.model_dump_json(indent=2)


def _current_date() -> str:
    return utc_now().date().isoformat()


def _json_tuple(models: tuple[BaseModel, ...]) -> str:
    return "[" + ",".join(model.model_dump_json() for model in models) + "]"
