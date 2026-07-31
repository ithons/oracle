from __future__ import annotations

from oracle.core.hashing import sha256_text
from oracle.core.time import utc_now
from oracle.evidence.schemas import (
    EvidenceClaim,
    EvidenceGraph,
    EvidenceStance,
    ResearchCoverage,
)
from oracle.market.quarantine import assert_price_blind
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.research.source_cache import CachedSourceDocument
from oracle.research.verification import verify_supporting_excerpt


class DeterministicEvidenceExtractor:
    def extract(
        self,
        *,
        plan: ResearchPlan,
        documents: tuple[CachedSourceDocument, ...],
        coverage: ResearchCoverage | None = None,
    ) -> EvidenceGraph:
        assert_price_blind({"plan": plan, "documents": documents})
        claims: list[EvidenceClaim] = []
        for task in plan.tasks:
            for cached in _documents_for_task(task, documents):
                claim_text = _claim_text(task, cached)
                supporting_excerpt = _first_content_line(cached.document.content)
                verification = verify_supporting_excerpt(
                    source_id=cached.source.source_id,
                    fetch_id=cached.fetch.fetch_id,
                    supporting_excerpt=supporting_excerpt,
                    documents=documents,
                )
                claims.append(
                    EvidenceClaim(
                        claim_id=_claim_id(task.task_id, cached.fetch.fetch_id, claim_text),
                        text=claim_text,
                        source_id=verification.source_id,
                        fetch_id=verification.fetch_id,
                        supporting_excerpt=supporting_excerpt,
                        excerpt_verified=verification.verified,
                        provenance_issue=verification.provenance_issue,
                        stance=_stance_for_task(task),
                        confidence=min(0.85, max(0.2, cached.source.credibility * 0.8)),
                        credibility=cached.source.credibility,
                        recency=0.65 if task.freshness_required else 0.45,
                        importance=_importance(task.priority),
                        supports=(task.task_id,),
                        extracted_at=utc_now(),
                    )
                )
        graph = EvidenceGraph(
            claims=tuple(claims),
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


def _documents_for_task(
    task: ResearchTask,
    documents: tuple[CachedSourceDocument, ...],
) -> tuple[CachedSourceDocument, ...]:
    matching = tuple(
        document
        for document in documents
        if document.document.metadata.get("task_id") == task.task_id
        or document.document.metadata.get("dedup_key") == task.dedup_key
    )
    return matching or documents


def _claim_text(task: ResearchTask, document: CachedSourceDocument) -> str:
    line = _first_content_line(document.document.content)
    if line:
        return line
    return f"No extractable text found for research task: {task.question}"


def _first_content_line(content: str) -> str:
    for raw_line in content.splitlines():
        line = raw_line.strip()
        if line:
            return line[:500]
    return ""


def _stance_for_task(task: ResearchTask) -> EvidenceStance:
    dedup_key = task.dedup_key.lower()
    if "counter" in dedup_key:
        return EvidenceStance.CONTRADICTS
    if "base_rate" in dedup_key or "current_state" in dedup_key:
        return EvidenceStance.MIXED
    return EvidenceStance.BACKGROUND


def _importance(priority: SourcePriority) -> float:
    if priority is SourcePriority.PRIMARY:
        return 0.8
    if priority is SourcePriority.SECONDARY:
        return 0.6
    return 0.4


def _claim_id(task_id: str, fetch_id: str, text: str) -> str:
    return f"claim_{sha256_text(f'{task_id}:{fetch_id}:{text}')[:24]}"
