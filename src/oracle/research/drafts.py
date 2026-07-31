from __future__ import annotations

from pydantic import Field

from oracle.core.types import OracleModel, Probability
from oracle.evidence.schemas import EvidenceStance
from oracle.research.schemas import SourcePriority


class ResearchTaskDraft(OracleModel):
    key: str
    question: str
    priority: SourcePriority
    tool_domains: tuple[str, ...] = ()
    freshness_required: bool = True


class ResearchPlanDraft(OracleModel):
    tasks: tuple[ResearchTaskDraft, ...] = Field(min_length=1)
    notes: tuple[str, ...] = ()


class EvidenceClaimDraft(OracleModel):
    text: str
    source_id: str
    fetch_id: str
    supporting_excerpt: str = Field(min_length=1, max_length=500)
    stance: EvidenceStance
    confidence: Probability
    credibility: Probability
    recency: Probability
    importance: Probability
    supports: tuple[str, ...] = ()
    contradicts: tuple[str, ...] = ()


class EvidenceGraphDraft(OracleModel):
    claims: tuple[EvidenceClaimDraft, ...] = ()
