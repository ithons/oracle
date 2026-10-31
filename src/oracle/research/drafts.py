from __future__ import annotations

from typing import Annotated

from pydantic import BeforeValidator, Field

from oracle.core.types import OracleModel, Probability
from oracle.evidence.schemas import EvidenceStance
from oracle.research.schemas import SourcePriority

MAX_SUPPORTING_EXCERPT_CHARS = 500


def _clip_excerpt(value: object) -> object:
    # A model excerpt over the limit once failed the whole run after research was paid for.
    # A prefix of a verbatim excerpt is still verbatim, so verification is unaffected.
    if not isinstance(value, str) or len(value) <= MAX_SUPPORTING_EXCERPT_CHARS:
        return value
    clipped = value[:MAX_SUPPORTING_EXCERPT_CHARS]
    boundary = clipped.rfind(" ")
    return clipped[:boundary] if boundary > 0 else clipped


SupportingExcerpt = Annotated[
    str,
    BeforeValidator(_clip_excerpt),
    Field(min_length=1, max_length=MAX_SUPPORTING_EXCERPT_CHARS),
]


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
    supporting_excerpt: SupportingExcerpt
    stance: EvidenceStance
    confidence: Probability
    credibility: Probability
    recency: Probability
    importance: Probability
    supports: tuple[str, ...] = ()
    contradicts: tuple[str, ...] = ()


class EvidenceGraphDraft(OracleModel):
    claims: tuple[EvidenceClaimDraft, ...] = ()
