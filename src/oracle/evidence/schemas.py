from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, field_validator

from oracle.core.types import JsonValue, OracleModel, Probability


class EvidenceStance(StrEnum):
    SUPPORTS = "supports"
    CONTRADICTS = "contradicts"
    MIXED = "mixed"
    BACKGROUND = "background"


class EvidenceEdgeType(StrEnum):
    SUPPORTS = "supports"
    CONTRADICTS = "contradicts"
    REFINES = "refines"
    DUPLICATES = "duplicates"


class Source(OracleModel):
    source_id: str
    uri: str
    publisher: str | None = None
    title: str | None = None
    credibility: Probability = 0.5


class SourceFetch(OracleModel):
    fetch_id: str
    source_id: str
    fetched_at: datetime
    published_at: datetime | None = None
    content_hash: str
    raw_artifact_hash: str
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


class EvidenceClaim(OracleModel):
    claim_id: str
    text: str
    source_id: str
    fetch_id: str | None = None
    stance: EvidenceStance
    confidence: Probability
    credibility: Probability
    recency: Probability
    importance: Probability
    supports: tuple[str, ...] = ()
    contradicts: tuple[str, ...] = ()
    extracted_at: datetime


class EvidenceEdge(OracleModel):
    source_claim_id: str
    target_claim_id: str
    edge_type: EvidenceEdgeType
    confidence: Probability = 0.5


class EvidenceGraph(OracleModel):
    claims: tuple[EvidenceClaim, ...] = ()
    sources: tuple[Source, ...] = ()
    fetches: tuple[SourceFetch, ...] = ()
    edges: tuple[EvidenceEdge, ...] = ()

    @field_validator("claims")
    @classmethod
    def claim_ids_must_be_unique(
        cls, claims: tuple[EvidenceClaim, ...]
    ) -> tuple[EvidenceClaim, ...]:
        ids = [claim.claim_id for claim in claims]
        if len(ids) != len(set(ids)):
            raise ValueError("evidence claim IDs must be unique")
        return claims

    def source_overlap(self, claim_ids: tuple[str, ...]) -> frozenset[str]:
        wanted = set(claim_ids)
        return frozenset(claim.source_id for claim in self.claims if claim.claim_id in wanted)
