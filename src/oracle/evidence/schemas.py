from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, field_validator, model_validator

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


class ClaimProvenanceIssue(StrEnum):
    MISSING_FETCH = "missing_fetch"
    UNKNOWN_FETCH = "unknown_fetch"
    SOURCE_FETCH_MISMATCH = "source_fetch_mismatch"


class ResearchTaskStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    DEGRADED = "degraded"
    FAILED = "failed"


class ResearchTaskCoverage(OracleModel):
    task_id: str
    status: ResearchTaskStatus
    attempted_tool_ids: tuple[str, ...] = ()
    successful_tool_ids: tuple[str, ...] = ()
    document_count: int = Field(ge=0)
    errors: tuple[str, ...] = ()
    bootstrap_used: bool = False

    @model_validator(mode="after")
    def status_matches_observed_work(self) -> ResearchTaskCoverage:
        if self.status in {ResearchTaskStatus.PENDING, ResearchTaskStatus.RUNNING}:
            raise ValueError("research coverage requires a terminal task status")
        if not set(self.successful_tool_ids).issubset(self.attempted_tool_ids):
            raise ValueError("successful research tools must also be listed as attempted")
        if self.status is ResearchTaskStatus.COMPLETED and (
            self.document_count == 0 or self.errors or self.bootstrap_used
        ):
            raise ValueError("completed research tasks require live documents without errors")
        if self.status is ResearchTaskStatus.DEGRADED and self.document_count == 0:
            raise ValueError("degraded research tasks require at least one document")
        if self.status is ResearchTaskStatus.FAILED and self.document_count != 0:
            raise ValueError("failed research tasks cannot report documents")
        if self.bootstrap_used and self.status is not ResearchTaskStatus.DEGRADED:
            raise ValueError("bootstrap research must be marked degraded")
        return self


class ResearchCoverage(OracleModel):
    tasks: tuple[ResearchTaskCoverage, ...]
    degraded: bool

    @model_validator(mode="after")
    def task_ids_are_unique_and_degraded_is_consistent(self) -> ResearchCoverage:
        task_ids = [task.task_id for task in self.tasks]
        if len(task_ids) != len(set(task_ids)):
            raise ValueError("research coverage task IDs must be unique")
        expected_degraded = any(
            task.status is not ResearchTaskStatus.COMPLETED for task in self.tasks
        )
        if self.degraded != expected_degraded:
            raise ValueError("research coverage degraded flag does not match task statuses")
        return self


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
    supporting_excerpt: str = Field(default="", max_length=500)
    excerpt_verified: bool = False
    provenance_issue: ClaimProvenanceIssue | None = None
    stance: EvidenceStance
    confidence: Probability
    credibility: Probability
    recency: Probability
    importance: Probability
    supports: tuple[str, ...] = ()
    contradicts: tuple[str, ...] = ()
    extracted_at: datetime

    @model_validator(mode="after")
    def verified_excerpt_requires_exact_provenance(self) -> EvidenceClaim:
        if self.excerpt_verified and not self.supporting_excerpt:
            raise ValueError("verified evidence claims require a supporting excerpt")
        if self.excerpt_verified and self.fetch_id is None:
            raise ValueError("verified evidence claims require a fetch ID")
        if self.excerpt_verified and self.provenance_issue is not None:
            raise ValueError("verified evidence claims cannot have a provenance issue")
        return self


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
    research_coverage: ResearchCoverage | None = None

    @field_validator("claims")
    @classmethod
    def claim_ids_must_be_unique(
        cls, claims: tuple[EvidenceClaim, ...]
    ) -> tuple[EvidenceClaim, ...]:
        ids = [claim.claim_id for claim in claims]
        if len(ids) != len(set(ids)):
            raise ValueError("evidence claim IDs must be unique")
        return claims

    @model_validator(mode="after")
    def references_must_resolve(self) -> EvidenceGraph:
        sources: dict[str, Source] = {}
        for source in self.sources:
            if source.source_id in sources:
                raise ValueError(f"duplicate evidence source ID: {source.source_id}")
            sources[source.source_id] = source

        fetches: dict[str, SourceFetch] = {}
        for fetch in self.fetches:
            if fetch.fetch_id in fetches:
                raise ValueError(f"duplicate evidence fetch ID: {fetch.fetch_id}")
            fetches[fetch.fetch_id] = fetch
        claims = {claim.claim_id: claim for claim in self.claims}

        for fetch in self.fetches:
            if fetch.source_id not in sources:
                raise ValueError(
                    f"evidence fetch {fetch.fetch_id} references unknown source {fetch.source_id}"
                )
        for claim in self.claims:
            if claim.source_id not in sources:
                raise ValueError(
                    f"evidence claim {claim.claim_id} references unknown source {claim.source_id}"
                )
            if claim.fetch_id is None:
                continue
            referenced_fetch = fetches.get(claim.fetch_id)
            if referenced_fetch is None:
                raise ValueError(
                    f"evidence claim {claim.claim_id} references unknown fetch {claim.fetch_id}"
                )
            if referenced_fetch.source_id != claim.source_id:
                raise ValueError(
                    f"evidence claim {claim.claim_id} source does not match fetch "
                    f"{claim.fetch_id}"
                )
        for edge in self.edges:
            if edge.source_claim_id not in claims:
                raise ValueError(
                    f"evidence edge references unknown source claim {edge.source_claim_id}"
                )
            if edge.target_claim_id not in claims:
                raise ValueError(
                    f"evidence edge references unknown target claim {edge.target_claim_id}"
                )
        return self

    def source_overlap(self, claim_ids: tuple[str, ...]) -> frozenset[str]:
        wanted = set(claim_ids)
        return frozenset(claim.source_id for claim in self.claims if claim.claim_id in wanted)
