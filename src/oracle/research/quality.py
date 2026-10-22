from __future__ import annotations

import ipaddress
import unicodedata
from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum
from typing import Literal
from urllib.parse import urlparse

from pydantic import Field, model_validator

from oracle.core.time import utc_now
from oracle.core.types import OracleModel
from oracle.evidence.schemas import (
    ClaimProvenanceIssue,
    EvidenceClaim,
    EvidenceGraph,
    ResearchTaskStatus,
    Source,
    SourceFetch,
)
from oracle.research.schemas import ResearchPlan, SourcePriority

RESEARCH_QUALITY_VERSION: Literal[1] = 1
# One unverifiable excerpt among otherwise verified claims degrades the run
# (which still blocks live recommendations and campaign signals) instead of
# failing it. Any second unverified excerpt, or too few verified claims, is a
# systematic provenance problem and fails the run.
MAX_TOLERATED_UNVERIFIED_EXCERPTS = 1
MIN_VERIFIED_CLAIMS_FOR_TOLERANCE = 4


class ResearchQualityStatus(StrEnum):
    PASS = "PASS"
    DEGRADED = "DEGRADED"
    FAIL = "FAIL"


class ResearchQualityIssueCode(StrEnum):
    REPORT_MISSING = "REPORT_MISSING"
    BOOTSTRAP_EVIDENCE = "BOOTSTRAP_EVIDENCE"
    PRIMARY_TASK_EVIDENCE_MISSING = "PRIMARY_TASK_EVIDENCE_MISSING"
    CLAIM_FETCH_MISSING = "CLAIM_FETCH_MISSING"
    CLAIM_FETCH_UNKNOWN = "CLAIM_FETCH_UNKNOWN"
    CLAIM_FETCH_SOURCE_MISMATCH = "CLAIM_FETCH_SOURCE_MISMATCH"
    NO_CLAIMS = "NO_CLAIMS"
    EXCERPT_UNVERIFIED = "EXCERPT_UNVERIFIED"
    TASK_COVERAGE_INCOMPLETE = "TASK_COVERAGE_INCOMPLETE"
    EVIDENCE_TRUNCATED = "EVIDENCE_TRUNCATED"
    INSUFFICIENT_PUBLISHER_DIVERSITY = "INSUFFICIENT_PUBLISHER_DIVERSITY"
    FRESHNESS_UNVERIFIED = "FRESHNESS_UNVERIFIED"


class ResearchQualityIssue(OracleModel):
    code: ResearchQualityIssueCode
    severity: ResearchQualityStatus
    detail: str
    task_id: str | None = None
    claim_id: str | None = None
    source_id: str | None = None
    fetch_id: str | None = None

    @model_validator(mode="after")
    def issue_cannot_have_pass_severity(self) -> ResearchQualityIssue:
        if self.severity is ResearchQualityStatus.PASS:
            raise ValueError("research quality issues cannot have PASS severity")
        return self


class ResearchQualityMetrics(OracleModel):
    task_count: int = Field(ge=0)
    covered_task_count: int = Field(ge=0)
    claim_count: int = Field(ge=0)
    verified_claim_count: int = Field(ge=0)
    eligible_claim_count: int = Field(ge=0)
    independent_publisher_count: int = Field(ge=0)


class ResearchQualityReport(OracleModel):
    version: Literal[1] = RESEARCH_QUALITY_VERSION
    status: ResearchQualityStatus
    issues: tuple[ResearchQualityIssue, ...] = ()
    metrics: ResearchQualityMetrics
    generated_at: datetime

    @model_validator(mode="after")
    def status_matches_issues(self) -> ResearchQualityReport:
        expected = _status_for(self.issues)
        if self.status is not expected:
            raise ValueError("research quality status does not match issue severity")
        return self


class DeterministicResearchQualityEvaluator:
    def evaluate(
        self,
        *,
        plan: ResearchPlan,
        evidence: EvidenceGraph,
    ) -> ResearchQualityReport:
        return evaluate_research_quality(plan=plan, evidence=evidence)


def evaluate_research_quality(
    *,
    plan: ResearchPlan,
    evidence: EvidenceGraph,
    generated_at: datetime | None = None,
) -> ResearchQualityReport:
    issues: list[ResearchQualityIssue] = []
    sources = {source.source_id: source for source in evidence.sources}
    fetches = {fetch.fetch_id: fetch for fetch in evidence.fetches}
    coverage_by_task = (
        {coverage.task_id: coverage for coverage in evidence.research_coverage.tasks}
        if evidence.research_coverage is not None
        else {}
    )

    if not evidence.claims:
        issues.append(
            _issue(
                ResearchQualityIssueCode.NO_CLAIMS,
                ResearchQualityStatus.FAIL,
                "Evidence extraction produced no claims.",
            )
        )
    if _contains_bootstrap_evidence(evidence):
        issues.append(
            _issue(
                ResearchQualityIssueCode.BOOTSTRAP_EVIDENCE,
                ResearchQualityStatus.FAIL,
                "Bootstrap content cannot satisfy a live research run.",
            )
        )

    unverified_severity = _unverified_excerpt_severity(evidence.claims)
    eligible_claims: list[EvidenceClaim] = []
    for claim in evidence.claims:
        fetch = fetches.get(claim.fetch_id) if claim.fetch_id is not None else None
        provenance_issue = _claim_provenance_issue(claim, fetch)
        if provenance_issue is not None:
            issues.append(provenance_issue)
        if not claim.excerpt_verified:
            issues.append(
                _issue(
                    ResearchQualityIssueCode.EXCERPT_UNVERIFIED,
                    unverified_severity,
                    "The supporting excerpt was not found in the declared cached fetch.",
                    claim_id=claim.claim_id,
                    source_id=claim.source_id,
                    fetch_id=claim.fetch_id,
                )
            )
        source = sources.get(claim.source_id)
        if (
            fetch is not None
            and source is not None
            and provenance_issue is None
            and claim.excerpt_verified
            and _is_live_fetched_evidence(source, fetch)
        ):
            eligible_claims.append(claim)

    eligible_by_task = _eligible_claims_by_task(eligible_claims, fetches)
    for task in plan.tasks:
        task_claims = eligible_by_task.get(task.task_id, ())
        observed = coverage_by_task.get(task.task_id)
        if (
            observed is None
            or observed.status is not ResearchTaskStatus.COMPLETED
            or not task_claims
        ):
            issues.append(
                _issue(
                    ResearchQualityIssueCode.TASK_COVERAGE_INCOMPLETE,
                    ResearchQualityStatus.DEGRADED,
                    "The research task lacks complete live fetched evidence.",
                    task_id=task.task_id,
                )
            )
        if task.priority is SourcePriority.PRIMARY and not task_claims:
            issues.append(
                _issue(
                    ResearchQualityIssueCode.PRIMARY_TASK_EVIDENCE_MISSING,
                    ResearchQualityStatus.FAIL,
                    "A primary research task has no verified live fetched claim.",
                    task_id=task.task_id,
                )
            )
        task_fetches = _task_fetches(task_claims, fetches)
        if (
            task.freshness_required
            and task_fetches
            and any(fetch.published_at is None for fetch in task_fetches)
        ):
            issues.append(
                _issue(
                    ResearchQualityIssueCode.FRESHNESS_UNVERIFIED,
                    ResearchQualityStatus.DEGRADED,
                    "At least one freshness-sensitive source has no verified publication time.",
                    task_id=task.task_id,
                )
            )

    eligible_fetches = _task_fetches(eligible_claims, fetches)
    for fetch in eligible_fetches:
        if _fetch_is_truncated(fetch):
            issues.append(
                _issue(
                    ResearchQualityIssueCode.EVIDENCE_TRUNCATED,
                    ResearchQualityStatus.DEGRADED,
                    "Fetched evidence was truncated before extraction.",
                    source_id=fetch.source_id,
                    fetch_id=fetch.fetch_id,
                )
            )

    publisher_ids = {
        publisher_id
        for claim in eligible_claims
        if (source := sources.get(claim.source_id)) is not None
        if (publisher_id := _publisher_identity(source)) is not None
    }
    if len(publisher_ids) < 2:
        issues.append(
            _issue(
                ResearchQualityIssueCode.INSUFFICIENT_PUBLISHER_DIVERSITY,
                ResearchQualityStatus.DEGRADED,
                "Live evidence must include at least two independent publishers.",
            )
        )

    metrics = ResearchQualityMetrics(
        task_count=len(plan.tasks),
        covered_task_count=sum(bool(eligible_by_task.get(task.task_id)) for task in plan.tasks),
        claim_count=len(evidence.claims),
        verified_claim_count=sum(claim.excerpt_verified for claim in evidence.claims),
        eligible_claim_count=len(eligible_claims),
        independent_publisher_count=len(publisher_ids),
    )
    deduplicated = _deduplicate_issues(issues)
    return ResearchQualityReport(
        status=_status_for(deduplicated),
        issues=deduplicated,
        metrics=metrics,
        generated_at=generated_at or utc_now(),
    )


def missing_research_quality_report(
    *,
    plan: ResearchPlan,
    evidence: EvidenceGraph,
) -> ResearchQualityReport:
    evaluated = evaluate_research_quality(plan=plan, evidence=evidence)
    missing = _issue(
        ResearchQualityIssueCode.REPORT_MISSING,
        ResearchQualityStatus.FAIL,
        "The configured research quality evaluator returned no report.",
    )
    issues = _deduplicate_issues((missing, *evaluated.issues))
    return evaluated.model_copy(update={"status": ResearchQualityStatus.FAIL, "issues": issues})


def _unverified_excerpt_severity(
    claims: tuple[EvidenceClaim, ...],
) -> ResearchQualityStatus:
    unverified = sum(not claim.excerpt_verified for claim in claims)
    verified = len(claims) - unverified
    if (
        unverified <= MAX_TOLERATED_UNVERIFIED_EXCERPTS
        and verified >= MIN_VERIFIED_CLAIMS_FOR_TOLERANCE
    ):
        return ResearchQualityStatus.DEGRADED
    return ResearchQualityStatus.FAIL


def _claim_provenance_issue(
    claim: EvidenceClaim,
    fetch: SourceFetch | None,
) -> ResearchQualityIssue | None:
    if claim.provenance_issue is ClaimProvenanceIssue.UNKNOWN_FETCH:
        code = ResearchQualityIssueCode.CLAIM_FETCH_UNKNOWN
        detail = "The claim declared a fetch ID that was not in the cached inputs."
    elif claim.provenance_issue is ClaimProvenanceIssue.SOURCE_FETCH_MISMATCH:
        code = ResearchQualityIssueCode.CLAIM_FETCH_SOURCE_MISMATCH
        detail = "The claim's source ID did not match its declared fetch."
    elif claim.fetch_id is None or claim.provenance_issue is ClaimProvenanceIssue.MISSING_FETCH:
        code = ResearchQualityIssueCode.CLAIM_FETCH_MISSING
        detail = "The claim has no exact cached fetch provenance."
    elif fetch is None:
        code = ResearchQualityIssueCode.CLAIM_FETCH_UNKNOWN
        detail = "The claim references a fetch that is absent from the evidence graph."
    elif fetch.source_id != claim.source_id:
        code = ResearchQualityIssueCode.CLAIM_FETCH_SOURCE_MISMATCH
        detail = "The claim's source ID does not match its declared fetch."
    else:
        return None
    return _issue(
        code,
        ResearchQualityStatus.FAIL,
        detail,
        claim_id=claim.claim_id,
        source_id=claim.source_id,
        fetch_id=claim.fetch_id,
    )


def _contains_bootstrap_evidence(evidence: EvidenceGraph) -> bool:
    if evidence.research_coverage is not None and any(
        task.bootstrap_used for task in evidence.research_coverage.tasks
    ):
        return True
    return any(urlparse(source.uri).scheme == "local" for source in evidence.sources)


def _is_live_fetched_evidence(source: Source, fetch: SourceFetch) -> bool:
    if urlparse(source.uri).scheme not in {"http", "https"}:
        return False
    return fetch.metadata.get("retrieval_kind") != "search_excerpt"


def _eligible_claims_by_task(
    claims: Iterable[EvidenceClaim],
    fetches: dict[str, SourceFetch],
) -> dict[str, tuple[EvidenceClaim, ...]]:
    grouped: dict[str, list[EvidenceClaim]] = {}
    for claim in claims:
        if claim.fetch_id is None:
            continue
        fetch = fetches.get(claim.fetch_id)
        task_id = fetch.metadata.get("task_id") if fetch is not None else None
        if isinstance(task_id, str) and task_id:
            grouped.setdefault(task_id, []).append(claim)
    return {task_id: tuple(task_claims) for task_id, task_claims in grouped.items()}


def _task_fetches(
    claims: Iterable[EvidenceClaim],
    fetches: dict[str, SourceFetch],
) -> tuple[SourceFetch, ...]:
    by_id: dict[str, SourceFetch] = {}
    for claim in claims:
        if claim.fetch_id is None:
            continue
        fetch = fetches.get(claim.fetch_id)
        if fetch is not None:
            by_id[fetch.fetch_id] = fetch
    return tuple(by_id.values())


def _fetch_is_truncated(fetch: SourceFetch) -> bool:
    return any(
        fetch.metadata.get(key) is True
        for key in ("gathering_truncated", "content_truncated", "truncated")
    )


# Second-level labels that registries sell under country codes (bbc.co.uk,
# abc.net.au). Without a bundled public-suffix list this keeps the common cases
# from collapsing every publisher in a country into one identity.
_COUNTRY_SECOND_LEVEL_LABELS = frozenset(
    {"ac", "co", "com", "edu", "gov", "govt", "ltd", "net", "nic", "org", "plc", "sch"}
)


def registrable_domain(host: str) -> str | None:
    """Map a hostname to the domain one publisher controls (edition.cnn.com -> cnn.com)."""
    normalized = host.casefold().rstrip(".")
    try:
        ipaddress.ip_address(normalized)
    except ValueError:
        pass
    else:
        return normalized
    labels = [label for label in normalized.split(".") if label]
    if not labels:
        return None
    if len(labels) <= 2:
        return ".".join(labels)
    if len(labels[-1]) == 2 and labels[-2] in _COUNTRY_SECOND_LEVEL_LABELS:
        return ".".join(labels[-3:])
    return ".".join(labels[-2:])


def _publisher_identity(source: Source) -> str | None:
    if source.publisher:
        normalized = unicodedata.normalize("NFKC", source.publisher).casefold()
        collapsed = " ".join(normalized.split())
        if collapsed and " " not in collapsed and "." in collapsed:
            return registrable_domain(collapsed)
        return collapsed or None
    host = urlparse(source.uri).hostname
    if host is None:
        return None
    return registrable_domain(host)


def _issue(
    code: ResearchQualityIssueCode,
    severity: ResearchQualityStatus,
    detail: str,
    *,
    task_id: str | None = None,
    claim_id: str | None = None,
    source_id: str | None = None,
    fetch_id: str | None = None,
) -> ResearchQualityIssue:
    return ResearchQualityIssue(
        code=code,
        severity=severity,
        detail=detail,
        task_id=task_id,
        claim_id=claim_id,
        source_id=source_id,
        fetch_id=fetch_id,
    )


def _deduplicate_issues(
    issues: Iterable[ResearchQualityIssue],
) -> tuple[ResearchQualityIssue, ...]:
    unique: dict[tuple[object, ...], ResearchQualityIssue] = {}
    for issue in issues:
        key = (
            issue.code,
            issue.task_id,
            issue.claim_id,
            issue.source_id,
            issue.fetch_id,
        )
        unique.setdefault(key, issue)
    return tuple(unique.values())


def _status_for(issues: Iterable[ResearchQualityIssue]) -> ResearchQualityStatus:
    severities = {issue.severity for issue in issues}
    if ResearchQualityStatus.FAIL in severities:
        return ResearchQualityStatus.FAIL
    if ResearchQualityStatus.DEGRADED in severities:
        return ResearchQualityStatus.DEGRADED
    return ResearchQualityStatus.PASS
