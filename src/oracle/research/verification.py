from __future__ import annotations

import unicodedata
from dataclasses import dataclass

from oracle.evidence.schemas import ClaimProvenanceIssue
from oracle.research.source_cache import CachedSourceDocument

MAX_SUPPORTING_EXCERPT_CHARS = 500


@dataclass(frozen=True, slots=True)
class ExcerptVerification:
    source_id: str
    fetch_id: str | None
    verified: bool
    provenance_issue: ClaimProvenanceIssue | None


def normalize_evidence_text(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).casefold()
    return " ".join(normalized.split())


def verify_supporting_excerpt(
    *,
    source_id: str,
    fetch_id: str | None,
    supporting_excerpt: str,
    documents: tuple[CachedSourceDocument, ...],
) -> ExcerptVerification:
    if fetch_id is None:
        return ExcerptVerification(
            source_id=source_id,
            fetch_id=None,
            verified=False,
            provenance_issue=ClaimProvenanceIssue.MISSING_FETCH,
        )

    by_fetch = {document.fetch.fetch_id: document for document in documents}
    cached = by_fetch.get(fetch_id)
    if cached is None:
        return ExcerptVerification(
            source_id=source_id,
            fetch_id=None,
            verified=False,
            provenance_issue=ClaimProvenanceIssue.UNKNOWN_FETCH,
        )
    if cached.source.source_id != source_id:
        return ExcerptVerification(
            source_id=cached.source.source_id,
            fetch_id=fetch_id,
            verified=False,
            provenance_issue=ClaimProvenanceIssue.SOURCE_FETCH_MISMATCH,
        )

    normalized_excerpt = normalize_evidence_text(supporting_excerpt)
    normalized_document = normalize_evidence_text(cached.document.content)
    return ExcerptVerification(
        source_id=source_id,
        fetch_id=fetch_id,
        verified=bool(normalized_excerpt) and normalized_excerpt in normalized_document,
        provenance_issue=None,
    )
