from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass

from oracle.evidence.schemas import ClaimProvenanceIssue
from oracle.research.source_cache import CachedSourceDocument

MAX_SUPPORTING_EXCERPT_CHARS = 500

_MARKDOWN_IMAGE = re.compile(r"!\[([^\]]*)\]\([^)]*\)")
_MARKDOWN_INLINE_LINK = re.compile(r"\[([^\]]*)\]\([^)]*\)")
_MARKDOWN_REFERENCE_LINK = re.compile(r"\[([^\]]+)\]\[[^\]]*\]")
_MARKDOWN_LINE_PREFIX = re.compile(r"(?m)^[ \t]*(?:#{1,6}|>+)[ \t]*")
_MARKDOWN_EMPHASIS = re.compile(r"[*_`~]+")
_MARKDOWN_TABLE_PIPE = re.compile(r"\|+")
_SPACE_BEFORE_PUNCTUATION = re.compile(r"\s+([,.;:!?)\]])")
_TYPOGRAPHIC_FOLDS = str.maketrans(
    {
        "\u2018": "'",
        "\u2019": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u2013": "-",
        "\u2014": "-",
        "\u2212": "-",
    }
)


@dataclass(frozen=True, slots=True)
class ExcerptVerification:
    source_id: str
    fetch_id: str | None
    verified: bool
    provenance_issue: ClaimProvenanceIssue | None


def normalize_evidence_text(value: str) -> str:
    normalized = unicodedata.normalize("NFKC", value).translate(_TYPOGRAPHIC_FOLDS).casefold()
    return " ".join(normalized.split())


def normalize_markdown_evidence_text(value: str) -> str:
    """Reduce Firecrawl markdown to the prose a reader, or a model, would quote.

    Link targets, image syntax, emphasis, code ticks, table pipes, heading and
    quote markers are removed from both sides of the comparison, so a quote of
    link text still has to appear verbatim in the rendered page. Emphasis is
    deleted rather than spaced so "*Reuters*," still reads "Reuters,".
    """
    text = _MARKDOWN_IMAGE.sub(r"\1", value)
    text = _MARKDOWN_INLINE_LINK.sub(r"\1", text)
    text = _MARKDOWN_REFERENCE_LINK.sub(r"\1", text)
    text = _MARKDOWN_LINE_PREFIX.sub(" ", text)
    text = _MARKDOWN_EMPHASIS.sub("", text)
    text = _MARKDOWN_TABLE_PIPE.sub(" ", text)
    return _SPACE_BEFORE_PUNCTUATION.sub(r"\1", normalize_evidence_text(text))


def excerpt_appears_in(excerpt: str, content: str) -> bool:
    strict_excerpt = normalize_evidence_text(excerpt)
    if not strict_excerpt:
        return False
    if strict_excerpt in normalize_evidence_text(content):
        return True
    markdown_excerpt = normalize_markdown_evidence_text(excerpt)
    return bool(markdown_excerpt) and markdown_excerpt in normalize_markdown_evidence_text(
        content
    )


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

    return ExcerptVerification(
        source_id=source_id,
        fetch_id=fetch_id,
        verified=excerpt_appears_in(supporting_excerpt, cached.document.content),
        provenance_issue=None,
    )
