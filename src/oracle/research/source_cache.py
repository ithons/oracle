from __future__ import annotations

from datetime import datetime
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from pydantic import Field

from oracle.core.hashing import sha256_json, sha256_text
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, Probability
from oracle.evidence.schemas import Source, SourceFetch
from oracle.persistence.blob_store import BlobStore


class SourceDocument(OracleModel):
    uri: str
    content: str
    title: str | None = None
    publisher: str | None = None
    content_type: str = "text/plain"
    published_at: datetime | None = None
    fetched_at: datetime | None = None
    credibility: Probability = 0.5
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


class CachedSourceDocument(OracleModel):
    source: Source
    fetch: SourceFetch
    document: SourceDocument


class SourceCache:
    def __init__(self, blob_store: BlobStore) -> None:
        self._blob_store = blob_store

    def put(self, document: SourceDocument) -> CachedSourceDocument:
        normalized_uri = normalize_source_uri(document.uri)
        normalized_document = document.model_copy(update={"uri": normalized_uri})
        source_id = build_source_id(normalized_uri)
        raw_artifact_hash = self._blob_store.put_json(normalized_document.model_dump(mode="json"))
        content_hash = sha256_text(normalized_document.content)
        fetch_id = build_fetch_id(source_id=source_id, content_hash=content_hash)
        return CachedSourceDocument(
            source=Source(
                source_id=source_id,
                uri=normalized_uri,
                publisher=normalized_document.publisher,
                title=normalized_document.title,
                credibility=normalized_document.credibility,
            ),
            fetch=SourceFetch(
                fetch_id=fetch_id,
                source_id=source_id,
                fetched_at=normalized_document.fetched_at or utc_now(),
                published_at=normalized_document.published_at,
                content_hash=content_hash,
                raw_artifact_hash=raw_artifact_hash,
                metadata={
                    **normalized_document.metadata,
                    "content_type": normalized_document.content_type,
                    "normalized_uri": normalized_uri,
                },
            ),
            document=normalized_document,
        )

    def put_many(self, documents: tuple[SourceDocument, ...]) -> tuple[CachedSourceDocument, ...]:
        by_fetch_id: dict[str, CachedSourceDocument] = {}
        for document in documents:
            cached = self.put(document)
            by_fetch_id[cached.fetch.fetch_id] = cached
        return tuple(by_fetch_id.values())


def normalize_source_uri(uri: str) -> str:
    stripped = uri.strip()
    parsed = urlparse(stripped)
    if not parsed.scheme:
        return stripped
    query = urlencode(
        sorted(
            (key, value)
            for key, value in parse_qsl(parsed.query, keep_blank_values=True)
            if not _is_tracking_parameter(key)
        )
    )
    hostname = parsed.hostname.lower().rstrip(".") if parsed.hostname is not None else ""
    port = parsed.port
    default_port = (parsed.scheme.lower() == "http" and port == 80) or (
        parsed.scheme.lower() == "https" and port == 443
    )
    host = f"[{hostname}]" if ":" in hostname else hostname
    netloc = host if port is None or default_port else f"{host}:{port}"
    normalized = parsed._replace(
        scheme=parsed.scheme.lower(),
        netloc=netloc,
        path=parsed.path or "/",
        query=query,
        fragment="",
    )
    return urlunparse(normalized)


def _is_tracking_parameter(key: str) -> bool:
    normalized = key.lower()
    return normalized.startswith("utm_") or normalized in {
        "fbclid",
        "gclid",
        "mc_cid",
        "mc_eid",
    }


def build_source_id(normalized_uri: str) -> str:
    return f"src_{sha256_text(normalized_uri)[:24]}"


def build_fetch_id(*, source_id: str, content_hash: str) -> str:
    return f"fetch_{sha256_json({'source_id': source_id, 'content_hash': content_hash})[:24]}"
