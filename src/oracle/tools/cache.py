from __future__ import annotations

import logging
import os
import tempfile
from datetime import timedelta
from pathlib import Path
from typing import cast

from pydantic import ValidationError

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, VisibilityPhase
from oracle.persistence.blob_store import BlobStore
from oracle.tools.schemas import ToolCacheEntry, ToolResultPayload

logger = logging.getLogger(__name__)


class ToolCacheHit(OracleModel):
    entry: ToolCacheEntry
    payload: ToolResultPayload


class ToolCacheIntegrityError(ValueError):
    """Raised when a cache index entry does not match its request or content."""


class LocalToolCache:
    def __init__(self, *, root: Path, blob_store: BlobStore) -> None:
        self._root = root
        self._blob_store = blob_store

    def get(
        self,
        key: str,
        *,
        namespace: str,
        visibility: VisibilityPhase,
    ) -> ToolCacheHit | None:
        path = self._entry_path(key)
        if not path.exists():
            return None
        entry = self._read_entry(path)
        if entry is None:
            return None
        if (
            entry.key != key
            or entry.namespace != namespace
            or entry.visibility is not visibility
            or entry.integrity_hash != _entry_integrity_hash(entry)
        ):
            raise ToolCacheIntegrityError(
                f"tool cache entry {key!r} failed its stored integrity check"
            )
        now = utc_now()
        if entry.expires_at is not None and entry.expires_at <= now:
            return None
        try:
            stored = self._blob_store.get_json(entry.artifact_hash)
        except FileNotFoundError:
            _quarantine(path, reason="its payload blob is missing")
            return None
        payload = ToolResultPayload.model_validate(stored)
        return ToolCacheHit(entry=entry, payload=payload)

    @staticmethod
    def _read_entry(path: Path) -> ToolCacheEntry | None:
        """Parse an index entry; an unreadable one is quarantined and becomes a miss.

        A well-formed entry whose identity or hash disagrees still fails closed in
        get(), because that indicates tampering rather than an interrupted write.
        """
        try:
            return ToolCacheEntry.model_validate_json(path.read_bytes())
        except (ValidationError, UnicodeDecodeError) as exc:
            _quarantine(path, reason=f"it could not be parsed ({type(exc).__name__})")
            return None

    def put(
        self,
        *,
        key: str,
        namespace: str,
        visibility: VisibilityPhase,
        payload: ToolResultPayload,
        ttl_seconds: int,
    ) -> ToolCacheEntry:
        now = utc_now()
        expires_at = now + timedelta(seconds=ttl_seconds) if ttl_seconds > 0 else None
        artifact_hash = self._blob_store.put_json(payload.model_dump(mode="json"))
        entry = ToolCacheEntry(
            key=key,
            namespace=namespace,
            visibility=visibility,
            artifact_hash=artifact_hash,
            created_at=now,
            expires_at=expires_at,
            integrity_hash="0" * 64,
        )
        entry = entry.model_copy(update={"integrity_hash": _entry_integrity_hash(entry)})
        self._root.mkdir(parents=True, exist_ok=True)
        _atomic_write(self._entry_path(key), entry.model_dump_json().encode("utf-8"))
        return entry

    def _entry_path(self, key: str) -> Path:
        return self._root / f"{key}.json"


def _entry_integrity_hash(entry: ToolCacheEntry) -> str:
    payload = cast(
        dict[str, JsonValue],
        entry.model_dump(mode="json", exclude={"integrity_hash"}),
    )
    return sha256_json(payload)


def _atomic_write(path: Path, content: bytes) -> None:
    descriptor, temporary_name = tempfile.mkstemp(
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def _quarantine(path: Path, *, reason: str) -> None:
    target = path.with_name(f"{path.name}.corrupt")
    os.replace(path, target)
    logger.warning("Tool cache entry %s was quarantined because %s", path.name, reason)
