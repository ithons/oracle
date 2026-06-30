from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from oracle.core.time import utc_now
from oracle.core.types import OracleModel, VisibilityPhase
from oracle.persistence.blob_store import BlobStore
from oracle.tools.schemas import ToolCacheEntry, ToolResultPayload


class ToolCacheHit(OracleModel):
    entry: ToolCacheEntry
    payload: ToolResultPayload


class LocalToolCache:
    def __init__(self, *, root: Path, blob_store: BlobStore) -> None:
        self._root = root
        self._blob_store = blob_store

    def get(self, key: str) -> ToolCacheHit | None:
        path = self._entry_path(key)
        if not path.exists():
            return None
        entry = ToolCacheEntry.model_validate_json(path.read_text(encoding="utf-8"))
        now = utc_now()
        if entry.expires_at is not None and entry.expires_at <= now:
            return None
        payload = ToolResultPayload.model_validate(self._blob_store.get_json(entry.artifact_hash))
        return ToolCacheHit(entry=entry, payload=payload)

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
        )
        self._root.mkdir(parents=True, exist_ok=True)
        self._entry_path(key).write_text(entry.model_dump_json(), encoding="utf-8")
        return entry

    def _entry_path(self, key: str) -> Path:
        return self._root / f"{key}.json"
