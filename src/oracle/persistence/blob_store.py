from __future__ import annotations

from pathlib import Path

from oracle.core.hashing import canonical_json, sha256_bytes, sha256_json
from oracle.core.types import JsonValue


class BlobStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def put_bytes(self, content: bytes) -> str:
        digest = sha256_bytes(content)
        path = self._path_for(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(content)
        return digest

    def put_json(self, value: JsonValue) -> str:
        digest = sha256_json(value)
        path = self._path_for(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_text(canonical_json(value), encoding="utf-8")
        return digest

    def get_bytes(self, digest: str) -> bytes:
        return self._path_for(digest).read_bytes()

    def _path_for(self, digest: str) -> Path:
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            raise ValueError("invalid SHA-256 digest")
        return self.root / digest[:2] / digest[2:4] / digest
