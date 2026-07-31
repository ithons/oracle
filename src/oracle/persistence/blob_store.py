from __future__ import annotations

import json
from pathlib import Path
from typing import cast

from oracle.core.hashing import canonical_json, sha256_bytes, sha256_json
from oracle.core.types import JsonValue


class BlobIntegrityError(ValueError):
    """Raised when stored content no longer matches its address."""


class BlobStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def put_bytes(self, content: bytes) -> str:
        digest = sha256_bytes(content)
        path = self._path_for(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            self._verify(path, digest)
        else:
            path.write_bytes(content)
        return digest

    def put_json(self, value: JsonValue) -> str:
        content = canonical_json(value).encode("utf-8")
        digest = self.put_bytes(content)
        if digest != sha256_json(value):
            raise BlobIntegrityError("canonical JSON hashing is internally inconsistent")
        return digest

    def get_bytes(self, digest: str) -> bytes:
        return self._verify(self._path_for(digest), digest)

    def get_json(self, digest: str) -> JsonValue:
        return cast(JsonValue, json.loads(self.get_bytes(digest).decode("utf-8")))

    def byte_count(self, digest: str) -> int:
        return len(self.get_bytes(digest))

    @staticmethod
    def _verify(path: Path, digest: str) -> bytes:
        content = path.read_bytes()
        if sha256_bytes(content) != digest:
            raise BlobIntegrityError(f"blob {digest!r} failed its content integrity check")
        return content

    def _path_for(self, digest: str) -> Path:
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            raise ValueError("invalid SHA-256 digest")
        return self.root / digest[:2] / digest[2:4] / digest
