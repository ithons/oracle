from __future__ import annotations

import errno
import json
import os
import stat
import tempfile
from pathlib import Path
from typing import BinaryIO, cast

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
        try:
            self._verify(path, digest)
        except FileNotFoundError:
            pass
        else:
            return digest

        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._write_temporary(path.parent, digest, content)
        try:
            self._verify(temporary, digest)
            if not _publish_without_replacement(temporary, path):
                self._verify(path, digest)
        finally:
            _remove_temporary(temporary)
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
        initial = path.lstat()
        _require_regular_file(initial.st_mode, digest)

        flags = os.O_RDONLY
        flags |= getattr(os, "O_BINARY", 0)
        flags |= getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        flags |= getattr(os, "O_NONBLOCK", 0)
        try:
            descriptor = os.open(path, flags)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise BlobIntegrityError(f"blob {digest!r} is not a regular file") from exc
            raise

        try:
            opened = os.fstat(descriptor)
            current = path.lstat()
            _require_regular_file(opened.st_mode, digest)
            _require_regular_file(current.st_mode, digest)
            if not _same_file(initial, opened) or not _same_file(opened, current):
                raise BlobIntegrityError(f"blob {digest!r} changed while it was opened")
            with os.fdopen(descriptor, "rb", closefd=True) as file:
                descriptor = -1
                content = file.read()
            try:
                final = path.lstat()
            except FileNotFoundError as exc:
                raise BlobIntegrityError(f"blob {digest!r} changed while it was read") from exc
            _require_regular_file(final.st_mode, digest)
            if not _same_file(opened, final):
                raise BlobIntegrityError(f"blob {digest!r} changed while it was read")
        finally:
            if descriptor >= 0:
                os.close(descriptor)

        if sha256_bytes(content) != digest:
            raise BlobIntegrityError(f"blob {digest!r} failed its content integrity check")
        return content

    @staticmethod
    def _write_temporary(parent: Path, digest: str, content: bytes) -> Path:
        descriptor, name = tempfile.mkstemp(
            prefix=f".blob-{digest}.",
            suffix=".tmp",
            dir=parent,
        )
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "wb", buffering=0, closefd=True) as file:
                descriptor = -1
                _write_all(file, content)
                file.flush()
                os.fsync(file.fileno())
        except BaseException:
            if descriptor >= 0:
                os.close(descriptor)
            _remove_temporary(temporary)
            raise
        return temporary

    def _path_for(self, digest: str) -> Path:
        if len(digest) != 64 or any(char not in "0123456789abcdef" for char in digest):
            raise ValueError("invalid SHA-256 digest")
        return self.root / digest[:2] / digest[2:4] / digest


def _write_all(file: BinaryIO, content: bytes) -> None:
    remaining = memoryview(content)
    while remaining:
        written = file.write(remaining)
        if written is None or written <= 0:
            raise OSError("temporary blob write made no progress")
        remaining = remaining[written:]


def _publish_without_replacement(temporary: Path, destination: Path) -> bool:
    try:
        os.link(temporary, destination)
    except FileExistsError:
        return False
    except OSError:
        if os.name != "nt":
            raise
        try:
            os.rename(temporary, destination)
        except FileExistsError:
            return False
    return True


def _remove_temporary(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        return
    _fsync_directory(path.parent)


def _fsync_directory(path: Path) -> None:
    directory_flag = getattr(os, "O_DIRECTORY", None)
    if directory_flag is None:
        return

    descriptor = os.open(path, os.O_RDONLY | directory_flag)
    try:
        os.fsync(descriptor)
    except OSError as exc:
        unsupported = {errno.EINVAL}
        for name in ("ENOTSUP", "EOPNOTSUPP"):
            value = getattr(errno, name, None)
            if value is not None:
                unsupported.add(value)
        if exc.errno not in unsupported:
            raise
    finally:
        os.close(descriptor)


def _require_regular_file(mode: int, digest: str) -> None:
    if not stat.S_ISREG(mode):
        raise BlobIntegrityError(f"blob {digest!r} is not a regular file")


def _same_file(first: os.stat_result, second: os.stat_result) -> bool:
    return first.st_dev == second.st_dev and first.st_ino == second.st_ino
