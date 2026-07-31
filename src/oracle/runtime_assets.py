from __future__ import annotations

import errno
import os
import shutil
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from typing import BinaryIO

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl


class RuntimeAssetError(RuntimeError):
    """Raised when installed Oracle resources are missing or cannot be materialized."""


_PACKAGE_ROOT = Path(__file__).resolve().parent
_PACKAGED_ASSET_DIRECTORY = "_assets"


def source_checkout_root() -> Path | None:
    """Return the checkout root when Oracle is imported from ``src/oracle``."""
    return _source_checkout_root(_PACKAGE_ROOT)


def runtime_asset_root() -> Path:
    """Return the real directory containing Oracle's bundled runtime resources."""
    checkout = source_checkout_root()
    if checkout is not None:
        return checkout
    packaged = _PACKAGE_ROOT / _PACKAGED_ASSET_DIRECTORY
    if not packaged.is_dir():
        raise RuntimeAssetError(f"Oracle runtime assets are missing: {packaged}")
    return packaged


def resolve_runtime_path(path: Path) -> Path:
    """Use a bundled resource when a relative local path does not exist."""
    if path.is_absolute() or path.exists() or ".." in path.parts:
        return path
    candidate = runtime_asset_root() / path
    return candidate if candidate.exists() else path


def frontend_source_root() -> Path:
    root = runtime_asset_root() / "web"
    if not root.is_dir():
        raise RuntimeAssetError(f"Oracle frontend sources are missing: {root}")
    return root


def frontend_workspace(*, cache_root: Path | None = None) -> Path:
    """Return a writable frontend tree, materializing installed resources as needed."""
    source = frontend_source_root()
    if source_checkout_root() is not None:
        return source
    fingerprint = _directory_fingerprint(source)
    cache = cache_root or _user_cache_root()
    destination = cache / "frontend" / fingerprint
    if destination.is_dir():
        _validate_materialized_frontend(source, destination)
        return destination

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(
        tempfile.mkdtemp(
            prefix=f".{fingerprint}.",
            dir=destination.parent,
        )
    )
    try:
        _copy_resource_tree(source, temporary)
        try:
            temporary.rename(destination)
        except FileExistsError:
            _validate_materialized_frontend(source, destination)
        except OSError:
            if not destination.is_dir():
                raise
            _validate_materialized_frontend(source, destination)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
    return destination


def frontend_dist_dir(*, cache_root: Path | None = None) -> Path:
    return frontend_workspace(cache_root=cache_root) / "dist"


@contextmanager
def frontend_preparation_lock(web_root: Path) -> Iterator[None]:
    """Serialize dependency installation and builds for one frontend workspace."""
    lock_directory = Path(tempfile.gettempdir()) / "oracle-frontend-locks"
    lock_directory.mkdir(parents=True, exist_ok=True)
    workspace_key = sha256(os.fsencode(str(web_root.resolve(strict=False)))).hexdigest()
    lock_path = lock_directory / f"{workspace_key}.lock"
    handle = lock_path.open("a+b")
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        _acquire_preparation_lock(handle)
        try:
            yield
        finally:
            _release_preparation_lock(handle)
    finally:
        handle.close()


def _source_checkout_root(package_root: Path) -> Path | None:
    if len(package_root.parents) < 2 or package_root.parent.name != "src":
        return None
    candidate = package_root.parents[1]
    expected = candidate / "src" / "oracle"
    if not (candidate / "pyproject.toml").is_file():
        return None
    if expected.resolve(strict=False) != package_root.resolve(strict=False):
        return None
    return candidate.resolve()


def _user_cache_root() -> Path:
    configured = os.getenv("XDG_CACHE_HOME")
    if configured:
        candidate = Path(configured).expanduser()
        if candidate.is_absolute():
            return candidate / "oracle"
    return Path.home() / ".cache" / "oracle"


def _resource_files(root: Path) -> tuple[Path, ...]:
    files = tuple(path for path in sorted(root.rglob("*")) if path.is_file())
    if not files:
        raise RuntimeAssetError(f"Oracle resource directory is empty: {root}")
    for path in files:
        if path.is_symlink():
            raise RuntimeAssetError(f"Oracle resource cannot be a symlink: {path}")
    return files


def _directory_fingerprint(root: Path) -> str:
    digest = sha256()
    for path in _resource_files(root):
        relative = path.relative_to(root).as_posix().encode("utf-8")
        content = path.read_bytes()
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        digest.update(len(content).to_bytes(8, "big"))
        digest.update(content)
    return digest.hexdigest()


def _copy_resource_tree(source: Path, destination: Path) -> None:
    for path in _resource_files(source):
        relative = path.relative_to(source)
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, target)


def _validate_materialized_frontend(source: Path, destination: Path) -> None:
    for path in _resource_files(source):
        target = destination / path.relative_to(source)
        if not target.is_file() or target.is_symlink() or target.read_bytes() != path.read_bytes():
            raise RuntimeAssetError(
                f"Oracle frontend cache is incomplete or modified: {destination}"
            )


def _acquire_preparation_lock(handle: BinaryIO) -> None:
    if sys.platform == "win32":
        while True:
            try:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                return
            except OSError as exc:
                if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                    raise
                time.sleep(0.05)
        return
    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)


def _release_preparation_lock(handle: BinaryIO) -> None:
    if sys.platform == "win32":
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        return
    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
