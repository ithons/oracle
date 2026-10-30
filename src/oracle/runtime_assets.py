from __future__ import annotations

import json
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from typing import Final
from urllib.parse import urlsplit


class RuntimeAssetError(RuntimeError):
    """Raised when installed Oracle resources are missing or invalid."""


_PACKAGE_ROOT = Path(__file__).resolve().parent
_PACKAGED_ASSET_DIRECTORY: Final = "_assets"
_FRONTEND_MANIFEST: Final = "_oracle-assets.json"
_FRONTEND_MANIFEST_FORMAT: Final = 1
_FRONTEND_BUILD_STAMP: Final = ".oracle-build.json"
_FRONTEND_BUILD_STAMP_FORMAT: Final = 1
_FRONTEND_LOCKFILE: Final = "package-lock.json"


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


def frontend_dist_dir() -> Path:
    """Return the expected location of the precompiled browser application."""
    return runtime_asset_root() / "web" / "dist"


def validated_frontend_dist_dir() -> Path:
    """Return the precompiled browser application after verifying its contents."""
    root = frontend_dist_dir()
    if source_checkout_root() is not None and not (root / _FRONTEND_MANIFEST).exists():
        _validate_unmanifested_frontend_dist(root)
    else:
        _validate_frontend_dist(root)
    # A source checkout once served a dist built before its latest client edits.
    if (root.parent / "src").is_dir():
        _validate_build_stamp(root.parent)
    return root


def frontend_source_hash(web_root: Path) -> str:
    """Digest of web/src and the lockfile; web/scripts/stamp-build.mjs computes the same one."""
    sources = [_FRONTEND_LOCKFILE] + [
        path.relative_to(web_root).as_posix()
        for path in (web_root / "src").rglob("*")
        if path.is_file()
    ]
    lines = "".join(
        f"{relative}\n{sha256((web_root / relative).read_bytes()).hexdigest()}\n"
        for relative in sorted(sources)
    )
    return sha256(lines.encode("utf-8")).hexdigest()


def _validate_build_stamp(web_root: Path) -> None:
    stamp_path = web_root / "dist" / _FRONTEND_BUILD_STAMP
    rebuild = f"run npm run build in {web_root}"
    try:
        payload: object = json.loads(stamp_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise RuntimeAssetError(f"Oracle browser build has no source stamp; {rebuild}") from exc
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeAssetError(f"Oracle browser build stamp is invalid; {rebuild}") from exc
    if not isinstance(payload, dict) or payload.get("format") != _FRONTEND_BUILD_STAMP_FORMAT:
        raise RuntimeAssetError(f"Oracle browser build stamp is invalid; {rebuild}")
    try:
        current = frontend_source_hash(web_root)
    except OSError as exc:
        raise RuntimeAssetError(f"Oracle browser sources are unreadable; {rebuild}") from exc
    if payload.get("source_sha256") != current:
        raise RuntimeAssetError(f"Oracle browser build is older than its sources; {rebuild}")


def _validate_unmanifested_frontend_dist(root: Path) -> None:
    try:
        if not root.is_dir() or root.is_symlink():
            raise RuntimeAssetError(f"Oracle browser assets are missing: {root}")
        files = _frontend_files(root)
        _validate_frontend_index(root, set(files))
    except RuntimeAssetError:
        raise
    except OSError as exc:
        raise RuntimeAssetError(f"Oracle browser assets are unreadable: {root}") from exc


def _validate_frontend_dist(root: Path) -> None:
    manifest_path = root / _FRONTEND_MANIFEST
    try:
        if not root.is_dir() or root.is_symlink():
            raise RuntimeAssetError(f"Oracle browser assets are missing: {root}")
        manifest = _load_frontend_manifest(manifest_path)
        files = _frontend_files(root)
        if set(files) != set(manifest):
            raise RuntimeAssetError(
                f"Oracle browser asset manifest does not match the compiled files: {root}"
            )
        for relative, expected_digest in manifest.items():
            actual_digest = sha256(files[relative].read_bytes()).hexdigest()
            if actual_digest != expected_digest:
                raise RuntimeAssetError(f"Oracle browser asset failed verification: {relative}")
        _validate_frontend_index(root, set(manifest))
    except RuntimeAssetError:
        raise
    except OSError as exc:
        raise RuntimeAssetError(f"Oracle browser assets are unreadable: {root}") from exc


def _load_frontend_manifest(path: Path) -> dict[str, str]:
    if not path.is_file() or path.is_symlink():
        raise RuntimeAssetError(f"Oracle browser asset manifest is missing: {path}")
    try:
        payload: object = json.loads(path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeAssetError(f"Oracle browser asset manifest is invalid: {path}") from exc
    if not isinstance(payload, dict) or payload.get("format") != _FRONTEND_MANIFEST_FORMAT:
        raise RuntimeAssetError(f"Oracle browser asset manifest is invalid: {path}")
    raw_files = payload.get("files")
    if not isinstance(raw_files, dict) or not raw_files:
        raise RuntimeAssetError(f"Oracle browser asset manifest is invalid: {path}")
    manifest: dict[str, str] = {}
    for raw_relative, raw_digest in raw_files.items():
        if not isinstance(raw_relative, str) or not _safe_frontend_relative_path(raw_relative):
            raise RuntimeAssetError(f"Oracle browser asset manifest is invalid: {path}")
        if (
            not isinstance(raw_digest, str)
            or len(raw_digest) != 64
            or any(character not in "0123456789abcdef" for character in raw_digest)
        ):
            raise RuntimeAssetError(f"Oracle browser asset manifest is invalid: {path}")
        manifest[raw_relative] = raw_digest
    return manifest


def _frontend_files(root: Path) -> dict[str, Path]:
    files: dict[str, Path] = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise RuntimeAssetError(f"Oracle browser assets contain a symlink: {path}")
        if not path.is_file():
            continue
        relative = path.relative_to(root).as_posix()
        if relative == _FRONTEND_MANIFEST:
            continue
        if not _safe_frontend_relative_path(relative):
            raise RuntimeAssetError(f"Oracle browser asset path is invalid: {relative}")
        if path.stat().st_size == 0:
            raise RuntimeAssetError(f"Oracle browser asset is empty: {relative}")
        files[relative] = path
    if not files:
        raise RuntimeAssetError(f"Oracle browser asset directory is empty: {root}")
    return files


def _safe_frontend_relative_path(value: str) -> bool:
    path = PurePosixPath(value)
    return (
        bool(value)
        and not path.is_absolute()
        and ".." not in path.parts
        and value == path.as_posix()
    )


def _validate_frontend_index(root: Path, available_files: set[str]) -> None:
    if "index.html" not in available_files:
        raise RuntimeAssetError("Oracle browser assets have no index.html")
    index = root / "index.html"
    try:
        content = index.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise RuntimeAssetError("Oracle browser index is not valid UTF-8") from exc
    parser = _FrontendReferenceParser()
    parser.feed(content)
    references = parser.references
    if not any(reference.endswith(".js") for reference in references):
        raise RuntimeAssetError("Oracle browser index has no compiled JavaScript entrypoint")
    if not any(reference.endswith(".css") for reference in references):
        raise RuntimeAssetError("Oracle browser index has no compiled stylesheet")
    missing = sorted(reference for reference in references if reference not in available_files)
    if missing:
        raise RuntimeAssetError(f"Oracle browser index references a missing asset: {missing[0]}")


class _FrontendReferenceParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.references: set[str] = set()

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        attribute_name = "src" if tag == "script" else "href" if tag == "link" else None
        if attribute_name is None:
            return
        attributes = dict(attrs)
        value = attributes.get(attribute_name)
        if value is None:
            return
        parsed = urlsplit(value)
        if parsed.scheme or parsed.netloc:
            return
        relative = parsed.path.removeprefix("/")
        if relative.startswith("assets/") and _safe_frontend_relative_path(relative):
            self.references.add(relative)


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
