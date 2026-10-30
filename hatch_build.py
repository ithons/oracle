from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from typing import Any, Final
from urllib.parse import urlsplit

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_MANIFEST_NAME: Final = "_oracle-assets.json"
_MANIFEST_FORMAT: Final = 1
_REQUIRED_SOURCE_PATHS: Final = (
    "package.json",
    "package-lock.json",
    "index.html",
    "vite.config.ts",
    "playwright.config.ts",
    "tsconfig.json",
    "tsconfig.app.json",
    "tsconfig.node.json",
    "tsconfig.e2e.json",
    "src",
    "e2e",
    "scripts",
)


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        if self.target_name != "wheel":
            return
        temporary = tempfile.TemporaryDirectory(prefix="oracle-frontend-build-")
        self._frontend_temporary = temporary
        web_root = Path(temporary.name) / "web"
        _copy_frontend_source(Path(self.root) / "web", web_root)
        _run_npm(web_root, ("ci", "--include=dev"))
        _run_npm(web_root, ("run", "build"))
        dist = web_root / "dist"
        _write_asset_manifest(dist)
        _validate_compiled_dist(dist)
        force_include = build_data.get("force_include")
        if not isinstance(force_include, dict):
            raise RuntimeError("Hatch did not provide a force_include build mapping")
        force_include[str(dist)] = "oracle/_assets/web/dist"

    def finalize(
        self,
        version: str,
        build_data: dict[str, Any],
        artifact_path: str,
    ) -> None:
        temporary = getattr(self, "_frontend_temporary", None)
        if temporary is not None:
            temporary.cleanup()
            self._frontend_temporary = None


def _copy_frontend_source(source: Path, destination: Path) -> None:
    if not source.is_dir() or source.is_symlink():
        raise RuntimeError(f"Oracle frontend source directory is missing: {source}")
    destination.mkdir(parents=True)
    for relative in _REQUIRED_SOURCE_PATHS:
        _copy_source_path(source / relative, destination / relative)
    optional_public = source / "public"
    if optional_public.exists():
        _copy_source_path(optional_public, destination / "public")


def _copy_source_path(source: Path, destination: Path) -> None:
    if not source.exists():
        raise RuntimeError(f"Oracle frontend build input is missing: {source}")
    candidates = (source, *source.rglob("*")) if source.is_dir() else (source,)
    symlink = next((path for path in candidates if path.is_symlink()), None)
    if symlink is not None:
        raise RuntimeError(f"Oracle frontend build input cannot be a symlink: {symlink}")
    if source.is_dir():
        shutil.copytree(source, destination)
    elif source.is_file():
        shutil.copy2(source, destination)
    else:
        raise RuntimeError(f"Oracle frontend build input is not a regular file: {source}")


def _run_npm(web_root: Path, arguments: tuple[str, ...]) -> None:
    command = ("npm", *arguments)
    try:
        subprocess.run(command, cwd=web_root, check=True)
    except FileNotFoundError as exc:
        raise RuntimeError("npm is required to build Oracle's browser assets") from exc
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"Oracle frontend build failed: {' '.join(command)}") from exc


def _write_asset_manifest(dist: Path) -> None:
    files = _compiled_files(dist)
    _validate_index(dist, set(files))
    payload = {
        "format": _MANIFEST_FORMAT,
        "files": {
            relative: sha256(path.read_bytes()).hexdigest()
            for relative, path in sorted(files.items())
        },
    }
    (dist / _MANIFEST_NAME).write_text(
        f"{json.dumps(payload, sort_keys=True, separators=(',', ':'))}\n",
        encoding="utf-8",
    )


def _validate_compiled_dist(dist: Path) -> None:
    manifest_path = dist / _MANIFEST_NAME
    if not manifest_path.is_file() or manifest_path.is_symlink():
        raise RuntimeError(f"Oracle frontend build did not produce a manifest: {manifest_path}")
    try:
        payload: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Oracle frontend asset manifest is invalid: {manifest_path}") from exc
    if not isinstance(payload, dict) or payload.get("format") != _MANIFEST_FORMAT:
        raise RuntimeError(f"Oracle frontend asset manifest is invalid: {manifest_path}")
    raw_files = payload.get("files")
    if not isinstance(raw_files, dict) or not raw_files:
        raise RuntimeError(f"Oracle frontend asset manifest is invalid: {manifest_path}")
    files = _compiled_files(dist)
    if set(raw_files) != set(files):
        raise RuntimeError("Oracle frontend asset manifest does not match the compiled files")
    for relative, path in files.items():
        digest = raw_files.get(relative)
        if not isinstance(digest, str) or sha256(path.read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"Oracle frontend asset failed verification: {relative}")
    _validate_index(dist, set(files))


def _compiled_files(dist: Path) -> dict[str, Path]:
    if not dist.is_dir() or dist.is_symlink():
        raise RuntimeError(f"Oracle frontend build did not produce a dist directory: {dist}")
    files: dict[str, Path] = {}
    for path in sorted(dist.rglob("*")):
        if path.is_symlink():
            raise RuntimeError(f"Oracle frontend output cannot contain a symlink: {path}")
        if not path.is_file():
            continue
        relative = path.relative_to(dist).as_posix()
        if relative == _MANIFEST_NAME:
            continue
        if not _safe_relative_path(relative):
            raise RuntimeError(f"Oracle frontend output path is invalid: {relative}")
        if path.stat().st_size == 0:
            raise RuntimeError(f"Oracle frontend output is empty: {relative}")
        files[relative] = path
    if not files:
        raise RuntimeError(f"Oracle frontend build produced no files: {dist}")
    return files


def _validate_index(dist: Path, files: set[str]) -> None:
    if "index.html" not in files:
        raise RuntimeError("Oracle frontend build did not produce index.html")
    try:
        content = (dist / "index.html").read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise RuntimeError("Oracle frontend index is not valid UTF-8") from exc
    parser = _FrontendReferenceParser()
    parser.feed(content)
    references = parser.references
    if not any(reference.endswith(".js") for reference in references):
        raise RuntimeError("Oracle frontend index has no compiled JavaScript entrypoint")
    if not any(reference.endswith(".css") for reference in references):
        raise RuntimeError("Oracle frontend index has no compiled stylesheet")
    missing = sorted(references - files)
    if missing:
        raise RuntimeError(f"Oracle frontend index references a missing asset: {missing[0]}")


def _safe_relative_path(value: str) -> bool:
    path = PurePosixPath(value)
    return (
        bool(value)
        and not path.is_absolute()
        and ".." not in path.parts
        and value == path.as_posix()
    )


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
        value = dict(attrs).get(attribute_name)
        if value is None:
            return
        parsed = urlsplit(value)
        if parsed.scheme or parsed.netloc:
            return
        relative = parsed.path.removeprefix("/")
        if relative.startswith("assets/") and _safe_relative_path(relative):
            self.references.add(relative)
