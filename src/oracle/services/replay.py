from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, cast

from oracle.core.types import JsonValue, OracleModel
from oracle.evaluation.backtest import (
    MAX_REPLAY_DATASET_BYTES,
    MAX_REPLAY_DATASET_RECORDS,
    MAX_REPLAY_RECORD_BYTES,
    MAX_REPLAY_SHARD_BYTES,
    BacktestDataset,
    BacktestDatasetManifest,
    BacktestDatasetValidationIssue,
    BacktestProgress,
    BacktestSummary,
    load_backtest_dataset_bundle,
    run_backtest,
    validate_backtest_dataset,
)
from oracle.persistence.blob_store import BlobStore
from oracle.runtime_assets import runtime_asset_root

REPLAY_MODE: Final = "deterministic_pipeline_replay"
REPLAY_EXECUTION_NOTICE: Final = (
    "Deterministic pipeline replay only. No live Gemini, Firecrawl, or network calls."
)
MAX_REPLAY_MANIFEST_BYTES: Final = 1024 * 1024

type ReplaySourceKind = Literal["jsonl", "manifest", "directory"]


class ReplayCatalogError(ValueError):
    pass


class ReplayDatasetInvalidError(ReplayCatalogError):
    pass


class ReplayDatasetChangedError(ReplayCatalogError):
    pass


@dataclass(frozen=True, slots=True)
class ReplayCatalogRoot:
    namespace: str
    relative_path: Path


DEFAULT_REPLAY_CATALOG_ROOTS: Final = (
    ReplayCatalogRoot(namespace="examples", relative_path=Path("examples/backtests")),
    ReplayCatalogRoot(namespace="replays", relative_path=Path("data/replays")),
)
PACKAGED_REPLAY_CATALOG_ROOTS: Final = (DEFAULT_REPLAY_CATALOG_ROOTS[0],)
WORKSPACE_REPLAY_CATALOG_ROOTS: Final = (DEFAULT_REPLAY_CATALOG_ROOTS[1],)


class ReplayDatasetValidation(OracleModel):
    valid: bool
    total_records: int
    scored_records: int
    byte_count: int
    issues: tuple[BacktestDatasetValidationIssue, ...] = ()


class ReplayCatalogEntry(OracleModel):
    catalog_id: str
    source_kind: ReplaySourceKind
    source_path: str
    dataset_id: str | None = None
    content_hash: str | None = None
    name: str
    description: str | None = None
    source: str | None = None
    temporal_policy: str | None = None
    tags: tuple[str, ...] = ()
    validation: ReplayDatasetValidation
    dataset_byte_limit: int = MAX_REPLAY_DATASET_BYTES
    dataset_record_limit: int = MAX_REPLAY_DATASET_RECORDS
    shard_byte_limit: int = MAX_REPLAY_SHARD_BYTES
    record_byte_limit: int = MAX_REPLAY_RECORD_BYTES
    manifest_byte_limit: int = MAX_REPLAY_MANIFEST_BYTES


class ReplayPreflight(OracleModel):
    dataset: ReplayCatalogEntry
    ready: bool
    blockers: tuple[str, ...]
    mode: Literal["deterministic_pipeline_replay"] = REPLAY_MODE
    execution_notice: str = REPLAY_EXECUTION_NOTICE
    uses_live_gemini: Literal[False] = False
    uses_firecrawl: Literal[False] = False
    uses_network: Literal[False] = False
    firecrawl_credit_ceiling: Literal[0] = 0


class ReplayExecutionResult(OracleModel):
    catalog_id: str
    dataset_id: str
    content_hash: str
    mode: Literal["deterministic_pipeline_replay"] = REPLAY_MODE
    summary_artifact_hash: str
    summary_artifact_byte_count: int
    summary_payload: dict[str, JsonValue]
    summary: BacktestSummary


@dataclass(frozen=True, slots=True)
class _ReplayCandidate:
    catalog_id: str
    source_kind: ReplaySourceKind
    path: Path
    root: Path
    boundary_root: Path
    manifest: BacktestDatasetManifest | None = None
    record_paths: tuple[Path, ...] | None = None
    discovery_error: str | None = None


@dataclass(frozen=True, slots=True)
class _PreparedReplay:
    entry: ReplayCatalogEntry
    dataset: BacktestDataset | None


class ReplayCatalog:
    def __init__(
        self,
        repository_root: Path | None = None,
        *,
        workspace_root: Path | None = None,
        roots: tuple[ReplayCatalogRoot, ...] = DEFAULT_REPLAY_CATALOG_ROOTS,
    ) -> None:
        self._repository_root = (repository_root or runtime_asset_root()).resolve(strict=True)
        if not self._repository_root.is_dir():
            raise ReplayCatalogError("replay repository root must be a directory")
        self._workspace_root = (
            workspace_root.resolve(strict=True) if workspace_root is not None else None
        )
        if self._workspace_root is not None and not self._workspace_root.is_dir():
            raise ReplayCatalogError("replay workspace root must be a directory")
        if self._workspace_root is None:
            self._bound_roots = tuple((self._repository_root, root) for root in roots)
        else:
            if roots != DEFAULT_REPLAY_CATALOG_ROOTS:
                raise ReplayCatalogError(
                    "custom replay roots cannot be combined with a workspace overlay"
                )
            self._bound_roots = (
                *((self._repository_root, root) for root in PACKAGED_REPLAY_CATALOG_ROOTS),
                *((self._workspace_root, root) for root in WORKSPACE_REPLAY_CATALOG_ROOTS),
            )
        _validate_catalog_root_configuration(self._bound_roots)

    def list_datasets(self) -> tuple[ReplayCatalogEntry, ...]:
        return tuple(self._prepare(candidate).entry for candidate in self._discover_candidates())

    def inspect(self, catalog_id: str) -> ReplayCatalogEntry:
        candidate = self._candidate(catalog_id)
        return self._prepare(candidate).entry

    def _load_for_execution(self, catalog_id: str) -> _PreparedReplay:
        return self._prepare(self._candidate(catalog_id))

    def _candidate(self, catalog_id: str) -> _ReplayCandidate:
        candidates = {candidate.catalog_id: candidate for candidate in self._discover_candidates()}
        candidate = candidates.get(catalog_id)
        if candidate is None:
            raise ReplayCatalogError(f"unknown replay catalog ID: {catalog_id}")
        return candidate

    def _discover_candidates(self) -> tuple[_ReplayCandidate, ...]:
        candidates: list[_ReplayCandidate] = []
        for boundary_root, configured_root in self._bound_roots:
            root = _resolve_catalog_root(boundary_root, configured_root)
            if root is None:
                continue
            candidates.extend(
                _discover_root_candidates(
                    configured_root,
                    root,
                    boundary_root=boundary_root,
                )
            )
        return _deduplicate_candidates(tuple(candidates))

    def _prepare(self, candidate: _ReplayCandidate) -> _PreparedReplay:
        try:
            if candidate.discovery_error is not None:
                raise ReplayCatalogError(candidate.discovery_error)
            record_paths = _candidate_record_paths(candidate)
            dataset = load_backtest_dataset_bundle(candidate.path)
            loaded_paths = tuple(
                _resolve_record_file(Path(path), candidate.root)
                for path in dataset.metadata.record_files
            )
            if loaded_paths != record_paths:
                raise ReplayCatalogError("dataset record files changed during validation")
            safe_dataset = _with_repository_relative_paths(
                dataset,
                repository_root=candidate.boundary_root,
            )
            validation = validate_backtest_dataset(safe_dataset)
            entry = _entry_from_dataset(
                candidate,
                safe_dataset,
                validation_issues=validation.issues,
                valid=validation.valid,
                total_records=validation.total_records,
                scored_records=validation.scored_records,
                byte_count=sum(path.stat().st_size for path in record_paths),
                repository_root=candidate.boundary_root,
            )
            return _PreparedReplay(entry=entry, dataset=safe_dataset)
        except (OSError, ValueError, tomllib.TOMLDecodeError) as exc:
            issue = BacktestDatasetValidationIssue(
                severity="error",
                message=_safe_error_message(exc, candidate.boundary_root),
            )
            return _PreparedReplay(
                entry=_invalid_entry(
                    candidate,
                    issue=issue,
                    repository_root=candidate.boundary_root,
                ),
                dataset=None,
            )


class ReplayService:
    def __init__(
        self,
        *,
        catalog: ReplayCatalog,
        blob_store: BlobStore,
    ) -> None:
        self._catalog = catalog
        self._blob_store = blob_store

    def list_datasets(self) -> tuple[ReplayCatalogEntry, ...]:
        return self._catalog.list_datasets()

    def preflight(self, catalog_id: str) -> ReplayPreflight:
        entry = self._catalog.inspect(catalog_id)
        blockers = tuple(
            issue.message for issue in entry.validation.issues if issue.severity == "error"
        )
        if entry.content_hash is None and not blockers:
            blockers = ("dataset has no content fingerprint",)
        return ReplayPreflight(
            dataset=entry,
            ready=entry.validation.valid and entry.content_hash is not None,
            blockers=blockers,
        )

    async def execute(
        self,
        catalog_id: str,
        *,
        expected_content_hash: str,
        on_progress: Callable[[BacktestProgress], None] | None = None,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ReplayExecutionResult:
        prepared = self._catalog._load_for_execution(catalog_id)
        entry = prepared.entry
        if not entry.validation.valid or prepared.dataset is None:
            errors = "; ".join(
                issue.message for issue in entry.validation.issues if issue.severity == "error"
            )
            raise ReplayDatasetInvalidError(
                f"replay dataset {catalog_id!r} is invalid: {errors or 'validation failed'}"
            )
        if entry.content_hash is None:
            raise ReplayDatasetInvalidError(
                f"replay dataset {catalog_id!r} has no content fingerprint"
            )
        if entry.content_hash != expected_content_hash:
            raise ReplayDatasetChangedError(
                f"replay dataset {catalog_id!r} changed after preflight"
            )

        summary = await run_backtest(
            prepared.dataset.records,
            blob_store=self._blob_store,
            dataset=prepared.dataset.metadata,
            on_progress=on_progress,
            is_cancelled=is_cancelled,
        )
        payload = cast(dict[str, JsonValue], summary.model_dump(mode="json"))
        artifact_hash = self._blob_store.put_json(payload)
        return ReplayExecutionResult(
            catalog_id=catalog_id,
            dataset_id=entry.dataset_id or prepared.dataset.metadata.dataset_id,
            content_hash=entry.content_hash,
            summary_artifact_hash=artifact_hash,
            summary_artifact_byte_count=self._blob_store.byte_count(artifact_hash),
            summary_payload=payload,
            summary=summary,
        )


def _validate_catalog_root_configuration(
    bound_roots: tuple[tuple[Path, ReplayCatalogRoot], ...],
) -> None:
    namespaces: set[str] = set()
    for repository_root, root in bound_roots:
        if not root.namespace or ":" in root.namespace or "/" in root.namespace:
            raise ReplayCatalogError(f"invalid replay catalog namespace: {root.namespace!r}")
        if root.namespace in namespaces:
            raise ReplayCatalogError(f"duplicate replay catalog namespace: {root.namespace}")
        namespaces.add(root.namespace)
        if root.relative_path.is_absolute() or ".." in root.relative_path.parts:
            raise ReplayCatalogError(
                f"replay catalog root must be repository-relative: {root.relative_path}"
            )
        configured_path = repository_root / root.relative_path
        if configured_path.exists() or configured_path.is_symlink():
            _resolve_catalog_root(repository_root, root)


def _resolve_catalog_root(
    repository_root: Path,
    configured_root: ReplayCatalogRoot,
) -> Path | None:
    path = repository_root / configured_root.relative_path
    if path.is_symlink():
        raise ReplayCatalogError(f"replay catalog root cannot be a symlink: {path}")
    if not path.exists():
        return None
    resolved = path.resolve(strict=True)
    if not resolved.is_dir() or not resolved.is_relative_to(repository_root):
        raise ReplayCatalogError(
            f"replay catalog root escapes the repository: {configured_root.relative_path}"
        )
    return resolved


def _discover_root_candidates(
    configured_root: ReplayCatalogRoot,
    root: Path,
    *,
    boundary_root: Path,
) -> tuple[_ReplayCandidate, ...]:
    directories: list[tuple[Path, tuple[Path, ...], tuple[Path, ...]]] = []
    manifests: list[_ReplayCandidate] = []
    consumed_record_paths: set[Path] = set()
    reserved_directories: set[Path] = set()

    for current_raw, directory_names, file_names in os.walk(root, followlinks=False):
        current = Path(current_raw)
        directory_names[:] = [
            name for name in sorted(directory_names) if not (current / name).is_symlink()
        ]
        all_files = tuple(current / name for name in sorted(file_names))
        jsonl_files = tuple(
            path for path in all_files if path.suffix.lower() == ".jsonl" and not path.is_symlink()
        )
        manifest_files = tuple(path for path in all_files if _is_manifest_candidate(path))
        directories.append((current, jsonl_files, manifest_files))
        if manifest_files:
            reserved_directories.add(current)
        for manifest_path in manifest_files:
            candidate = _manifest_candidate(
                configured_root,
                root,
                manifest_path,
                boundary_root=boundary_root,
            )
            manifests.append(candidate)
            if candidate.record_paths is not None:
                consumed_record_paths.update(candidate.record_paths)

    candidates: list[_ReplayCandidate] = list(manifests)
    for directory, jsonl_files, manifest_files in directories:
        if manifest_files or directory in reserved_directories:
            continue
        remaining = tuple(path for path in jsonl_files if path not in consumed_record_paths)
        if not remaining:
            continue
        if len(remaining) == 1 or len(remaining) != len(jsonl_files):
            candidates.extend(
                _file_candidate(
                    configured_root,
                    root,
                    path,
                    boundary_root=boundary_root,
                )
                for path in remaining
            )
            continue
        candidates.append(
            _ReplayCandidate(
                catalog_id=_catalog_id(configured_root, directory, root),
                source_kind="directory",
                path=directory,
                root=root,
                boundary_root=boundary_root,
                record_paths=remaining,
            )
        )
    return tuple(candidates)


def _is_manifest_candidate(path: Path) -> bool:
    if path.suffix.lower() not in {".json", ".toml"}:
        return False
    if path.name.lower() in {"manifest.json", "manifest.toml"}:
        return True
    try:
        raw = _read_manifest_mapping(path)
    except (OSError, ValueError, json.JSONDecodeError, tomllib.TOMLDecodeError):
        return False
    return "record_files" in raw


def _manifest_candidate(
    configured_root: ReplayCatalogRoot,
    root: Path,
    path: Path,
    *,
    boundary_root: Path,
) -> _ReplayCandidate:
    logical_path = path.parent if path.name.lower() in {"manifest.json", "manifest.toml"} else path
    catalog_id = _catalog_id(configured_root, logical_path, root)
    try:
        manifest = BacktestDatasetManifest.model_validate(_read_manifest_mapping(path))
        record_paths = tuple(
            _resolve_manifest_record_file(record_file, manifest_path=path, root=root)
            for record_file in manifest.record_files
        )
        if len(set(record_paths)) != len(record_paths):
            raise ReplayCatalogError("manifest contains duplicate record files")
        return _ReplayCandidate(
            catalog_id=catalog_id,
            source_kind="manifest",
            path=path,
            root=root,
            boundary_root=boundary_root,
            manifest=manifest,
            record_paths=record_paths,
        )
    except (OSError, ValueError, json.JSONDecodeError, tomllib.TOMLDecodeError) as exc:
        return _ReplayCandidate(
            catalog_id=catalog_id,
            source_kind="manifest",
            path=path,
            root=root,
            boundary_root=boundary_root,
            discovery_error=str(exc),
        )


def _file_candidate(
    configured_root: ReplayCatalogRoot,
    root: Path,
    path: Path,
    *,
    boundary_root: Path,
) -> _ReplayCandidate:
    return _ReplayCandidate(
        catalog_id=_catalog_id(configured_root, path, root),
        source_kind="jsonl",
        path=path,
        root=root,
        boundary_root=boundary_root,
        record_paths=(path,),
    )


def _catalog_id(configured_root: ReplayCatalogRoot, path: Path, root: Path) -> str:
    relative = path.relative_to(root).as_posix()
    if relative == ".":
        return configured_root.namespace
    return f"{configured_root.namespace}:{relative}"


def _deduplicate_candidates(
    candidates: tuple[_ReplayCandidate, ...],
) -> tuple[_ReplayCandidate, ...]:
    by_id: dict[str, _ReplayCandidate] = {}
    identities: set[tuple[Path, ...]] = set()
    ordered = sorted(candidates, key=_candidate_priority)
    for candidate in ordered:
        existing = by_id.get(candidate.catalog_id)
        if existing is not None:
            if existing.boundary_root != candidate.boundary_root:
                raise ReplayCatalogError(
                    f"replay catalog ID collision across roots: {candidate.catalog_id}"
                )
            if (
                existing.record_paths == candidate.record_paths
                and existing.record_paths is not None
            ):
                continue
            by_id[candidate.catalog_id] = _ReplayCandidate(
                catalog_id=candidate.catalog_id,
                source_kind=existing.source_kind,
                path=existing.path,
                root=existing.root,
                boundary_root=existing.boundary_root,
                discovery_error=(
                    f"multiple dataset sources map to catalog ID {candidate.catalog_id!r}"
                ),
            )
            continue
        if candidate.record_paths is not None and candidate.record_paths in identities:
            continue
        by_id[candidate.catalog_id] = candidate
        if candidate.record_paths is not None:
            identities.add(candidate.record_paths)
    return tuple(by_id[catalog_id] for catalog_id in sorted(by_id))


def _candidate_priority(candidate: _ReplayCandidate) -> tuple[int, str, str]:
    priorities = {
        "manifest": 0,
        "directory": 1,
        "jsonl": 2,
    }
    manifest_preference = ""
    if candidate.source_kind == "manifest":
        manifest_preference = "0" if candidate.path.suffix.lower() == ".toml" else "1"
    return priorities[candidate.source_kind], candidate.catalog_id, manifest_preference


def _candidate_record_paths(candidate: _ReplayCandidate) -> tuple[Path, ...]:
    if candidate.source_kind == "manifest":
        manifest = BacktestDatasetManifest.model_validate(_read_manifest_mapping(candidate.path))
        paths = tuple(
            _resolve_manifest_record_file(
                record_file,
                manifest_path=candidate.path,
                root=candidate.root,
            )
            for record_file in manifest.record_files
        )
    elif candidate.source_kind == "directory":
        paths = tuple(sorted(candidate.path.glob("*.jsonl")))
        paths = tuple(_resolve_record_file(path, candidate.root) for path in paths)
    else:
        paths = (_resolve_record_file(candidate.path, candidate.root),)
    if not paths:
        raise ReplayCatalogError("dataset has no JSONL record files")
    if len(set(paths)) != len(paths):
        raise ReplayCatalogError("dataset contains duplicate record files")
    return paths


def _read_manifest_mapping(path: Path) -> dict[str, object]:
    if path.is_symlink():
        raise ReplayCatalogError("replay manifests cannot be symlinks")
    try:
        with path.open("rb") as handle:
            raw = handle.read(MAX_REPLAY_MANIFEST_BYTES + 1)
    except OSError as exc:
        raise ReplayCatalogError(f"cannot read replay manifest: {path}") from exc
    if len(raw) > MAX_REPLAY_MANIFEST_BYTES:
        raise ReplayCatalogError(
            f"replay manifest exceeds {MAX_REPLAY_MANIFEST_BYTES} bytes: {path}"
        )
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ReplayCatalogError(f"replay manifest is not valid UTF-8: {path}") from exc
    if path.suffix.lower() == ".json":
        value = json.loads(text)
    elif path.suffix.lower() == ".toml":
        value = tomllib.loads(text)
    else:
        raise ReplayCatalogError(f"unsupported replay manifest type: {path}")
    if not isinstance(value, dict):
        raise ReplayCatalogError(f"replay manifest must contain an object: {path}")
    return cast(dict[str, object], value)


def _resolve_manifest_record_file(
    record_file: Path,
    *,
    manifest_path: Path,
    root: Path,
) -> Path:
    if record_file.is_absolute():
        raise ReplayCatalogError("manifest record files must be relative paths")
    if ".." in record_file.parts:
        raise ReplayCatalogError("manifest record files cannot contain path traversal")
    return _resolve_record_file(manifest_path.parent / record_file, root)


def _resolve_record_file(path: Path, root: Path) -> Path:
    if path.is_symlink():
        raise ReplayCatalogError("replay record files cannot be symlinks")
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise ReplayCatalogError(f"replay record file does not exist: {path}") from exc
    if not resolved.is_file() or resolved.suffix.lower() != ".jsonl":
        raise ReplayCatalogError(f"replay record file must be JSONL: {path}")
    if not resolved.is_relative_to(root):
        raise ReplayCatalogError("replay record file escapes its catalog root")
    relative = resolved.relative_to(root)
    current = root
    for part in relative.parts:
        current /= part
        if current.is_symlink():
            raise ReplayCatalogError("replay record paths cannot cross symlinks")
    return resolved


def _with_repository_relative_paths(
    dataset: BacktestDataset,
    *,
    repository_root: Path,
) -> BacktestDataset:
    metadata = dataset.metadata.model_copy(
        update={
            "source_path": _relative_display_path(
                Path(dataset.metadata.source_path), repository_root
            ),
            "record_files": tuple(
                _relative_display_path(Path(path), repository_root)
                for path in dataset.metadata.record_files
            ),
        }
    )
    return dataset.model_copy(update={"metadata": metadata})


def _entry_from_dataset(
    candidate: _ReplayCandidate,
    dataset: BacktestDataset,
    *,
    validation_issues: tuple[BacktestDatasetValidationIssue, ...],
    valid: bool,
    total_records: int,
    scored_records: int,
    byte_count: int,
    repository_root: Path,
) -> ReplayCatalogEntry:
    metadata = dataset.metadata
    return ReplayCatalogEntry(
        catalog_id=candidate.catalog_id,
        source_kind=candidate.source_kind,
        source_path=_relative_display_path(candidate.path, repository_root),
        dataset_id=metadata.dataset_id,
        content_hash=metadata.content_hash,
        name=metadata.name or candidate.path.stem,
        description=metadata.description,
        source=metadata.source,
        temporal_policy=metadata.temporal_policy,
        tags=metadata.tags,
        validation=ReplayDatasetValidation(
            valid=valid,
            total_records=total_records,
            scored_records=scored_records,
            byte_count=byte_count,
            issues=validation_issues,
        ),
    )


def _invalid_entry(
    candidate: _ReplayCandidate,
    *,
    issue: BacktestDatasetValidationIssue,
    repository_root: Path,
) -> ReplayCatalogEntry:
    manifest = candidate.manifest
    byte_count = 0
    if candidate.record_paths is not None:
        for path in candidate.record_paths:
            with suppress(OSError):
                byte_count += path.stat().st_size
    return ReplayCatalogEntry(
        catalog_id=candidate.catalog_id,
        source_kind=candidate.source_kind,
        source_path=_relative_display_path(candidate.path, repository_root),
        dataset_id=manifest.dataset_id if manifest is not None else None,
        name=(manifest.name if manifest is not None else None) or candidate.path.stem,
        description=manifest.description if manifest is not None else None,
        source=manifest.source if manifest is not None else None,
        temporal_policy=manifest.temporal_policy if manifest is not None else None,
        tags=manifest.tags if manifest is not None else (),
        validation=ReplayDatasetValidation(
            valid=False,
            total_records=0,
            scored_records=0,
            byte_count=byte_count,
            issues=(issue,),
        ),
    )


def _relative_display_path(path: Path, repository_root: Path) -> str:
    try:
        return path.resolve(strict=False).relative_to(repository_root).as_posix()
    except ValueError:
        return path.name


def _safe_error_message(exc: BaseException, repository_root: Path) -> str:
    message = str(exc).strip() or type(exc).__name__
    return message.replace(str(repository_root), ".")
