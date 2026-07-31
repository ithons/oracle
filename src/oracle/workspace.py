from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from sqlalchemy.engine import make_url

from oracle.runtime_assets import runtime_asset_root

if TYPE_CHECKING:
    from oracle.config import Settings

ConfigOrigin = Literal["workspace", "packaged", "explicit"]


class WorkspaceError(ValueError):
    """Raised when a runtime path cannot be bound to a workspace safely."""


@dataclass(frozen=True, slots=True)
class ConfigSource:
    path: Path
    origin: ConfigOrigin


@dataclass(frozen=True, slots=True)
class PackagedAssets:
    root: Path
    default_config: Path
    tool_registry: Path
    agent_roster: Path
    prompts: Path
    experiments: Path
    replays: Path

    @classmethod
    def discover(cls) -> PackagedAssets:
        root = runtime_asset_root().resolve(strict=True)
        return cls(
            root=root,
            default_config=root / "config/default.toml",
            tool_registry=root / "config/tools.toml",
            agent_roster=root / "config/agents.toml",
            prompts=root / "prompts",
            experiments=root / "config/experiments",
            replays=root / "examples/backtests",
        )


@dataclass(frozen=True, slots=True)
class WorkspacePaths:
    root: Path
    database: ConfigSource | None
    blob_store: ConfigSource
    tool_cache: ConfigSource
    experiments: ConfigSource
    replays: ConfigSource
    execution_lease: ConfigSource | None


@dataclass(frozen=True, slots=True)
class RuntimeLayout:
    settings: Settings
    assets: PackagedAssets
    workspace: WorkspacePaths
    settings_config: ConfigSource
    tool_registry: ConfigSource
    agent_roster: ConfigSource
    prompts: ConfigSource


def canonical_workspace_root(
    path: Path | None,
    *,
    create: bool = False,
) -> Path:
    candidate = (path or Path.cwd()).expanduser()
    if create:
        candidate.mkdir(parents=True, exist_ok=True)
    try:
        root = candidate.resolve(strict=True)
    except OSError as exc:
        raise WorkspaceError(f"workspace does not exist: {candidate}") from exc
    if not root.is_dir():
        raise WorkspaceError(f"workspace is not a directory: {root}")
    return root


def explicit_config_source(path: Path, workspace_root: Path) -> ConfigSource:
    return ConfigSource(
        path=_resolve_explicit_path(path, workspace_root),
        origin="explicit",
    )


def default_config_source(
    workspace_root: Path,
    assets: PackagedAssets,
) -> ConfigSource:
    workspace_config = workspace_root / "config/default.toml"
    if _entry_exists(workspace_config, label="workspace settings file"):
        try:
            resolved = workspace_config.resolve(strict=True)
        except OSError as exc:
            raise WorkspaceError(
                f"workspace settings file is unavailable: {workspace_config}"
            ) from exc
        if not resolved.is_relative_to(workspace_root):
            raise WorkspaceError("workspace settings file escapes the workspace")
        if not resolved.is_file():
            raise WorkspaceError(f"workspace settings file is not a file: {resolved}")
        return ConfigSource(resolved, "workspace")
    return ConfigSource(assets.default_config.resolve(strict=True), "packaged")


def resolve_input_source(
    path: Path,
    *,
    workspace_root: Path,
    assets_root: Path,
) -> ConfigSource:
    expanded = path.expanduser()
    if expanded.is_absolute():
        return ConfigSource(expanded.resolve(strict=False), "explicit")
    _reject_parent_escape(expanded, label="configuration input")
    workspace_entry = workspace_root / expanded
    if _entry_exists(workspace_entry, label="workspace configuration input"):
        try:
            workspace_candidate = workspace_entry.resolve(strict=True)
        except OSError as exc:
            raise WorkspaceError(
                f"workspace configuration input is unavailable: {path}"
            ) from exc
        if not workspace_candidate.is_relative_to(workspace_root):
            raise WorkspaceError(f"configuration input escapes the workspace: {path}")
        return ConfigSource(workspace_candidate, "workspace")
    workspace_candidate = workspace_entry.resolve(strict=False)
    packaged_entry = assets_root / expanded
    if _entry_exists(packaged_entry, label="packaged configuration input"):
        try:
            packaged_candidate = packaged_entry.resolve(strict=True)
        except OSError as exc:
            raise WorkspaceError(
                f"packaged configuration input is unavailable: {path}"
            ) from exc
        if not packaged_candidate.is_relative_to(assets_root):
            raise WorkspaceError(f"packaged configuration input escapes its root: {path}")
        return ConfigSource(packaged_candidate, "packaged")
    return ConfigSource(workspace_candidate, "workspace")


def resolve_workspace_state_path(path: Path, workspace_root: Path) -> ConfigSource:
    expanded = path.expanduser()
    if expanded.is_absolute():
        return ConfigSource(expanded.resolve(strict=False), "explicit")
    _reject_parent_escape(expanded, label="workspace state")
    resolved = (workspace_root / expanded).resolve(strict=False)
    if not resolved.is_relative_to(workspace_root):
        raise WorkspaceError(f"workspace state path escapes the workspace: {path}")
    return ConfigSource(resolved, "workspace")


def resolve_sqlite_database(
    database_url: str,
    workspace_root: Path,
) -> tuple[str, ConfigSource | None]:
    try:
        url = make_url(database_url)
    except ValueError as exc:
        raise WorkspaceError(f"invalid database URL: {exc}") from exc
    database = url.database
    if not url.drivername.startswith("sqlite") or database in {None, "", ":memory:"}:
        return database_url, None
    assert database is not None
    uri_flag = url.query.get("uri")
    if (
        database.startswith("file:")
        and isinstance(uri_flag, str)
        and uri_flag.lower() == "true"
    ):
        return database_url, None
    source = resolve_workspace_state_path(Path(database), workspace_root)
    resolved_url = url.set(database=str(source.path)).render_as_string(hide_password=False)
    return resolved_url, source


def workspace_paths(
    *,
    root: Path,
    database: ConfigSource | None,
    blob_store: ConfigSource,
    tool_cache: ConfigSource,
) -> WorkspacePaths:
    execution_lease = (
        ConfigSource(
            database.path.with_name(f"{database.path.name}.execution.lock"),
            database.origin,
        )
        if database is not None
        else None
    )
    return WorkspacePaths(
        root=root,
        database=database,
        blob_store=blob_store,
        tool_cache=tool_cache,
        experiments=ConfigSource(root / "config/experiments", "workspace"),
        replays=ConfigSource(root / "data/replays", "workspace"),
        execution_lease=execution_lease,
    )


def _resolve_explicit_path(path: Path, workspace_root: Path) -> Path:
    expanded = path.expanduser()
    if expanded.is_absolute():
        return expanded.resolve(strict=False)
    _reject_parent_escape(expanded, label="explicit configuration")
    resolved = (workspace_root / expanded).resolve(strict=False)
    if not resolved.is_relative_to(workspace_root):
        raise WorkspaceError(f"explicit configuration escapes the workspace: {path}")
    return resolved


def _reject_parent_escape(path: Path, *, label: str) -> None:
    if ".." in path.parts:
        raise WorkspaceError(f"{label} path cannot contain '..': {path}")


def _entry_exists(path: Path, *, label: str) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise WorkspaceError(f"{label} is unavailable: {path}") from exc
    return True
