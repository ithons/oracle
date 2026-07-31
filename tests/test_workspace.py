from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from typer.testing import CliRunner

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.cli import main as cli_main
from oracle.config import load_runtime_layout
from oracle.runtime_assets import runtime_asset_root
from oracle.workspace import WorkspaceError


def test_workspace_resolution_is_independent_of_process_directory(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    workspace = tmp_path / "workspace"
    unrelated = tmp_path / "unrelated"
    workspace.mkdir()
    unrelated.mkdir()
    monkeypatch.chdir(unrelated)

    layout = load_runtime_layout(workspace=workspace)

    assert layout.workspace.root == workspace.resolve()
    assert layout.settings.database.url == (
        f"sqlite+pysqlite:///{workspace / 'data/oracle.sqlite3'}"
    )
    assert layout.settings.storage.blob_dir == workspace / "data/blobs"
    assert layout.settings.tools.cache_dir == workspace / "data/tool-cache"
    assert layout.workspace.execution_lease is not None
    assert layout.workspace.execution_lease.path == (
        workspace / "data/oracle.sqlite3.execution.lock"
    )


def test_workspaces_resolve_to_isolated_state(tmp_path: Path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()

    first_layout = load_runtime_layout(workspace=first)
    second_layout = load_runtime_layout(workspace=second)

    assert first_layout.workspace.root != second_layout.workspace.root
    assert first_layout.workspace.database != second_layout.workspace.database
    assert first_layout.workspace.blob_store != second_layout.workspace.blob_store
    assert first_layout.workspace.tool_cache != second_layout.workspace.tool_cache
    assert first_layout.workspace.experiments.path == first / "config/experiments"
    assert second_layout.workspace.replays.path == second / "data/replays"


def test_workspace_configuration_precedence_and_origins(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace_config = workspace / "config/default.toml"
    workspace_config.parent.mkdir(parents=True)
    default_text = (runtime_asset_root() / "config/default.toml").read_text(
        encoding="utf-8"
    )
    workspace_config.write_text(
        default_text.replace('blob_dir = "data/blobs"', 'blob_dir = "data/workspace-blobs"'),
        encoding="utf-8",
    )
    explicit_config = workspace / "chosen.toml"
    explicit_config.write_text(
        default_text.replace('blob_dir = "data/blobs"', 'blob_dir = "data/explicit-blobs"'),
        encoding="utf-8",
    )
    (workspace / "prompts").mkdir()
    (workspace / "config/agents.toml").write_text("agents = []\n", encoding="utf-8")

    selected = load_runtime_layout(workspace=workspace)
    explicit = load_runtime_layout(Path("chosen.toml"), workspace=workspace)

    assert selected.settings_config.path == workspace_config
    assert selected.settings_config.origin == "workspace"
    assert selected.settings.storage.blob_dir == workspace / "data/workspace-blobs"
    assert selected.tool_registry.origin == "packaged"
    assert selected.agent_roster.origin == "workspace"
    assert selected.prompts.origin == "workspace"
    assert explicit.settings_config.path == explicit_config
    assert explicit.settings_config.origin == "explicit"
    assert explicit.settings.storage.blob_dir == workspace / "data/explicit-blobs"


@pytest.mark.parametrize("override_kind", ("dangling", "directory"))
def test_invalid_workspace_settings_override_never_falls_back(
    tmp_path: Path,
    override_kind: str,
) -> None:
    workspace = tmp_path / "workspace"
    workspace_config = workspace / "config/default.toml"
    workspace_config.parent.mkdir(parents=True)
    if override_kind == "dangling":
        workspace_config.symlink_to(workspace / "missing.toml")
    else:
        workspace_config.mkdir()

    with pytest.raises(WorkspaceError, match="workspace settings file"):
        load_runtime_layout(workspace=workspace)


def test_dangling_workspace_input_never_falls_back_to_packaged(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    registry = workspace / "config/tools.toml"
    registry.parent.mkdir(parents=True)
    registry.symlink_to(workspace / "missing-tools.toml")

    with pytest.raises(WorkspaceError, match="configuration input is unavailable"):
        load_runtime_layout(workspace=workspace)


def test_inaccessible_workspace_override_never_falls_back(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()

    original_lstat = Path.lstat

    def fail_for_workspace_config(path: Path) -> object:
        if path == workspace / "config/default.toml":
            raise PermissionError("simulated inaccessible override")
        return original_lstat(path)

    monkeypatch.setattr(Path, "lstat", fail_for_workspace_config)

    with pytest.raises(WorkspaceError, match="workspace settings file is unavailable"):
        load_runtime_layout(workspace=workspace)


def test_absolute_state_paths_are_preserved_and_labeled_explicit(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    database = tmp_path / "external/oracle.sqlite3"
    blobs = tmp_path / "external/blobs"
    cache = tmp_path / "external/cache"
    config = workspace / "absolute.toml"
    text = (runtime_asset_root() / "config/default.toml").read_text(encoding="utf-8")
    text = text.replace(
        'url = "sqlite+pysqlite:///data/oracle.sqlite3"',
        f'url = "sqlite+pysqlite:///{database}"',
    )
    text = text.replace('blob_dir = "data/blobs"', f'blob_dir = "{blobs}"')
    text = text.replace('cache_dir = "data/tool-cache"', f'cache_dir = "{cache}"')
    config.write_text(text, encoding="utf-8")

    layout = load_runtime_layout(config, workspace=workspace)

    assert layout.workspace.database is not None
    assert layout.workspace.database.path == database
    assert layout.workspace.database.origin == "explicit"
    assert layout.workspace.blob_store.path == blobs
    assert layout.workspace.blob_store.origin == "explicit"
    assert layout.workspace.tool_cache.path == cache
    assert layout.workspace.tool_cache.origin == "explicit"


def test_relative_explicit_config_cannot_escape_through_symlink(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    outside = tmp_path / "outside.toml"
    workspace.mkdir()
    outside.write_text(
        (runtime_asset_root() / "config/default.toml").read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    (workspace / "linked.toml").symlink_to(outside)

    with pytest.raises(WorkspaceError, match="escapes the workspace"):
        load_runtime_layout(Path("linked.toml"), workspace=workspace)


def test_sqlite_file_uri_keeps_uri_semantics(tmp_path: Path) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    config = workspace / "uri.toml"
    database_url = (
        "sqlite+pysqlite:///file:oracle-memory"
        "?mode=memory&cache=shared&uri=true"
    )
    text = (runtime_asset_root() / "config/default.toml").read_text(encoding="utf-8")
    config.write_text(
        text.replace('sqlite+pysqlite:///data/oracle.sqlite3', database_url),
        encoding="utf-8",
    )

    layout = load_runtime_layout(config, workspace=workspace)

    assert layout.settings.database.url == database_url
    assert layout.workspace.database is None
    assert layout.workspace.execution_lease is None


@pytest.mark.parametrize(
    ("old", "new"),
    (
        ('blob_dir = "data/blobs"', 'blob_dir = "../blobs"'),
        ('cache_dir = "data/tool-cache"', 'cache_dir = "../cache"'),
        (
            'url = "sqlite+pysqlite:///data/oracle.sqlite3"',
            'url = "sqlite+pysqlite:///../oracle.sqlite3"',
        ),
        ('registry_path = "config/tools.toml"', 'registry_path = "../tools.toml"'),
    ),
)
def test_workspace_rejects_relative_parent_escapes(
    tmp_path: Path,
    old: str,
    new: str,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    config = workspace / "unsafe.toml"
    text = (runtime_asset_root() / "config/default.toml").read_text(encoding="utf-8")
    config.write_text(text.replace(old, new), encoding="utf-8")

    with pytest.raises(WorkspaceError, match="cannot contain"):
        load_runtime_layout(config, workspace=workspace)


def test_missing_workspace_is_rejected_unless_init_db_was_explicit(tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    with pytest.raises(WorkspaceError, match="does not exist"):
        load_runtime_layout(workspace=missing)

    result = CliRunner().invoke(cli_main.app, ["init-db", "--workspace", str(missing)])

    assert result.exit_code == 0
    assert (missing / "data/oracle.sqlite3").is_file()


def test_doctor_and_gui_do_not_create_a_missing_workspace(tmp_path: Path) -> None:
    missing = tmp_path / "missing"

    doctor = CliRunner().invoke(cli_main.app, ["doctor", "--workspace", str(missing)])
    gui = CliRunner().invoke(
        cli_main.app,
        ["gui", "--workspace", str(missing), "--no-open"],
    )

    assert doctor.exit_code == 2
    assert gui.exit_code == 2
    assert "workspace does not exist" in doctor.output
    assert "workspace does not exist" in gui.output
    assert not missing.exists()


def test_system_api_exposes_safe_effective_workspace_paths(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    secret = "firecrawl-secret-must-not-appear"
    monkeypatch.setenv("FIRECRAWL_API_KEY", secret)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    layout = load_runtime_layout(workspace=workspace)
    app = create_app(
        runtime_layout=layout,
        security=BrowserSecurity(allowed_hosts=("testserver",)),
        frontend_dir=tmp_path / "frontend",
    )

    with TestClient(app, base_url="http://testserver") as client:
        response = client.get("/api/v1/system/readiness")

    assert response.status_code == 200
    runtime = response.json()["runtime"]
    assert runtime["workspace"] == str(workspace)
    state_paths = {entry["id"]: entry for entry in runtime["state_paths"]}
    sources = {entry["id"]: entry for entry in runtime["config_sources"]}
    assert state_paths["database"] == {
        "id": "database",
        "label": "SQLite database",
        "path": str(workspace / "data/oracle.sqlite3"),
        "origin": "workspace",
    }
    assert state_paths["blob_store"]["path"] == str(workspace / "data/blobs")
    assert sources["settings"]["origin"] == "packaged"
    assert sources["prompts"]["path"] == str(runtime_asset_root() / "prompts")
    assert secret not in response.text
    assert "FIRECRAWL_API_KEY" not in str(runtime)
    assert "GOOGLE_VERTEX" not in str(runtime)
