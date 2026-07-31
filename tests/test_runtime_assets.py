from __future__ import annotations

import json
import shutil
import subprocess
import sys
import time
import tomllib
from pathlib import Path

import pytest
import typer
import uvicorn
from pytest import MonkeyPatch
from typer.testing import CliRunner

import oracle.api.app as api_app
import oracle.cli.main as cli_main
import oracle.runtime_assets as runtime_assets
from oracle.config import load_settings
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.experiments import ExperimentCatalog
from oracle.services.replay import ReplayCatalog


def test_source_checkout_uses_repository_assets() -> None:
    checkout = runtime_assets.source_checkout_root()

    assert checkout is not None
    assert runtime_assets.runtime_asset_root() == checkout
    assert runtime_assets.frontend_workspace() == checkout / "web"


def test_installed_resources_supply_all_default_runtime_inputs(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    working_directory = tmp_path / "working"
    working_directory.mkdir()
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)
    monkeypatch.chdir(working_directory)

    settings = load_settings()
    inputs = capture_runtime_inputs(settings)
    experiments = ExperimentCatalog().list_experiments()
    replays = ReplayCatalog().list_datasets()

    assets = package_root / "_assets"
    assert runtime_assets.runtime_asset_root() == assets
    assert settings.tools.registry_path == assets / "config/tools.toml"
    assert settings.forecasting.agent_registry_path == assets / "config/agents.toml"
    assert settings.database.url == "sqlite+pysqlite:///data/oracle.sqlite3"
    assert settings.storage.blob_dir == Path("data/blobs")
    assert settings.tools.cache_dir == Path("data/tool-cache")
    assert len(inputs.agents) > 0
    assert {prompt.template.name for prompt in inputs.prompt_sources} == {
        "blind_forecast",
        "blind_revision",
        "critique",
        "evidence_extract",
        "market_aware_revision",
        "research_plan",
    }
    assert len(experiments) == 1
    assert experiments[0].valid
    assert {entry.catalog_id for entry in replays} == {"examples:synthetic"}


def test_explicit_config_and_resource_paths_override_bundled_defaults(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    repository = runtime_assets.source_checkout_root()
    assert repository is not None
    tools_path = tmp_path / "custom-tools.toml"
    agents_path = tmp_path / "custom-agents.toml"
    tools_path.write_text("tools = []\n", encoding="utf-8")
    agents_path.write_text("agents = []\n", encoding="utf-8")
    config_text = (repository / "config/default.toml").read_text(encoding="utf-8")
    config_text = config_text.replace(
        'registry_path = "config/tools.toml"',
        f'registry_path = "{tools_path}"',
    )
    config_text += f'agent_registry_path = "{agents_path}"\n'
    config_path = tmp_path / "custom.toml"
    config_path.write_text(config_text, encoding="utf-8")
    monkeypatch.chdir(tmp_path)

    settings = load_settings(Path("custom.toml"))

    assert settings.tools.registry_path == tools_path
    assert settings.forecasting.agent_registry_path == agents_path
    assert settings.storage.blob_dir == Path("data/blobs")
    assert settings.tools.cache_dir == Path("data/tool-cache")


def test_installed_frontend_is_materialized_in_fingerprinted_cache(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)
    cache_root = tmp_path / "cache"

    workspace = runtime_assets.frontend_workspace(cache_root=cache_root)
    (workspace / "dist").mkdir()
    (workspace / "dist/index.html").write_text("built", encoding="utf-8")

    assert workspace.parent == cache_root / "frontend"
    assert len(workspace.name) == 64
    assert workspace != package_root / "_assets/web"
    assert (workspace / "package.json").read_text(encoding="utf-8") == "{}\n"
    assert runtime_assets.frontend_workspace(cache_root=cache_root) == workspace
    assert not (package_root / "_assets/web/dist").exists()

    (workspace / "package.json").write_text("modified", encoding="utf-8")
    with pytest.raises(runtime_assets.RuntimeAssetError, match="cache is incomplete"):
        runtime_assets.frontend_workspace(cache_root=cache_root)


def test_frontend_install_forces_development_dependencies_under_production_env(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    web_root = _frontend_project(tmp_path)
    calls: list[tuple[str, ...]] = []
    monkeypatch.setenv("NODE_ENV", "production")

    def run_npm(root: Path, arguments: tuple[str, ...]) -> None:
        assert root == web_root
        calls.append(arguments)
        _complete_frontend_command(root, arguments)

    monkeypatch.setattr(cli_main, "_run_npm", run_npm)

    cli_main._prepare_frontend(web_root, rebuild=False)

    assert calls == [("ci", "--include=dev"), ("run", "build")]
    marker = cli_main._frontend_install_marker(web_root)
    assert json.loads(marker.read_text(encoding="utf-8")) == (
        cli_main._frontend_install_identity(web_root)
    )


def test_frontend_install_repairs_missing_and_stale_markers(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    web_root = _frontend_project(tmp_path)
    (web_root / "node_modules").mkdir()
    calls: list[tuple[str, ...]] = []

    def run_npm(root: Path, arguments: tuple[str, ...]) -> None:
        calls.append(arguments)
        _complete_frontend_command(root, arguments)

    monkeypatch.setattr(cli_main, "_run_npm", run_npm)

    cli_main._prepare_frontend(web_root, rebuild=False)
    cli_main._prepare_frontend(web_root, rebuild=False)
    assert calls.count(("ci", "--include=dev")) == 1

    _write_frontend_lock(web_root, dependency_version="2.0.0")
    cli_main._prepare_frontend(web_root, rebuild=False)
    assert calls.count(("ci", "--include=dev")) == 2

    _write_frontend_lock(
        web_root,
        dependency_version="2.0.0",
        lockfile_version=4,
    )
    cli_main._prepare_frontend(web_root, rebuild=False)
    assert calls.count(("ci", "--include=dev")) == 3
    assert json.loads(
        cli_main._frontend_install_marker(web_root).read_text(encoding="utf-8")
    ) == cli_main._frontend_install_identity(web_root)


def test_failed_frontend_install_remains_untrusted_and_retries(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    web_root = _frontend_project(tmp_path)
    node_modules = web_root / "node_modules"
    node_modules.mkdir()
    marker = cli_main._frontend_install_marker(web_root)
    marker.write_text("{}\n", encoding="utf-8")
    attempts = 0

    def run_npm(root: Path, arguments: tuple[str, ...]) -> None:
        nonlocal attempts
        if arguments == ("ci", "--include=dev"):
            attempts += 1
            assert not marker.exists()
            if attempts == 1:
                raise typer.BadParameter("simulated npm failure")
        _complete_frontend_command(root, arguments)

    monkeypatch.setattr(cli_main, "_run_npm", run_npm)

    with pytest.raises(typer.BadParameter, match="simulated npm failure"):
        cli_main._prepare_frontend(web_root, rebuild=False)
    assert not marker.exists()

    cli_main._prepare_frontend(web_root, rebuild=False)

    assert attempts == 2
    assert marker.is_file()


def test_frontend_preparation_lock_serializes_processes(tmp_path: Path) -> None:
    web_root = tmp_path / "web"
    web_root.mkdir()
    script = "\n".join(
        (
            "import sys, time",
            "from pathlib import Path",
            "from oracle.runtime_assets import frontend_preparation_lock",
            "root, started, acquired, release = map(Path, sys.argv[1:])",
            "started.touch()",
            "with frontend_preparation_lock(root):",
            "    acquired.touch()",
            "    while not release.exists():",
            "        time.sleep(0.01)",
        )
    )
    first_started = tmp_path / "first-started"
    first_acquired = tmp_path / "first-acquired"
    first_release = tmp_path / "first-release"
    second_started = tmp_path / "second-started"
    second_acquired = tmp_path / "second-acquired"
    second_release = tmp_path / "second-release"
    second_release.touch()
    first = _start_lock_process(
        script,
        web_root,
        first_started,
        first_acquired,
        first_release,
    )
    second: subprocess.Popen[str] | None = None
    try:
        _wait_for_file(first_acquired)
        second = _start_lock_process(
            script,
            web_root,
            second_started,
            second_acquired,
            second_release,
        )
        _wait_for_file(second_started)
        time.sleep(0.2)
        assert not second_acquired.exists()

        first_release.touch()
        assert first.wait(timeout=5) == 0
        _wait_for_file(second_acquired)
        assert second.wait(timeout=5) == 0
    finally:
        _terminate_process(first)
        if second is not None:
            _terminate_process(second)


def test_gui_binds_api_to_the_exact_prepared_frontend(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    web_root = tmp_path / "web"
    repository_root = tmp_path / "assets"
    web_root.mkdir()
    repository_root.mkdir()
    application = object()
    create_arguments: dict[str, Path] = {}
    server_arguments: dict[str, object] = {}

    monkeypatch.setattr(cli_main, "_require_current_database", lambda: None)
    monkeypatch.setattr(cli_main, "frontend_workspace", lambda: web_root)
    monkeypatch.setattr(cli_main, "runtime_asset_root", lambda: repository_root)
    monkeypatch.setattr(cli_main, "_prepare_frontend", lambda _root, *, rebuild: None)

    def create_app(**kwargs: Path) -> object:
        create_arguments.update(kwargs)
        return application

    def run(app: object, **kwargs: object) -> None:
        server_arguments["app"] = app
        server_arguments.update(kwargs)

    monkeypatch.setattr(api_app, "create_app", create_app)
    monkeypatch.setattr(uvicorn, "run", run)

    result = CliRunner().invoke(cli_main.app, ["gui", "--no-open"])

    assert result.exit_code == 0
    assert create_arguments == {
        "repository_root": repository_root,
        "workspace_root": Path.cwd(),
        "frontend_dir": web_root / "dist",
    }
    assert server_arguments["app"] is application
    assert server_arguments["host"] == "127.0.0.1"


def test_wheel_force_includes_only_required_runtime_resources() -> None:
    repository = runtime_assets.source_checkout_root()
    assert repository is not None
    with (repository / "pyproject.toml").open("rb") as file:
        project = tomllib.load(file)

    targets = project["tool"]["hatch"]["build"]["targets"]
    force_include = targets["wheel"]["force-include"]
    excluded = set(targets["sdist"]["exclude"])

    assert force_include["config/default.toml"] == (
        "oracle/_assets/config/default.toml"
    )
    assert force_include["config/experiments"] == (
        "oracle/_assets/config/experiments"
    )
    assert force_include["prompts"] == "oracle/_assets/prompts"
    assert force_include["examples/backtests"] == (
        "oracle/_assets/examples/backtests"
    )
    assert force_include["web/src"] == "oracle/_assets/web/src"
    assert "web" not in force_include
    assert {
        "/.env",
        "/.env.*",
        "/data",
        "/web/dist",
        "/web/node_modules",
        "/web/playwright-report",
        "/web/test-results",
        "**/.env",
        "**/.env.*",
        "**/*.key",
        "**/*.pem",
        "**/*.tsbuildinfo",
    } <= excluded


def _installed_package_fixture(tmp_path: Path) -> Path:
    repository = runtime_assets.source_checkout_root()
    assert repository is not None
    package_root = tmp_path / "site-packages/oracle"
    assets = package_root / "_assets"
    package_root.mkdir(parents=True)
    shutil.copytree(repository / "config", assets / "config")
    shutil.copytree(repository / "prompts", assets / "prompts")
    shutil.copytree(repository / "examples/backtests", assets / "examples/backtests")
    web = assets / "web"
    (web / "src").mkdir(parents=True)
    (web / "package.json").write_text("{}\n", encoding="utf-8")
    (web / "src/main.tsx").write_text("export {};\n", encoding="utf-8")
    return package_root


def _frontend_project(tmp_path: Path) -> Path:
    web_root = tmp_path / "web"
    (web_root / "src").mkdir(parents=True)
    (web_root / "package.json").write_text(
        json.dumps({"name": "oracle-test", "version": "1.0.0"}),
        encoding="utf-8",
    )
    (web_root / "src/main.tsx").write_text("export {};\n", encoding="utf-8")
    _write_frontend_lock(web_root)
    return web_root


def _write_frontend_lock(
    web_root: Path,
    *,
    dependency_version: str = "1.0.0",
    lockfile_version: int = 3,
) -> None:
    payload = {
        "name": "oracle-test",
        "version": "1.0.0",
        "lockfileVersion": lockfile_version,
        "packages": {
            "": {"name": "oracle-test", "version": "1.0.0"},
            "node_modules/example": {"version": dependency_version},
        },
    }
    (web_root / "package-lock.json").write_text(
        f"{json.dumps(payload, sort_keys=True)}\n",
        encoding="utf-8",
    )


def _complete_frontend_command(web_root: Path, arguments: tuple[str, ...]) -> None:
    if arguments == ("ci", "--include=dev"):
        node_modules = web_root / "node_modules"
        if node_modules.exists():
            shutil.rmtree(node_modules)
        node_modules.mkdir()
        return
    if arguments == ("run", "build"):
        output = web_root / "dist/index.html"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text("built\n", encoding="utf-8")
        return
    raise AssertionError(f"unexpected npm arguments: {arguments}")


def _start_lock_process(
    script: str,
    web_root: Path,
    started: Path,
    acquired: Path,
    release: Path,
) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [
            sys.executable,
            "-c",
            script,
            str(web_root),
            str(started),
            str(acquired),
            str(release),
        ],
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def _wait_for_file(path: Path) -> None:
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if path.is_file():
            return
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {path}")


def _terminate_process(process: subprocess.Popen[str]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    process.wait(timeout=5)
