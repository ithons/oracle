from __future__ import annotations

import json
import shutil
import tomllib
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest
import uvicorn
from pytest import MonkeyPatch
from typer.testing import CliRunner

import oracle.api.app as api_app
import oracle.cli.main as cli_main
import oracle.runtime_assets as runtime_assets
from oracle.config import load_settings
from oracle.runtime_inputs import capture_runtime_inputs


def test_source_checkout_uses_repository_assets() -> None:
    checkout = runtime_assets.source_checkout_root()

    assert checkout is not None
    assert runtime_assets.runtime_asset_root() == checkout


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

    assets = package_root / "_assets"
    assert runtime_assets.runtime_asset_root() == assets
    assert settings.tools.registry_path == assets / "config/tools.toml"
    assert settings.forecasting.agent_registry_path == assets / "config/agents.toml"
    assert settings.database.url == (
        f"sqlite+pysqlite:///{working_directory / 'data/oracle.sqlite3'}"
    )
    assert settings.storage.blob_dir == working_directory / "data/blobs"
    assert settings.tools.cache_dir == working_directory / "data/tool-cache"
    assert len(inputs.agents) > 0
    assert {prompt.template.name for prompt in inputs.prompt_sources} == {
        "blind_forecast",
        "blind_revision",
        "critique",
        "evidence_extract",
        "market_aware_revision",
        "research_plan",
        "triage",
    }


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
    assert settings.storage.blob_dir == tmp_path / "data/blobs"
    assert settings.tools.cache_dir == tmp_path / "data/tool-cache"


def test_installed_frontend_resolves_precompiled_assets_without_materialization(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    dist = runtime_assets.validated_frontend_dist_dir()

    assert dist == package_root / "_assets/web/dist"
    assert (dist / "index.html").is_file()
    assert not (package_root / "_assets/web/package.json").exists()
    assert not (package_root / "_assets/web/src").exists()


def test_source_checkout_frontend_uses_validated_compiled_dist(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    checkout = tmp_path / "checkout"
    package_root = checkout / "src/oracle"
    package_root.mkdir(parents=True)
    (checkout / "pyproject.toml").write_text("[project]\nname='fixture'\n", encoding="utf-8")
    dist = checkout / "web/dist"
    _write_compiled_frontend(dist, manifest=False)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    assert runtime_assets.validated_frontend_dist_dir() == dist


def test_source_checkout_frontend_accepts_a_build_stamp_of_the_current_sources(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    checkout, dist = _source_checkout_with_frontend(tmp_path, monkeypatch)
    _write_build_stamp(checkout / "web")

    assert runtime_assets.validated_frontend_dist_dir() == dist


def test_source_checkout_frontend_rejects_a_build_older_than_its_sources(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    checkout, _ = _source_checkout_with_frontend(tmp_path, monkeypatch)
    _write_build_stamp(checkout / "web")
    (checkout / "web/src/App.tsx").write_text("export const App = 2;\n", encoding="utf-8")

    with pytest.raises(runtime_assets.RuntimeAssetError, match="run npm run build"):
        runtime_assets.validated_frontend_dist_dir()


def test_source_checkout_frontend_rejects_a_changed_lockfile(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    checkout, _ = _source_checkout_with_frontend(tmp_path, monkeypatch)
    _write_build_stamp(checkout / "web")
    (checkout / "web/package-lock.json").write_text('{"v": 2}\n', encoding="utf-8")

    with pytest.raises(runtime_assets.RuntimeAssetError, match="run npm run build"):
        runtime_assets.validated_frontend_dist_dir()


def test_source_checkout_frontend_rejects_a_build_without_a_stamp(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    _source_checkout_with_frontend(tmp_path, monkeypatch)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="run npm run build"):
        runtime_assets.validated_frontend_dist_dir()


def test_frontend_source_hash_is_the_documented_canonical_digest(tmp_path: Path) -> None:
    web = tmp_path / "web"
    (web / "src/pages").mkdir(parents=True)
    (web / "src/pages/b.tsx").write_bytes(b"b\n")
    (web / "src/a.ts").write_bytes(b"a\n")
    (web / "package-lock.json").write_bytes(b"{}\n")
    expected = sha256(
        "".join(
            f"{path}\n{sha256(content).hexdigest()}\n"
            for path, content in (
                ("package-lock.json", b"{}\n"),
                ("src/a.ts", b"a\n"),
                ("src/pages/b.tsx", b"b\n"),
            )
        ).encode()
    ).hexdigest()

    assert runtime_assets.frontend_source_hash(web) == expected


def test_frontend_dist_rejects_missing_manifest(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    manifest = package_root / "_assets/web/dist/_oracle-assets.json"
    manifest.unlink()
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="manifest is missing"):
        runtime_assets.validated_frontend_dist_dir()


def test_frontend_dist_rejects_tampered_assets(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    script = package_root / "_assets/web/dist/assets/app.js"
    script.write_text("tampered\n", encoding="utf-8")
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="failed verification"):
        runtime_assets.validated_frontend_dist_dir()


def test_frontend_dist_rejects_unmanifested_files(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    web = package_root / "_assets/web"
    (web / "dist/package.json").write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="does not match"):
        runtime_assets.validated_frontend_dist_dir()


def test_frontend_dist_rejects_missing_index_entrypoint(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    dist = package_root / "_assets/web/dist"
    (dist / "index.html").write_text("<!doctype html><main>Oracle</main>\n", encoding="utf-8")
    _write_manifest(dist)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="JavaScript entrypoint"):
        runtime_assets.validated_frontend_dist_dir()


def test_frontend_dist_rejects_symlinks(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    dist = package_root / "_assets/web/dist"
    target = dist / "assets/app.js"
    target.unlink()
    target.symlink_to(dist / "index.html")
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    with pytest.raises(runtime_assets.RuntimeAssetError, match="contain a symlink"):
        runtime_assets.validated_frontend_dist_dir()


def test_gui_binds_api_to_the_validated_precompiled_frontend(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    dist = tmp_path / "web/dist"
    _write_compiled_frontend(dist)
    application = object()
    runtime_layout = SimpleNamespace(settings=object())
    database_engine = SimpleNamespace(dispose=lambda: None)
    session_factory = object()
    campaign_supervisor = object()
    create_arguments: dict[str, object] = {}
    server_arguments: dict[str, object] = {}
    loaded_workspace: Path | None = None

    def load_layout(workspace: Path | None) -> SimpleNamespace:
        nonlocal loaded_workspace
        loaded_workspace = workspace
        return runtime_layout

    monkeypatch.setattr(cli_main, "_load_cli_layout", load_layout)
    monkeypatch.setattr(cli_main, "_require_current_database", lambda _settings: None)
    monkeypatch.setattr(cli_main, "validated_frontend_dist_dir", lambda: dist)
    monkeypatch.setattr(cli_main, "create_db_engine", lambda _url: database_engine)
    monkeypatch.setattr(
        cli_main,
        "create_session_factory",
        lambda _engine: session_factory,
    )
    monkeypatch.setattr(
        cli_main,
        "build_campaign_supervisor",
        lambda **_kwargs: campaign_supervisor,
    )
    runtime_layout.settings = SimpleNamespace(database=SimpleNamespace(url="sqlite://"))

    def create_app(**kwargs: object) -> object:
        create_arguments.update(kwargs)
        return application

    def run(app: object, **kwargs: object) -> None:
        server_arguments["app"] = app
        server_arguments.update(kwargs)

    monkeypatch.setattr(api_app, "create_app", create_app)
    monkeypatch.setattr(uvicorn, "run", run)

    result = CliRunner().invoke(
        cli_main.app,
        ["gui", "--no-open", "--workspace", str(tmp_path)],
    )

    assert result.exit_code == 0
    assert loaded_workspace == tmp_path
    assert create_arguments == {
        "session_factory": session_factory,
        "runtime_layout": runtime_layout,
        "frontend_dir": dist,
        "campaign_supervisor": campaign_supervisor,
    }
    assert server_arguments["app"] is application
    assert server_arguments["host"] == "127.0.0.1"


def test_gui_has_no_runtime_rebuild_option() -> None:
    result = CliRunner().invoke(cli_main.app, ["gui", "--rebuild", "--no-open"])

    assert result.exit_code != 0
    assert "No such option: --rebuild" in result.output


def test_packaging_config_builds_only_compiled_frontend_into_wheel() -> None:
    repository = runtime_assets.source_checkout_root()
    assert repository is not None
    with (repository / "pyproject.toml").open("rb") as file:
        project = tomllib.load(file)

    targets = project["tool"]["hatch"]["build"]["targets"]
    wheel = targets["wheel"]
    force_include = wheel["force-include"]
    excluded = set(targets["sdist"]["exclude"])

    assert wheel["hooks"]["custom"]["path"] == "hatch_build.py"
    assert force_include["config/default.toml"] == ("oracle/_assets/config/default.toml")
    assert "config/experiments" not in force_include
    assert force_include["prompts"] == "oracle/_assets/prompts"
    assert not any(source.startswith("examples/") for source in force_include)
    assert not any(source.startswith("web/") for source in force_include)
    assert targets["sdist"]["force-include"]["hatch_build.py"] == "hatch_build.py"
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
    _write_compiled_frontend(assets / "web/dist")
    return package_root


def _write_compiled_frontend(dist: Path, *, manifest: bool = True) -> None:
    assets = dist / "assets"
    assets.mkdir(parents=True)
    (assets / "app.js").write_text("console.log('oracle');\n", encoding="utf-8")
    (assets / "app.css").write_text("body { color: black; }\n", encoding="utf-8")
    (dist / "index.html").write_text(
        """<!doctype html>
<link rel="stylesheet" href="/assets/app.css">
<main id="root"></main>
<script type="module" src="/assets/app.js"></script>
""",
        encoding="utf-8",
    )
    if manifest:
        _write_manifest(dist)


def _source_checkout_with_frontend(tmp_path: Path, monkeypatch: MonkeyPatch) -> tuple[Path, Path]:
    checkout = tmp_path / "checkout"
    package_root = checkout / "src/oracle"
    package_root.mkdir(parents=True)
    (checkout / "pyproject.toml").write_text("[project]\nname='fixture'\n", encoding="utf-8")
    web = checkout / "web"
    (web / "src").mkdir(parents=True)
    (web / "src/App.tsx").write_text("export const App = 1;\n", encoding="utf-8")
    (web / "package-lock.json").write_text('{"v": 1}\n', encoding="utf-8")
    dist = web / "dist"
    _write_compiled_frontend(dist, manifest=False)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)
    return checkout, dist


def _write_build_stamp(web: Path) -> None:
    sources = ["package-lock.json"] + [
        path.relative_to(web).as_posix() for path in (web / "src").rglob("*") if path.is_file()
    ]
    lines = "".join(
        f"{relative}\n{sha256((web / relative).read_bytes()).hexdigest()}\n"
        for relative in sorted(sources)
    )
    stamp = {"format": 1, "source_sha256": sha256(lines.encode()).hexdigest()}
    (web / "dist/.oracle-build.json").write_text(json.dumps(stamp), encoding="utf-8")


def _write_manifest(dist: Path) -> None:
    files = {
        path.relative_to(dist).as_posix(): sha256(path.read_bytes()).hexdigest()
        for path in sorted(dist.rglob("*"))
        if path.is_file() and path.name != "_oracle-assets.json"
    }
    (dist / "_oracle-assets.json").write_text(
        f"{json.dumps({'format': 1, 'files': files}, sort_keys=True)}\n",
        encoding="utf-8",
    )
