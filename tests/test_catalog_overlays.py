from __future__ import annotations

import shutil
from pathlib import Path
from typing import cast

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import oracle.runtime_assets as runtime_assets
from oracle.api.app import create_app
from oracle.api.experiment_routes import (
    BrowserExperimentManager,
    create_experiment_router,
)
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, StorageSettings, load_settings
from oracle.persistence.session import create_schema, create_session_factory
from oracle.services.experiments import (
    ExperimentCatalog,
    ExperimentCatalogEntry,
    ExperimentCatalogError,
)
from oracle.services.replay import ReplayCatalog


def test_installed_catalogs_overlay_packaged_and_workspace_sources(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)

    assets = runtime_assets.runtime_asset_root()
    shutil.copytree(
        assets / "examples/backtests/synthetic",
        workspace / "data/replays/local",
    )
    local_experiments = workspace / "config/experiments"
    local_experiments.mkdir(parents=True)
    shutil.copy2(
        _experiment_fixture(),
        local_experiments / "workspace_audit.toml",
    )
    shutil.copy2(
        assets / "examples/backtests/synthetic/records.jsonl",
        workspace / "ignored.jsonl",
    )
    ignored_config = workspace / "ignored/config/experiments"
    ignored_config.mkdir(parents=True)
    shutil.copy2(
        _experiment_fixture(),
        ignored_config / "ignored.toml",
    )
    monkeypatch.chdir(workspace)

    replay_catalog = ReplayCatalog(assets, workspace_root=workspace)
    experiment_catalog = ExperimentCatalog(assets, workspace_root=workspace)

    replay_entries = replay_catalog.list_datasets()
    experiment_entries = experiment_catalog.list_experiments()
    assert [entry.catalog_id for entry in replay_entries] == [
        "examples:synthetic",
        "replays:local",
    ]
    assert [entry.source_path for entry in replay_entries] == [
        "examples/backtests/synthetic/manifest.toml",
        "data/replays/local/manifest.toml",
    ]
    assert [entry.source_path for entry in experiment_entries] == [
        "config/experiments/workspace_audit.toml",
    ]
    assert all(entry.validation.valid for entry in replay_entries)
    assert all(entry.valid for entry in experiment_entries)
    assert experiment_catalog.list_experiments() == experiment_entries


def test_installed_experiment_overlay_rejects_cross_root_catalog_id_collision(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    workspace = tmp_path / "workspace"
    local_experiments = workspace / "config/experiments"
    local_experiments.mkdir(parents=True)
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)
    assets = runtime_assets.runtime_asset_root()
    packaged_experiments = assets / "config/experiments"
    packaged_experiments.mkdir(parents=True, exist_ok=True)
    shutil.copy2(
        _experiment_fixture(),
        packaged_experiments / "fixture.toml",
    )
    shutil.copy2(
        _experiment_fixture(),
        local_experiments / "fixture.toml",
    )

    catalog = ExperimentCatalog(assets, workspace_root=workspace)

    with pytest.raises(ExperimentCatalogError, match="collision across roots"):
        catalog.list_experiments()


def test_app_threads_installed_and_workspace_roots_through_both_catalogs(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    package_root = _installed_package_fixture(tmp_path)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    monkeypatch.setattr(runtime_assets, "_PACKAGE_ROOT", package_root)
    assets = runtime_assets.runtime_asset_root()
    shutil.copytree(
        assets / "examples/backtests/synthetic",
        workspace / "data/replays/local",
    )
    local_experiments = workspace / "config/experiments"
    local_experiments.mkdir(parents=True)
    shutil.copy2(
        _experiment_fixture(),
        local_experiments / "workspace_audit.toml",
    )
    settings = load_settings().model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
        }
    )
    frontend = tmp_path / "frontend"
    frontend.mkdir()
    app = create_app(
        _session_factory(),
        settings=settings,
        security=BrowserSecurity(allowed_hosts=("testserver",)),
        repository_root=assets,
        workspace_root=workspace,
        frontend_dir=frontend,
    )

    with TestClient(app, base_url="http://testserver") as client:
        replays = client.get("/api/v1/replays/catalog")
        experiments = client.get("/api/v1/experiments/catalog")

    assert replays.status_code == 200
    assert [entry["catalog_id"] for entry in replays.json()["datasets"]] == [
        "examples:synthetic",
        "replays:local",
    ]
    assert experiments.status_code == 200
    assert [entry["source_path"] for entry in experiments.json()["experiments"]] == [
        "config/experiments/workspace_audit.toml",
    ]


def test_catalog_overlay_collapses_an_identical_source_and_workspace_root(
    tmp_path: Path,
) -> None:
    repository = tmp_path / "repository"
    experiments = repository / "config/experiments"
    experiments.mkdir(parents=True)
    source = runtime_assets.runtime_asset_root()
    shutil.copy2(
        _experiment_fixture(),
        experiments / "fixture.toml",
    )
    shutil.copytree(
        source / "examples/backtests/synthetic",
        repository / "examples/backtests/synthetic",
    )
    shutil.copytree(
        source / "examples/backtests/synthetic",
        repository / "data/replays/local",
    )

    experiment_entries = ExperimentCatalog(
        repository,
        workspace_root=repository,
    ).list_experiments()
    replay_entries = ReplayCatalog(
        repository,
        workspace_root=repository,
    ).list_datasets()

    assert len(experiment_entries) == 1
    assert [entry.catalog_id for entry in replay_entries] == [
        "examples:synthetic",
        "replays:local",
    ]


def test_experiment_catalog_api_redacts_both_catalog_roots(tmp_path: Path) -> None:
    repository = tmp_path / "installed/assets"
    workspace = tmp_path / "workspace"
    repository.mkdir(parents=True)
    workspace.mkdir()
    manager = cast(
        BrowserExperimentManager,
        _CatalogFailureManager(f"catalog failed at {repository}/config and {workspace}/config"),
    )
    app = FastAPI()
    app.include_router(
        create_experiment_router(
            manager_provider=lambda: manager,
            repository_root=repository,
            workspace_root=workspace,
        )
    )

    response = TestClient(app).get("/api/v1/experiments/catalog")

    assert response.status_code == 422
    assert str(repository) not in response.text
    assert str(workspace) not in response.text
    assert response.json()["detail"] == "catalog failed at ./config and ./config"


class _CatalogFailureManager:
    def __init__(self, message: str) -> None:
        self._message = message

    def list_experiments(self) -> tuple[ExperimentCatalogEntry, ...]:
        raise ExperimentCatalogError(self._message)


def _session_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _installed_package_fixture(tmp_path: Path) -> Path:
    repository = Path(__file__).resolve().parents[1]
    package_root = tmp_path / "site-packages/oracle"
    assets = package_root / "_assets"
    package_root.mkdir(parents=True)
    shutil.copytree(repository / "config", assets / "config")
    shutil.copytree(repository / "examples/backtests", assets / "examples/backtests")
    return package_root


def _experiment_fixture() -> Path:
    return Path(__file__).resolve().parent / "fixtures/experiment.toml"
