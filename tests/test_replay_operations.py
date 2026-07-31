from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import cast

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, StorageSettings, load_settings
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.evaluation.backtest import BacktestProgress
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ArtifactRow, OperationRow, OperationStatus
from oracle.persistence.repositories import OperationRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.services.replay import ReplayCatalog, ReplayExecutionResult, ReplayService

_CSRF_TOKEN = "replay-operation-csrf-token"


def test_replay_api_uses_catalog_identity_and_requires_same_origin_csrf(
    tmp_path: Path,
) -> None:
    repository_root = _repository(tmp_path)
    settings = _settings(tmp_path)
    factory = _factory()
    service = _service(repository_root, settings)
    manager = _DormantOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=manager,
        replay_service=service,
        repository_root=repository_root,
    )

    with TestClient(app, base_url="http://testserver") as client:
        catalog = client.get("/api/v1/replays/catalog")
        rejected_preflight = client.post(
            "/api/v1/replays/preflight",
            json={"catalog_id": "examples:demo.jsonl"},
        )
        preflight = client.post(
            "/api/v1/replays/preflight",
            json={"catalog_id": "examples:demo.jsonl"},
            headers=_mutation_headers(),
        )
        content_hash = preflight.json()["preflight"]["dataset"]["content_hash"]
        request = {
            "catalog_id": "examples:demo.jsonl",
            "content_hash": content_hash,
            "idempotency_key": "browser-replay-one",
        }
        rejected_start = client.post("/api/v1/replays", json=request)
        submitted = client.post(
            "/api/v1/replays",
            json=request,
            headers=_mutation_headers(),
        )
        repeated = client.post(
            "/api/v1/replays",
            json=request,
            headers=_mutation_headers(),
        )
        unknown_preflight = client.post(
            "/api/v1/replays/preflight",
            json={"catalog_id": "examples:missing.jsonl"},
            headers=_mutation_headers(),
        )
        unknown_start = client.post(
            "/api/v1/replays",
            json={
                "catalog_id": "examples:missing.jsonl",
                "content_hash": "0" * 64,
                "idempotency_key": "browser-replay-missing",
            },
            headers=_mutation_headers(),
        )
        oversized_catalog_id = client.post(
            "/api/v1/replays/preflight",
            json={"catalog_id": "x" * 257},
            headers=_mutation_headers(),
        )
        detail = client.get(f"/api/v1/operations/{submitted.json()['operation']['id']}")
        oversized_operation_id = client.get(f"/api/v1/replays/{'x' * 65}/summary")

    assert catalog.status_code == 200
    assert [item["catalog_id"] for item in catalog.json()["datasets"]] == ["examples:demo.jsonl"]
    assert rejected_preflight.status_code == 403
    assert preflight.status_code == 200
    assert preflight.json()["preflight"]["ready"] is True
    assert preflight.json()["preflight"]["uses_live_gemini"] is False
    assert preflight.json()["preflight"]["uses_firecrawl"] is False
    assert preflight.json()["preflight"]["firecrawl_credit_ceiling"] == 0
    assert rejected_start.status_code == 403
    assert submitted.status_code == 202
    assert repeated.status_code == 202
    assert repeated.json()["operation"]["id"] == submitted.json()["operation"]["id"]
    assert unknown_preflight.status_code == 404
    assert unknown_start.status_code == 404
    assert oversized_catalog_id.status_code == 422
    assert oversized_operation_id.status_code == 422
    assert detail.json()["request"] == {
        "catalog_id": "examples:demo.jsonl",
        "dataset_id": f"dataset_{content_hash[:24]}",
        "content_hash": content_hash,
        "preflight_hash": detail.json()["request"]["preflight_hash"],
        "mode": "deterministic_pipeline_replay",
        "total_records": 1,
        "scored_records": 1,
        "uses_live_gemini": False,
        "uses_firecrawl": False,
        "uses_network": False,
        "firecrawl_credit_ceiling": 0,
    }


async def test_replay_operation_registers_only_the_summary_artifact(
    tmp_path: Path,
) -> None:
    repository_root = _repository(tmp_path)
    settings = _settings(tmp_path)
    factory = _factory()
    service = _service(repository_root, settings)
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    preflight = service.preflight("examples:demo.jsonl")
    assert preflight.dataset.content_hash is not None
    submitted = manager.submit_replay(
        catalog_id="examples:demo.jsonl",
        expected_content_hash=preflight.dataset.content_hash,
        idempotency_key="execute-replay-one",
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get_detail(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.operation.status is OperationStatus.SUCCEEDED
    result = operation.operation.result
    assert result is not None
    assert result["catalog_id"] == "examples:demo.jsonl"
    assert result["total_cases"] == 1
    assert result["scored_cases"] == 1
    assert "summary_payload" not in result
    artifact_hash = result["summary_artifact_hash"]
    assert isinstance(artifact_hash, str)
    assert [artifact.sha256 for artifact in artifacts] == [artifact_hash]
    summary = BlobStore(settings.storage.blob_dir).get_json(artifact_hash)
    assert isinstance(summary, dict)
    assert summary["total_cases"] == 1
    replay_events = [event for event in operation.events if event.stage_name == "replay_cases"]
    assert [event.payload["completed_records"] for event in replay_events] == [0, 1]
    assert replay_events[-1].stage_status is not None
    assert replay_events[-1].stage_status.value == "completed"

    reader = _DormantOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=reader,
        replay_service=service,
        repository_root=repository_root,
    )
    with TestClient(app, base_url="http://testserver") as client:
        response = client.get(f"/api/v1/replays/{submitted.operation_id}/summary")

    assert response.status_code == 200
    assert response.json()["summary_artifact_hash"] == artifact_hash
    assert response.json()["summary"]["cases"][0]["case_id"] == ("replay-operation-case")


async def test_replay_operation_fails_closed_when_preflight_metadata_changes(
    tmp_path: Path,
) -> None:
    repository_root = _repository(tmp_path, manifested=True)
    settings = _settings(tmp_path)
    factory = _factory()
    service = _service(repository_root, settings)
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    preflight = service.preflight("examples:manifested")
    assert preflight.dataset.content_hash is not None
    submitted = manager.submit_replay(
        catalog_id="examples:manifested",
        expected_content_hash=preflight.dataset.content_hash,
        idempotency_key="metadata-change-replay",
    )
    manifest = repository_root / "examples/backtests/manifested/manifest.toml"
    manifest.write_text(
        "\n".join(
            (
                'dataset_id = "changed_dataset"',
                'name = "Changed after preflight"',
                'record_files = ["records.jsonl"]',
            )
        ),
        encoding="utf-8",
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.status is OperationStatus.FAILED
    assert operation.error_type == "ReplayDatasetChangedError"
    assert artifacts == ()


async def test_replay_operation_rejects_a_corrupt_summary_receipt(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    repository_root = _repository(tmp_path)
    settings = _settings(tmp_path)
    factory = _factory()
    service = _service(repository_root, settings)
    execute = service.execute

    async def execute_with_wrong_byte_count(
        catalog_id: str,
        *,
        expected_content_hash: str,
        on_progress: Callable[[BacktestProgress], None] | None = None,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> ReplayExecutionResult:
        result = await execute(
            catalog_id,
            expected_content_hash=expected_content_hash,
            on_progress=on_progress,
            is_cancelled=is_cancelled,
        )
        return result.model_copy(
            update={
                "summary_artifact_byte_count": result.summary_artifact_byte_count + 1,
            }
        )

    monkeypatch.setattr(service, "execute", execute_with_wrong_byte_count)
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    preflight = service.preflight("examples:demo.jsonl")
    assert preflight.dataset.content_hash is not None
    submitted = manager.submit_replay(
        catalog_id="examples:demo.jsonl",
        expected_content_hash=preflight.dataset.content_hash,
        idempotency_key="corrupt-replay-receipt",
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None

    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = OperationRepository(session).get(submitted.operation_id)
        artifacts = tuple(session.scalars(select(ArtifactRow)))
    assert operation is not None
    assert operation.status is OperationStatus.FAILED
    assert operation.error_type == "OperationStateError"
    assert operation.error_message == "replay summary artifact failed integrity validation"
    assert artifacts == ()


async def test_replay_summary_rejects_an_unregistered_artifact_swap(
    tmp_path: Path,
) -> None:
    repository_root = _repository(tmp_path)
    settings = _settings(tmp_path)
    factory = _factory()
    service = _service(repository_root, settings)
    manager = ForecastOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    preflight = service.preflight("examples:demo.jsonl")
    assert preflight.dataset.content_hash is not None
    submitted = manager.submit_replay(
        catalog_id="examples:demo.jsonl",
        expected_content_hash=preflight.dataset.content_hash,
        idempotency_key="artifact-swap-replay",
    )
    with session_scope(factory) as session:
        claimed = OperationRepository(session).claim_next()
    assert claimed is not None
    await manager._dispatch_operation(claimed)

    with session_scope(factory) as session:
        operation = session.get(OperationRow, submitted.operation_id)
        assert operation is not None
        result = dict(operation.result_payload or {})
    original_hash = result["summary_artifact_hash"]
    assert isinstance(original_hash, str)
    payload = BlobStore(settings.storage.blob_dir).get_json(original_hash)
    assert isinstance(payload, dict)
    swapped_payload = {**payload, "total_cases": 0, "cases": []}
    swapped_hash = BlobStore(settings.storage.blob_dir).put_json(swapped_payload)
    with session_scope(factory) as session:
        operation = session.get(OperationRow, submitted.operation_id)
        assert operation is not None
        operation.result_payload = {
            **result,
            "summary_artifact_hash": swapped_hash,
            "summary_artifact_byte_count": BlobStore(settings.storage.blob_dir).byte_count(
                swapped_hash
            ),
            "total_cases": 0,
        }

    reader = _DormantOperationManager(
        settings=settings,
        session_factory=factory,
        replay_service=service,
        repository_root=repository_root,
    )
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        operation_manager=reader,
        replay_service=service,
        repository_root=repository_root,
    )
    with TestClient(app, base_url="http://testserver") as client:
        integrity_response = client.get(
            f"/api/v1/replays/{submitted.operation_id}/summary"
        )
        with session_scope(factory) as session:
            operation = session.get(OperationRow, submitted.operation_id)
            assert operation is not None
            assert operation.result_payload is not None
            operation.result_hash = sha256_json(
                cast(dict[str, JsonValue], operation.result_payload)
            )
        response = client.get(f"/api/v1/replays/{submitted.operation_id}/summary")

    assert integrity_response.status_code == 409
    assert "stored integrity check" in integrity_response.json()["detail"]
    assert response.status_code == 409
    assert "projection disagrees" in response.json()["detail"]


class _DormantOperationManager(ForecastOperationManager):
    async def start(self) -> None:
        return

    async def stop(self) -> None:
        return


def _service(repository_root: Path, settings: Settings) -> ReplayService:
    return ReplayService(
        catalog=ReplayCatalog(repository_root),
        blob_store=BlobStore(settings.storage.blob_dir),
    )


def _repository(tmp_path: Path, *, manifested: bool = False) -> Path:
    repository_root = tmp_path / "repository"
    replay_root = repository_root / "examples/backtests"
    replay_root.mkdir(parents=True)
    payload = _record_payload()
    if not manifested:
        (replay_root / "demo.jsonl").write_text(
            f"{json.dumps(payload)}\n",
            encoding="utf-8",
        )
        return repository_root
    manifested_root = replay_root / "manifested"
    manifested_root.mkdir()
    (manifested_root / "records.jsonl").write_text(
        f"{json.dumps(payload)}\n",
        encoding="utf-8",
    )
    (manifested_root / "manifest.toml").write_text(
        "\n".join(
            (
                'dataset_id = "stable_dataset"',
                'name = "Stable preflight"',
                'record_files = ["records.jsonl"]',
            )
        ),
        encoding="utf-8",
    )
    return repository_root


def _record_payload() -> dict[str, JsonValue]:
    return {
        "case_id": "replay-operation-case",
        "as_of": "2026-01-01T00:00:00Z",
        "snapshot_at": "2026-01-01T00:00:00Z",
        "outcome": True,
        "resolved_at": "2026-01-02T00:00:00Z",
        "market": {
            "ticker": "KXREPLAY-26DEC31-T1",
            "title": "Will the replay fixture resolve yes?",
            "rules_primary": "Resolves Yes if the fixture condition is met.",
            "settlement_sources": "Local fixture",
            "yes_bid": 40,
            "yes_ask": 44,
            "no_ask": 60,
            "volume": 1000,
        },
    }


def _settings(tmp_path: Path) -> Settings:
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
        }
    )


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _mutation_headers() -> dict[str, str]:
    return {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }
