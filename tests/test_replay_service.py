from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.evaluation.backtest import BacktestProgress
from oracle.persistence.blob_store import BlobStore
from oracle.services.replay import (
    REPLAY_EXECUTION_NOTICE,
    ReplayCatalog,
    ReplayCatalogError,
    ReplayDatasetChangedError,
    ReplayDatasetInvalidError,
    ReplayService,
)


def test_replay_catalog_discovers_each_bounded_dataset_once(tmp_path: Path) -> None:
    repository = _repository(tmp_path)
    manifested = repository / "examples/backtests/manifested"
    manifested.mkdir()
    _write_record(manifested / "records.jsonl", "manifested", outcome=True)
    (manifested / "manifest.toml").write_text(
        "\n".join(
            (
                'dataset_id = "manifested_v1"',
                'name = "Manifested replay"',
                'source = "curated fixture"',
                'record_files = ["records.jsonl"]',
            )
        ),
        encoding="utf-8",
    )
    (manifested / "manifest.json").write_text(
        json.dumps(
            {
                "dataset_id": "duplicate_alias",
                "record_files": ["records.jsonl"],
            }
        ),
        encoding="utf-8",
    )

    replay_root = repository / "data/replays"
    _write_record(replay_root / "single.jsonl", "single")
    multi = replay_root / "multi"
    multi.mkdir()
    _write_record(multi / "part-001.jsonl", "multi-a")
    _write_record(multi / "part-002.jsonl", "multi-b")

    entries = ReplayCatalog(repository).list_datasets()

    assert [entry.catalog_id for entry in entries] == [
        "examples:manifested",
        "replays:multi",
        "replays:single.jsonl",
    ]
    manifested_entry = entries[0]
    assert manifested_entry.dataset_id == "manifested_v1"
    assert manifested_entry.name == "Manifested replay"
    assert manifested_entry.source == "curated fixture"
    assert manifested_entry.source_path == "examples/backtests/manifested/manifest.toml"
    assert manifested_entry.content_hash is not None
    assert manifested_entry.validation.valid
    assert manifested_entry.validation.total_records == 1
    assert manifested_entry.validation.scored_records == 1
    assert manifested_entry.validation.byte_count > 0
    assert manifested_entry.dataset_record_limit == 10_000
    assert manifested_entry.record_byte_limit == 1024 * 1024
    assert entries[1].source_kind == "directory"
    assert entries[1].validation.total_records == 2
    assert entries[2].source_kind == "jsonl"


def test_replay_preflight_is_read_only_and_explicitly_has_no_live_spend(
    tmp_path: Path,
) -> None:
    repository = _repository(tmp_path)
    records = repository / "examples/backtests/safe.jsonl"
    _write_record(records, "safe", outcome=True)
    blob_root = tmp_path / "blobs"
    service = ReplayService(
        catalog=ReplayCatalog(repository),
        blob_store=BlobStore(blob_root),
    )

    preflight = service.preflight("examples:safe.jsonl")

    assert preflight.ready
    assert preflight.blockers == ()
    assert preflight.mode == "deterministic_pipeline_replay"
    assert preflight.execution_notice == REPLAY_EXECUTION_NOTICE
    assert not preflight.uses_live_gemini
    assert not preflight.uses_firecrawl
    assert not preflight.uses_network
    assert preflight.firecrawl_credit_ceiling == 0
    assert preflight.dataset.content_hash is not None
    assert not blob_root.exists()


async def test_replay_execution_uses_shared_pipeline_and_stores_canonical_summary(
    tmp_path: Path,
) -> None:
    repository = _repository(tmp_path)
    records = repository / "data/replays/scored.jsonl"
    _write_record(records, "scored", outcome=True)
    blob_store = BlobStore(tmp_path / "blobs")
    service = ReplayService(
        catalog=ReplayCatalog(repository),
        blob_store=blob_store,
    )
    preflight = service.preflight("replays:scored.jsonl")
    assert preflight.dataset.content_hash is not None
    progress: list[BacktestProgress] = []

    result = await service.execute(
        "replays:scored.jsonl",
        expected_content_hash=preflight.dataset.content_hash,
        on_progress=progress.append,
    )
    repeated = await service.execute(
        "replays:scored.jsonl",
        expected_content_hash=preflight.dataset.content_hash,
    )

    assert [(row.completed_records, row.total_records) for row in progress] == [
        (0, 1),
        (1, 1),
    ]
    assert result.mode == "deterministic_pipeline_replay"
    assert result.summary.mode == "deterministic_pipeline_replay"
    assert result.summary.total_cases == 1
    assert result.summary.scored_cases == 1
    assert result.summary.dataset is not None
    assert result.summary.dataset.source_path == "data/replays/scored.jsonl"
    assert result.summary_payload == result.summary.model_dump(mode="json")
    assert result.summary_artifact_hash == sha256_json(result.summary_payload)
    assert blob_store.get_json(result.summary_artifact_hash) == result.summary_payload
    assert result.summary_artifact_byte_count == blob_store.byte_count(
        result.summary_artifact_hash
    )
    assert repeated.summary_payload == result.summary_payload
    assert repeated.summary_artifact_hash == result.summary_artifact_hash


async def test_replay_execution_rechecks_fingerprint_and_cancels_between_records(
    tmp_path: Path,
) -> None:
    repository = _repository(tmp_path)
    records = repository / "examples/backtests/two.jsonl"
    _write_records(records, ("first", "second"))
    service = ReplayService(
        catalog=ReplayCatalog(repository),
        blob_store=BlobStore(tmp_path / "blobs"),
    )
    preflight = service.preflight("examples:two.jsonl")
    assert preflight.dataset.content_hash is not None
    original_hash = preflight.dataset.content_hash

    _write_records(records, ("changed-first", "second"))
    with pytest.raises(ReplayDatasetChangedError, match="changed after preflight"):
        await service.execute(
            "examples:two.jsonl",
            expected_content_hash=original_hash,
        )

    current = service.preflight("examples:two.jsonl")
    assert current.dataset.content_hash is not None
    cancelled = False
    progress: list[BacktestProgress] = []

    def record_progress(event: BacktestProgress) -> None:
        nonlocal cancelled
        progress.append(event)
        if event.completed_records == 1:
            cancelled = True

    with pytest.raises(asyncio.CancelledError):
        await service.execute(
            "examples:two.jsonl",
            expected_content_hash=current.dataset.content_hash,
            on_progress=record_progress,
            is_cancelled=lambda: cancelled,
        )

    assert [(row.completed_records, row.case_id) for row in progress] == [
        (0, None),
        (1, "changed-first"),
    ]


async def test_replay_catalog_rejects_paths_traversal_and_symlink_escapes(
    tmp_path: Path,
) -> None:
    repository = _repository(tmp_path)
    outside = tmp_path / "outside.jsonl"
    _write_record(outside, "outside")

    traversal = repository / "examples/backtests/traversal"
    traversal.mkdir()
    (traversal / "manifest.toml").write_text(
        'record_files = ["../../../../outside.jsonl"]\n',
        encoding="utf-8",
    )
    symlink = repository / "data/replays/symlink"
    symlink.mkdir()
    (symlink / "escaped.jsonl").symlink_to(outside)
    (symlink / "manifest.toml").write_text(
        'record_files = ["escaped.jsonl"]\n',
        encoding="utf-8",
    )
    external_manifest = tmp_path / "external-manifest.toml"
    external_manifest.write_text('record_files = ["outside.jsonl"]\n', encoding="utf-8")
    linked_manifest = repository / "data/replays/linked-manifest"
    linked_manifest.mkdir()
    _write_record(linked_manifest / "records.jsonl", "linked-manifest")
    (linked_manifest / "manifest.toml").symlink_to(external_manifest)
    service = ReplayService(
        catalog=ReplayCatalog(repository),
        blob_store=BlobStore(tmp_path / "blobs"),
    )

    traversal_preflight = service.preflight("examples:traversal")
    symlink_preflight = service.preflight("replays:symlink")
    linked_manifest_preflight = service.preflight("replays:linked-manifest")

    assert not traversal_preflight.ready
    assert "path traversal" in traversal_preflight.blockers[0]
    assert not symlink_preflight.ready
    assert "symlink" in symlink_preflight.blockers[0]
    assert not linked_manifest_preflight.ready
    assert "manifests cannot be symlinks" in linked_manifest_preflight.blockers[0]
    with pytest.raises(ReplayCatalogError, match="unknown replay catalog ID"):
        service.preflight("../outside.jsonl")
    with pytest.raises(ReplayCatalogError, match="unknown replay catalog ID"):
        service.preflight(str(outside))
    with pytest.raises(ReplayDatasetInvalidError, match="is invalid"):
        await service.execute(
            "examples:traversal",
            expected_content_hash="0" * 64,
        )


def _repository(tmp_path: Path) -> Path:
    repository = tmp_path / "repository"
    (repository / "examples/backtests").mkdir(parents=True)
    (repository / "data/replays").mkdir(parents=True)
    return repository


def _write_records(path: Path, case_ids: tuple[str, ...]) -> None:
    path.write_text(
        "\n".join(json.dumps(_record_payload(case_id)) for case_id in case_ids) + "\n",
        encoding="utf-8",
    )


def _write_record(path: Path, case_id: str, *, outcome: bool | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        f"{json.dumps(_record_payload(case_id, outcome=outcome))}\n",
        encoding="utf-8",
    )


def _record_payload(
    case_id: str,
    *,
    outcome: bool | None = None,
) -> dict[str, JsonValue]:
    payload: dict[str, JsonValue] = {
        "case_id": case_id,
        "as_of": "2026-01-01T00:00:00Z",
        "snapshot_at": "2026-01-01T00:00:00Z",
        "market": {
            "ticker": "KXABC-26DEC31-T1",
            "title": "Will the event happen?",
            "rules_primary": "Resolves Yes if the event happens.",
            "settlement_sources": "Official source",
            "yes_bid": 40,
            "yes_ask": 44,
            "no_ask": 60,
            "volume": 1000,
        },
    }
    if outcome is not None:
        payload["outcome"] = outcome
        payload["resolved_at"] = "2026-01-02T00:00:00Z"
    return payload
