from __future__ import annotations

import json
from pathlib import Path

import pytest

import oracle.evaluation.backtest as backtest_module
from oracle.core.hashing import sha256_bytes, sha256_json
from oracle.core.types import JsonValue
from oracle.evaluation.backtest import (
    BacktestDatasetMetadata,
    BacktestInputRecord,
    BacktestLeakageError,
    build_backtest_record_payload,
    load_backtest_dataset,
    load_backtest_dataset_bundle,
    load_backtest_records,
    run_backtest,
    validate_backtest_dataset,
)
from oracle.persistence.blob_store import BlobStore


async def test_backtest_replays_jsonl_records_and_scores_outcomes(tmp_path: Path) -> None:
    records_path = tmp_path / "records.jsonl"
    records_path.write_text(
        json.dumps(
            {
                "case_id": "case-a",
                "as_of": "2026-01-01T00:00:00Z",
                "snapshot_at": "2026-01-01T00:00:00Z",
                "resolved_at": "2026-01-02T00:00:00Z",
                "outcome": True,
                "market": _market_payload(),
            }
        ),
        encoding="utf-8",
    )
    records = load_backtest_records(records_path)

    dataset = BacktestDatasetMetadata(
        dataset_id="dataset_fixture",
        source_path=str(records_path),
        name="fixture",
    )
    summary = await run_backtest(
        records,
        blob_store=BlobStore(tmp_path / "blobs"),
        dataset=dataset,
    )

    assert summary.dataset == dataset
    assert summary.total_cases == 1
    assert summary.scored_cases == 1
    assert summary.mode == "deterministic_pipeline_replay"
    assert summary.mean_market_brier is not None
    assert summary.mean_raw_brier is not None
    assert summary.mean_final_brier is not None
    assert summary.mean_raw_log_loss is not None
    assert summary.mean_final_log_loss is not None
    assert summary.cases[0].case_id == "case-a"
    assert summary.cases[0].market_ticker == "KXABC-26DEC31-T1"
    assert 0.0 <= summary.cases[0].raw_probability <= 1.0
    assert 0.0 <= summary.cases[0].final_probability <= 1.0
    assert summary.cases[0].market_probability == pytest.approx(0.42)
    assert summary.cases[0].market_evaluation is not None
    assert summary.cases[0].raw_brier_improvement is not None
    assert summary.cases[0].final_brier_improvement is not None
    assert len(summary.cases[0].agent_evaluations) == 12
    assert len(summary.agent_scores) == 12
    assert {
        (score.agent_id, score.phase, score.count)
        for score in summary.agent_scores
        if score.agent_id == "integrator"
    } == {
        ("integrator", "blind_revision", 1),
        ("integrator", "market_aware", 1),
    }


async def test_backtest_rejects_outcome_known_before_replay_time(tmp_path: Path) -> None:
    record = BacktestInputRecord(
        case_id="leaky",
        as_of="2026-01-02T00:00:00Z",
        snapshot_at="2026-01-02T00:00:00Z",
        resolved_at="2026-01-01T00:00:00Z",
        outcome=True,
        raw_market=_market_payload(),
    )

    with pytest.raises(BacktestLeakageError, match="resolves before replay as_of"):
        await run_backtest((record,), blob_store=BlobStore(tmp_path / "blobs"))


async def test_backtest_requires_snapshot_provenance(tmp_path: Path) -> None:
    record = BacktestInputRecord(
        case_id="missing-provenance",
        as_of="2026-01-01T00:00:00Z",
        raw_market=_market_payload(),
    )

    with pytest.raises(BacktestLeakageError, match="snapshot_at provenance"):
        await run_backtest((record,), blob_store=BlobStore(tmp_path / "blobs"))


async def test_replay_treats_legacy_one_as_one_cent(tmp_path: Path) -> None:
    market = _market_payload()
    market.update({"yes_bid": 1, "yes_ask": 2})
    record = BacktestInputRecord(
        case_id="one-cent",
        as_of="2026-01-01T00:00:00Z",
        snapshot_at="2026-01-01T00:00:00Z",
        raw_market=market,
    )

    summary = await run_backtest((record,), blob_store=BlobStore(tmp_path / "blobs"))

    assert summary.cases[0].market_probability == pytest.approx(0.015)


async def test_replay_rejects_fractional_legacy_cents(tmp_path: Path) -> None:
    market = _market_payload()
    market.update({"yes_bid": 1.01, "yes_ask": 2.01})
    record = BacktestInputRecord(
        case_id="ambiguous-cents",
        as_of="2026-01-01T00:00:00Z",
        snapshot_at="2026-01-01T00:00:00Z",
        raw_market=market,
    )

    with pytest.raises(BacktestLeakageError, match="no usable market probability"):
        await run_backtest((record,), blob_store=BlobStore(tmp_path / "blobs"))


def test_load_backtest_dataset_reads_manifest_shards_in_order(tmp_path: Path) -> None:
    first = tmp_path / "part-001.jsonl"
    second = tmp_path / "part-002.jsonl"
    _write_backtest_record(first, "case-a")
    _write_backtest_record(second, "case-b")
    manifest = tmp_path / "manifest.toml"
    manifest.write_text(
        "\n".join(
            (
                'dataset_id = "dataset_fixture"',
                'name = "fixture"',
                'description = "Two deterministic replay records."',
                'source = "local test fixture"',
                'temporal_policy = "records are evaluated as of their as_of timestamps"',
                'tags = ["test", "deterministic"]',
                'record_files = ["part-001.jsonl", "part-002.jsonl"]',
            )
        ),
        encoding="utf-8",
    )

    records = load_backtest_dataset(manifest)
    dataset = load_backtest_dataset_bundle(manifest)

    assert [record.case_id for record in records] == ["case-a", "case-b"]
    assert dataset.metadata.dataset_id == "dataset_fixture"
    assert dataset.metadata.name == "fixture"
    assert dataset.metadata.description == "Two deterministic replay records."
    assert dataset.metadata.source == "local test fixture"
    assert dataset.metadata.temporal_policy == (
        "records are evaluated as of their as_of timestamps"
    )
    assert dataset.metadata.tags == ("test", "deterministic")
    assert [record.case_id for record in dataset.records] == ["case-a", "case-b"]


def test_load_backtest_dataset_reads_directory_shards_in_sorted_order(tmp_path: Path) -> None:
    _write_backtest_record(tmp_path / "b.jsonl", "case-b")
    _write_backtest_record(tmp_path / "a.jsonl", "case-a")

    records = load_backtest_dataset(tmp_path)

    assert [record.case_id for record in records] == ["case-a", "case-b"]


def test_dataset_fingerprint_depends_on_contents_not_path(tmp_path: Path) -> None:
    first = tmp_path / "first" / "records.jsonl"
    second = tmp_path / "second" / "records.jsonl"
    first.parent.mkdir()
    second.parent.mkdir()
    _write_backtest_record(first, "same-case")
    second.write_bytes(first.read_bytes())

    first_dataset = load_backtest_dataset_bundle(first)
    second_dataset = load_backtest_dataset_bundle(second)

    assert first_dataset.metadata.dataset_id == second_dataset.metadata.dataset_id
    assert first_dataset.metadata.content_hash == second_dataset.metadata.content_hash
    assert first_dataset.metadata.content_hash == sha256_json(
        {"record_content_hashes": [sha256_bytes(first.read_bytes())]}
    )

    _write_backtest_record(second, "changed-case")
    changed_dataset = load_backtest_dataset_bundle(second)
    assert changed_dataset.metadata.content_hash != first_dataset.metadata.content_hash


def test_replay_reader_rejects_oversized_shards_and_records(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized_shard = tmp_path / "oversized-shard.jsonl"
    oversized_shard.write_bytes(b"x" * 17)
    monkeypatch.setattr(backtest_module, "MAX_REPLAY_SHARD_BYTES", 16)

    with pytest.raises(ValueError, match="replay shard exceeds 16 bytes"):
        load_backtest_records(oversized_shard)

    monkeypatch.setattr(backtest_module, "MAX_REPLAY_SHARD_BYTES", 1024)
    oversized_record = tmp_path / "oversized-record.jsonl"
    oversized_record.write_bytes(b'{"value":"123456789"}\n')
    monkeypatch.setattr(backtest_module, "MAX_REPLAY_RECORD_BYTES", 12)

    with pytest.raises(ValueError, match="replay record exceeds 12 bytes at line 1"):
        load_backtest_records(oversized_record)


def test_replay_dataset_record_limit_applies_across_manifest_shards(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_backtest_record(tmp_path / "first.jsonl", "case-a")
    _write_backtest_record(tmp_path / "second.jsonl", "case-b")
    manifest = tmp_path / "manifest.toml"
    manifest.write_text(
        'record_files = ["first.jsonl", "second.jsonl"]\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(backtest_module, "MAX_REPLAY_DATASET_RECORDS", 1)

    with pytest.raises(ValueError, match="replay dataset exceeds 1 records"):
        load_backtest_dataset_bundle(manifest)


def test_replay_reader_rejects_invalid_utf8_with_line_number(tmp_path: Path) -> None:
    records_path = tmp_path / "invalid.jsonl"
    valid_record = json.dumps({"market": _market_payload()}).encode("utf-8")
    records_path.write_bytes(valid_record + b"\n\xff\n")

    with pytest.raises(ValueError, match="invalid UTF-8 at line 2"):
        load_backtest_records(records_path)


def test_validate_backtest_dataset_allows_warning_only_records(tmp_path: Path) -> None:
    _write_backtest_record(tmp_path / "records.jsonl", "case-a")
    dataset = load_backtest_dataset_bundle(tmp_path / "records.jsonl")

    validation = validate_backtest_dataset(dataset)

    assert validation.valid
    assert validation.total_records == 1
    assert validation.scored_records == 0
    assert {issue.severity for issue in validation.issues} == {"warning"}


def test_validate_backtest_dataset_rejects_duplicates_and_temporal_leakage(
    tmp_path: Path,
) -> None:
    records_path = tmp_path / "records.jsonl"
    records_path.write_text(
        "\n".join(
            json.dumps(record)
            for record in (
                {
                    "case_id": "duplicate",
                    "as_of": "2026-01-02T00:00:00Z",
                    "snapshot_at": "2026-01-01T00:00:00Z",
                    "resolved_at": "2026-01-03T00:00:00Z",
                    "outcome": True,
                    "market": _market_payload(),
                },
                {
                    "case_id": "duplicate",
                    "as_of": "2026-01-02T00:00:00Z",
                    "snapshot_at": "2026-01-01T00:00:00Z",
                    "resolved_at": "2026-01-01T00:00:00Z",
                    "outcome": False,
                    "market": _market_payload(),
                },
            )
        ),
        encoding="utf-8",
    )
    dataset = load_backtest_dataset_bundle(records_path)

    validation = validate_backtest_dataset(dataset)

    assert not validation.valid
    assert validation.scored_records == 2
    assert {issue.message for issue in validation.issues if issue.severity == "error"} == {
        "duplicate case_id also seen at index 0",
        "record resolves before replay as_of",
    }


def test_synthetic_example_backtest_dataset_validates() -> None:
    dataset = load_backtest_dataset_bundle(
        Path("examples/backtests/synthetic/manifest.toml")
    )

    validation = validate_backtest_dataset(dataset)

    assert validation.valid
    assert validation.dataset.dataset_id == "example_synthetic_v1"
    assert validation.total_records == 1
    assert validation.scored_records == 1
    assert validation.issues == ()


def test_build_backtest_record_payload_emits_loadable_jsonl_record(tmp_path: Path) -> None:
    payload = build_backtest_record_payload(
        raw_market=_market_payload(),
        raw_orderbook={"orderbook": {"yes": [[40, 10]]}},
        case_id="curated-case",
        as_of="2026-01-01T00:00:00Z",
        snapshot_at="2026-01-01T00:00:00Z",
        outcome=True,
        resolved_at="2026-01-02T00:00:00Z",
    )
    records_path = tmp_path / "records.jsonl"
    records_path.write_text(f"{json.dumps(payload)}\n", encoding="utf-8")

    records = load_backtest_records(records_path)

    assert records[0].case_id == "curated-case"
    assert records[0].snapshot_at == "2026-01-01T00:00:00Z"
    assert records[0].outcome is True
    assert records[0].raw_orderbook == {"orderbook": {"yes": [[40, 10]]}}


def _write_backtest_record(path: Path, case_id: str) -> None:
    payload = {
        "case_id": case_id,
        "as_of": "2026-01-01T00:00:00Z",
        "snapshot_at": "2026-01-01T00:00:00Z",
        "market": _market_payload(),
    }
    path.write_text(
        f"{json.dumps(payload)}\n",
        encoding="utf-8",
    )


def _market_payload() -> dict[str, JsonValue]:
    return {
        "ticker": "KXABC-26DEC31-T1",
        "title": "Will the event happen?",
        "rules_primary": "Resolves Yes if the event happens.",
        "settlement_sources": "Official source",
        "yes_bid": 40,
        "yes_ask": 44,
        "no_ask": 60,
        "volume": 1000,
    }
