from __future__ import annotations

import json
from pathlib import Path

import pytest

from oracle.core.types import JsonValue
from oracle.evaluation.backtest import (
    BacktestInputRecord,
    BacktestLeakageError,
    load_backtest_records,
    run_backtest,
)
from oracle.persistence.blob_store import BlobStore


async def test_backtest_replays_jsonl_records_and_scores_outcomes(tmp_path: Path) -> None:
    records_path = tmp_path / "records.jsonl"
    records_path.write_text(
        json.dumps(
            {
                "case_id": "case-a",
                "as_of": "2026-01-01T00:00:00Z",
                "resolved_at": "2026-01-02T00:00:00Z",
                "outcome": True,
                "market": _market_payload(),
            }
        ),
        encoding="utf-8",
    )
    records = load_backtest_records(records_path)

    summary = await run_backtest(records, blob_store=BlobStore(tmp_path / "blobs"))

    assert summary.total_cases == 1
    assert summary.scored_cases == 1
    assert summary.mean_raw_brier is not None
    assert summary.mean_final_brier is not None
    assert summary.mean_raw_log_loss is not None
    assert summary.mean_final_log_loss is not None
    assert summary.cases[0].case_id == "case-a"
    assert summary.cases[0].market_ticker == "KXABC-26DEC31-T1"
    assert 0.0 <= summary.cases[0].raw_probability <= 1.0
    assert 0.0 <= summary.cases[0].final_probability <= 1.0
    assert len(summary.cases[0].agent_evaluations) == 12
    assert len(summary.agent_scores) == 12
    assert summary.agent_calibration_weights
    assert "integrator" in summary.agent_calibration_weights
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
        resolved_at="2026-01-01T00:00:00Z",
        outcome=True,
        raw_market=_market_payload(),
    )

    with pytest.raises(BacktestLeakageError, match="resolves before replay as_of"):
        await run_backtest((record,), blob_store=BlobStore(tmp_path / "blobs"))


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
