from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from pytest import MonkeyPatch
from typer.testing import CliRunner

from oracle.cli.main import app
from oracle.core.types import RecommendationAction
from oracle.evaluation.policy import (
    PolicyDecision,
    PolicyDecisionSource,
    evaluate_policy_decision,
    summarize_all_policies,
)
from oracle.recommendation.schemas import EdgeAuditRejectionReason, RecommendationSide
from oracle.reporting.policy import render_policy_report


def test_policy_report_renders_policy_and_uncertainty_sections() -> None:
    decisions = (
        PolicyDecision(
            decision_id="d1",
            run_id="run_1",
            market_ticker="KXABC-26DEC31-T1",
            policy_id="paper_candidate",
            source=PolicyDecisionSource.TRADE_CANDIDATE,
            action=RecommendationAction.BUY_NO,
            side=RecommendationSide.NO,
            executable_price=0.3,
            point_edge=0.07,
            primary_rejection_reason=EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED,
            decided_at=_time(),
        ),
    )
    evaluations = tuple(
        evaluate_policy_decision(
            decision,
            outcome=False,
            resolved_at=_time() + timedelta(seconds=1),
        )
        for decision in decisions
    )

    report = render_policy_report(summarize_all_policies(decisions, evaluations), evaluations)

    assert report.startswith("POLICY REPORT\n")
    assert "paper_candidate" in report
    assert "UNCERTAINTY-BLOCKED ACTIONS" in report
    assert "PAPER CANDIDATES" in report
    assert "1 resolved candidates" in report


def test_policy_report_cli_handles_empty_database(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    database_url = f"sqlite+pysqlite:///{tmp_path / 'oracle.sqlite3'}"
    blob_dir = tmp_path / "blobs"
    (config_dir / "default.toml").write_text(
        f"""
[database]
url = "{database_url}"

[storage]
blob_dir = "{blob_dir}"

[kalshi]
base_url = "https://kalshi.test/trade-api/v2"
demo_base_url = "https://demo.kalshi.test/trade-api/v2"
timeout_seconds = 20

[llm]
provider = "vertex"
model = "gemini-3.6-flash"
thinking_level = "high"

[forecasting]
min_recommendation_edge = 0.02
uncertainty_buffer = 0.01
""".strip()
        + "\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    result = CliRunner().invoke(app, ["policy-report"])

    assert result.exit_code == 0
    assert "No policy decisions have been recorded." in result.output


def _time() -> datetime:
    return datetime(2026, 1, 1, tzinfo=UTC)
