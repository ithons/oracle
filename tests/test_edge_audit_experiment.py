from __future__ import annotations

from pathlib import Path

import pytest
import typer

from oracle.cli.main import _require_live_experiment_cost_confirmation
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RecommendationAction
from oracle.experiments.edge_audit import (
    EdgeAuditExperimentConfig,
    EdgeAuditExperimentRecord,
    EdgeAuditMarketSpec,
    build_experiment_summary,
    record_from_result,
    render_edge_audit_table,
    resolve_edge_audit_ticker,
    shadow_policy_return,
    write_jsonl_record,
)
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    RecommendationSide,
    ShadowPolicyId,
    ShadowPolicyResult,
    TradeCandidate,
)


def test_live_experiment_requires_explicit_bounded_cost_confirmation() -> None:
    with pytest.raises(
        typer.BadParameter,
        match="may use up to 42 Firecrawl credits before cache hits",
    ):
        _require_live_experiment_cost_confirmation(confirmed=False, market_count=3)

    _require_live_experiment_cost_confirmation(confirmed=True, market_count=3)


class FakeListingClient:
    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        return {
            "markets": [
                {
                    "ticker": "KXSERIES-ALT",
                    "yes_bid": 40,
                    "yes_ask": 45,
                    "no_bid": 55,
                    "no_ask": 60,
                },
                {
                    "ticker": "KXSERIES-OTHER",
                    "yes_bid": 0,
                    "yes_ask": 1,
                },
            ]
        }


class PaginatedListingClient:
    def __init__(self) -> None:
        self.cursors: list[str | None] = []

    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        self.cursors.append(cursor)
        if cursor is None:
            return {
                "markets": [{"ticker": "KXSERIES-OTHER"}],
                "cursor": "next-page",
            }
        return {"markets": [{"ticker": "KXSERIES-TARGET"}]}


async def test_resolve_edge_audit_ticker_refuses_implicit_replacement() -> None:
    spec = EdgeAuditMarketSpec(
        ticker="KXSERIES-CLOSED",
        series_ticker="KXSERIES",
    )

    with pytest.raises(ValueError, match="update the experiment basket explicitly"):
        await resolve_edge_audit_ticker(spec, FakeListingClient())


async def test_resolve_edge_audit_ticker_keeps_exact_open_market() -> None:
    spec = EdgeAuditMarketSpec(
        ticker="KXSERIES-ALT",
        series_ticker="KXSERIES",
    )

    resolved = await resolve_edge_audit_ticker(spec, FakeListingClient())

    assert resolved == "KXSERIES-ALT"


async def test_resolve_edge_audit_ticker_checks_bounded_pagination() -> None:
    client = PaginatedListingClient()
    spec = EdgeAuditMarketSpec(
        ticker="KXSERIES-TARGET",
        series_ticker="KXSERIES",
    )

    resolved = await resolve_edge_audit_ticker(spec, client)

    assert resolved == spec.ticker
    assert client.cursors == [None, "next-page"]


async def test_edge_audit_record_jsonl_and_table(tmp_path: Path) -> None:
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KXABC-26DEC31-T1",
                event_ticker="KXABC",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.44,
                    no_bid=0.55,
                    no_ask=0.6,
                    liquidity=100.0,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")
    record = record_from_result(
        experiment_id="edge_audit_test",
        requested_ticker="KXABC-26DEC31-T1",
        run_id="run_1",
        result=result,
        label="test market",
        domain="test",
    )
    path = tmp_path / "audit.jsonl"

    write_jsonl_record(path, record)
    summary = build_experiment_summary(
        experiment_id="edge_audit_test",
        output_path=path,
        records=(record,),
        failures=(),
        min_valid_markets=1,
    )
    table = render_edge_audit_table((record,), summary)

    assert path.read_text(encoding="utf-8").count("\n") == 1
    assert summary.cohort_complete
    assert "EDGE AUDIT EXPERIMENT" in table
    assert "KXABC-26DEC31-T1" in table
    assert "Shadow policy actions:" in table
    assert "Trade candidates:" in table
    assert record.shadow_policies


def test_edge_audit_table_ranks_trade_candidates() -> None:
    stronger = _candidate_record("KXSTRONG-26DEC31-T1", point_edge=0.09)
    weaker = _candidate_record("KXWEAK-26DEC31-T1", point_edge=0.04)
    summary = build_experiment_summary(
        experiment_id="edge_audit_test",
        output_path=Path("audit.jsonl"),
        records=(weaker, stronger),
        failures=(),
        min_valid_markets=1,
    )

    table = render_edge_audit_table((weaker, stronger), summary)

    assert "2 paper candidates; BUY NO: 2" in table
    assert "TRADE CANDIDA" not in table
    assert table.index("1. KXSTRONG-26DEC31-T1") < table.index("2. KXWEAK-26DEC31-T1")


def test_shadow_policy_return_scores_paper_trade() -> None:
    buy_yes = ShadowPolicyResult(
        policy_id=ShadowPolicyId.POINT_EDGE_ONLY,
        action=RecommendationAction.BUY_YES,
        executable_price=0.35,
    )
    buy_no = ShadowPolicyResult(
        policy_id=ShadowPolicyId.POINT_EDGE_ONLY,
        action=RecommendationAction.BUY_NO,
        executable_price=0.4,
    )
    no_edge = ShadowPolicyResult(
        policy_id=ShadowPolicyId.POINT_EDGE_ONLY,
        action=RecommendationAction.NO_EDGE,
    )

    assert shadow_policy_return(buy_yes, outcome=True, fee_per_contract=0.01) == 0.64
    assert shadow_policy_return(buy_yes, outcome=False, fee_per_contract=0.01) == -0.36
    assert shadow_policy_return(buy_no, outcome=False) == 0.6
    assert shadow_policy_return(no_edge, outcome=True) is None


def test_edge_audit_config_requires_markets() -> None:
    config = EdgeAuditExperimentConfig(
        experiment_id="edge_audit_test",
        markets=(EdgeAuditMarketSpec(ticker="KXABC-26DEC31-T1"),),
    )

    assert config.markets[0].ticker == "KXABC-26DEC31-T1"


def _candidate_record(ticker: str, *, point_edge: float) -> EdgeAuditExperimentRecord:
    candidate = TradeCandidate(
        action=RecommendationAction.BUY_NO,
        side=RecommendationSide.NO,
        executable_price=0.4,
        probability=0.5 + point_edge,
        conservative_probability=0.35,
        point_edge=point_edge,
        conservative_edge=-0.05,
        conservative_shortfall=0.07,
        uncertainty_gap=point_edge + 0.05,
        break_even_probability=0.4,
        actionable_probability=0.43,
        note="paper test",
    )
    return EdgeAuditExperimentRecord(
        experiment_id="edge_audit_test",
        requested_ticker=ticker,
        market_ticker=ticker,
        run_id=f"run_{ticker}",
        created_at=utc_now(),
        raw_probability=0.5,
        final_probability=0.5,
        market_probability=0.45,
        production_action=RecommendationAction.NO_EDGE,
        primary_rejection_reason=EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED,
        shadow_policies=(),
        trade_candidate=candidate,
    )
