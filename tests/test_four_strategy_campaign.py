"""One recorded forecast, four isolated strategy portfolios, end to end through the supervisor."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import cast

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.aggregation.schemas import AggregationResult
from oracle.cli.main import render_pnl_report
from oracle.core.types import ForecastPhase
from oracle.market.kalshi_client import KalshiClient
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.models import (
    AggregationRow,
    AllocationPlanRow,
    AlphaSignalRow,
    FillRow,
    ForecastJobRow,
    ForecastRunRow,
    MarketRevealRow,
    MarketRow,
    OrderIntentRow,
    PositionRow,
    ResearchQualityReportRow,
    RiskDecisionRow,
    ValuationRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.recommendation.schemas import MarketReveal
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_supervisor import CampaignSupervisor, job_idempotency_key
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.universe import UniverseEngine
from oracle.trading.paper import PaperClock
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    CampaignMandate,
    LedgerAccount,
    StrategyRules,
    hash_model,
)
from tests.support.kalshi_fixtures import BASE_URL, RECORDED_AT, RecordedKalshi, recorded_market
from tests.test_campaign_supervisor import (
    _ENVELOPE,
    _CountingFinalizer,
    _factory,
    _FakeDispatcher,
    _paper,
    _RecordingUniverseEngine,
)
from tests.test_campaign_universe import _mandate

# The recorded game asks 0.42 YES and 0.59 NO, so no side sits in the default 0.80-0.97
# favorite band; the mandate moves the band to make the baseline trade this book.
_RULES = StrategyRules(favorite_min_price_units=5_500, favorite_max_price_units=6_500)
_TICKER = "KXNBAGAME-26OCT22CLEPHI-CLE"


class _SteppingClock(PaperClock):
    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    async def advance(self, seconds: int) -> None:
        self._now += timedelta(seconds=seconds)


def _four_strategy_mandate() -> CampaignMandate:
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    draft = legacy.model_copy(
        update={
            "created_at": RECORDED_AT - timedelta(days=1),
            "starts_at": RECORDED_AT - timedelta(hours=1),
            "expires_at": RECORDED_AT + timedelta(days=14),
            "strategies": ALL_STRATEGIES,
            "strategy_rules": _RULES,
        }
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def _finish_forecast(factory: sessionmaker[Session], job_id: str) -> None:
    market = recorded_market("market_nba_game.json")
    reveal = MarketReveal(
        market_ticker=_TICKER,
        revealed_at=RECORDED_AT,
        yes_bid=float(cast(str, market["yes_bid_dollars"])),
        yes_ask=float(cast(str, market["yes_ask_dollars"])),
        no_bid=float(cast(str, market["no_bid_dollars"])),
        no_ask=float(cast(str, market["no_ask_dollars"])),
        diagnostics={"fee_type": "quadratic_with_maker_fees"},
    )
    run_id = f"run-{job_id}"
    with factory.begin() as session:
        repository = OperationRepository(session)
        operation = repository.get_by_idempotency_key(job_idempotency_key(job_id))
        assert operation is not None
        repository.claim_next(started_at=RECORDED_AT)
        session.add(MarketRow(ticker=_TICKER, title="Cleveland at Philadelphia"))
        run = ForecastRunRow(
            id=run_id,
            requested_market=_TICKER,
            market_ticker=_TICKER,
            status="running",
            execution_mode="live",
            config_hash=ConfigSnapshotRepository(session).save(
                {
                    "run_manifest": {
                        "recommendation_policy": {
                            "min_recommendation_edge": 0.02,
                            "uncertainty_buffer": 0.01,
                        }
                    }
                }
            ),
            created_at=RECORDED_AT,
            completed_at=None,
            error_type=None,
            error_message=None,
        )
        session.add(run)
        session.flush()
        for phase, probability in (
            (ForecastPhase.BLIND_REVISION, 0.75),
            (ForecastPhase.MARKET_AWARE, 0.70),
        ):
            aggregation = AggregationResult(
                method="equal_weight",
                phase=phase,
                probability=probability,
                interval_lower=probability - 0.05,
                interval_upper=probability + 0.05,
                weights={"agent": 1.0},
                disagreement=0.0,
                consensus_level=0.8,
                diagnostics={},
            )
            session.add(
                AggregationRow(
                    run_id=run_id,
                    phase=phase.value,
                    method=aggregation.method,
                    probability=aggregation.probability,
                    interval_lower=aggregation.interval_lower,
                    interval_upper=aggregation.interval_upper,
                    weights=aggregation.weights,
                    diagnostics=aggregation.diagnostics,
                    payload=aggregation.model_dump(mode="json"),
                )
            )
        session.add(
            MarketRevealRow(
                run_id=run_id,
                purpose="decision",
                revealed_at=reveal.revealed_at,
                yes_bid=reveal.yes_bid,
                yes_ask=reveal.yes_ask,
                no_bid=reveal.no_bid,
                no_ask=reveal.no_ask,
                depth=None,
                spread=0.01,
                payload=reveal.model_dump(mode="json"),
            )
        )
        session.add(
            ResearchQualityReportRow(
                run_id=run_id,
                version=1,
                status="PASS",
                issues_json=[],
                metrics_json={},
                generated_at=RECORDED_AT,
            )
        )
        session.flush()
        repository.link_run(operation.operation_id, run_id, linked_at=RECORDED_AT)
        run.status = "completed"
        run.completed_at = RECORDED_AT
        session.flush()
        repository.mark_succeeded(operation.operation_id, result={"run_id": run_id})


async def test_one_recorded_forecast_trades_four_isolated_portfolios(tmp_path: Path) -> None:
    factory = _factory()
    mandate = _four_strategy_mandate()
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    recorded = RecordedKalshi()
    recorded.restrict_to_recorded_market()
    kalshi = KalshiClient(BASE_URL, transport=recorded.transport)
    scan = await UniverseEngine(
        session_factory=factory, market_client=kalshi, per_forecast_budget=_ENVELOPE
    ).scan(mandate, now=RECORDED_AT)
    assert len(scan.scheduled_job_ids) == 1
    job_id = scan.scheduled_job_ids[0]
    clock = [RECORDED_AT]
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _RecordingUniverseEngine()),
        clock=lambda: clock[0],
        decision_service=CampaignDecisionService(
            session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
        ),
        paper_executor=CampaignPaperExecutor(
            session_factory=factory, market_client=kalshi, clock=_SteppingClock(RECORDED_AT)
        ),
        valuation_service=CampaignValuationService(
            session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
        ),
        settlement_service=CampaignSettlementService(
            session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
        ),
        usage_finalizer=cast(
            CampaignUsageFinalizer, _CountingFinalizer(CampaignUsageFinalizer(factory))
        ),
    )
    supervisor.set_dispatcher(_FakeDispatcher(factory))

    assert await supervisor.run_once() == 0
    _finish_forecast(factory, job_id)
    clock[0] = RECORDED_AT + timedelta(minutes=15)
    assert await supervisor.run_once() == 0

    with factory() as session:
        job = session.get(ForecastJobRow, job_id)
        assert job is not None and job.status == "completed"
        signals = {row.strategy: row for row in session.scalars(select(AlphaSignalRow))}
        intents = {row.strategy: row for row in session.scalars(select(OrderIntentRow))}
        assert set(signals) == set(intents) == {strategy.value for strategy in ALL_STRATEGIES}
        assert {signal.run_id for signal in signals.values()} == {f"run-{job_id}"}
        assert {intent.side for name, intent in intents.items() if name != "favorite_baseline"} == {
            "yes"
        }
        assert intents["favorite_baseline"].side == "no"
        assert signals["favorite_baseline"].payload["reason"] == "favorite_band"
        # The blend sits between the 0.75 blind belief and the 0.415 midpoint.
        assert 4_200 < signals["market_blend"].probability_bps < 7_500
        fills = {
            intent.strategy: tuple(
                session.scalars(select(FillRow).where(FillRow.order_intent_id == intent.id))
            )
            for intent in intents.values()
        }
        assert all(fills.values())
        assert {fill.price_units for fill in fills["favorite_baseline"]} == {5_900}
        assert {fill.price_units for fill in fills["blind_aggregate"]} == {4_200}
        assert all(fill.fee_microdollars > 0 for rows in fills.values() for fill in rows)
        favorite_plan = session.scalars(
            select(AllocationPlanRow).where(AllocationPlanRow.strategy == "favorite_baseline")
        ).one()
        favorite_risk = session.scalars(
            select(RiskDecisionRow).where(RiskDecisionRow.allocation_plan_id == favorite_plan.id)
        ).one()
        assert favorite_risk.payload["disposition"] == "approved"
        ledger = TradingLedgerRepository(session)
        portfolio_ids = {campaign_portfolio_id(mandate.id, s.value) for s in ALL_STRATEGIES}
        assert len(portfolio_ids) == 4
        for strategy in ALL_STRATEGIES:
            projection = ledger.rebuild(campaign_portfolio_id(mandate.id, strategy.value))
            spent = sum(
                fill.principal_microdollars + fill.fee_microdollars
                for fill in fills[strategy.value]
            )
            assert projection.conserved
            assert projection.balances_microdollars[LedgerAccount.CAPITAL] == -1_000_000_000
            # Each portfolio paid only for its own fills, inside the 5% market cap.
            assert 0 < spent <= 50_000_000
            assert projection.balances_microdollars[LedgerAccount.CASH] == 1_000_000_000 - spent

    clock[0] = RECORDED_AT + timedelta(minutes=30)
    assert await supervisor.run_once() == 0
    with factory() as session:
        marks = {
            position.strategy: session.scalars(
                select(ValuationRow).where(ValuationRow.position_id == position.id)
            ).one()
            for position in session.scalars(select(PositionRow))
        }
    assert set(marks) == {strategy.value for strategy in ALL_STRATEGIES}
    # Each side exits at its own best bid: YES at 0.41, the baseline's NO at 0.58.
    assert {name: mark.executable_exit_price_units for name, mark in marks.items()} == {
        "blind_aggregate": 4_100,
        "price_aware_aggregate": 4_100,
        "market_blend": 4_100,
        "favorite_baseline": 5_800,
    }

    recorded.finalize_recorded_market(result="no", settled_at=RECORDED_AT + timedelta(hours=18))
    clock[0] = RECORDED_AT + timedelta(days=1)
    assert await supervisor.run_once() == 0

    with factory() as session:
        summary = mandate_for_reporting(session, now=clock[0])
        assert summary is not None
        pnl = {item.strategy: item for item in mandate_pnl(session, summary)}
        report = render_pnl_report(summary, tuple(pnl.values()), now=clock[0])
    assert list(pnl) == [strategy.value for strategy in ALL_STRATEGIES]
    assert all(item.settled_positions == 1 and item.open_positions == 0 for item in pnl.values())
    assert all(item.reconciles for item in pnl.values())
    assert pnl["favorite_baseline"].realized_microdollars > 0
    assert all(pnl[name].realized_microdollars < 0 for name in pnl if name != "favorite_baseline")
    baseline = pnl["favorite_baseline"]
    assert not baseline.uses_llm
    assert baseline.own_cost_all_in_pnl_microdollars == baseline.trading_pnl_microdollars
    header = next(line for line in report.splitlines() if line.lstrip().startswith("blind_"))
    assert header.split() == [strategy.value for strategy in ALL_STRATEGIES]
    assert "All-in PnL (net, own cost)" in report
    assert "favorite_baseline has no LLM input and zero marginal provider cost" in report

    engine = factory.kw["bind"]
    audit = audit_store(
        engine,
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    assert [finding.code for finding in audit.findings] == []
