from __future__ import annotations

import asyncio
import copy
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.api.trading_routes import portfolio_payload
from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.migrations import _localize_legacy_drawdown_halts
from oracle.persistence.models import (
    ContractVersionRow,
    FillRow,
    ForecastRunRow,
    MarketRow,
    OrderEventRow,
    PortfolioEquityMarkRow,
    PositionRow,
    TradingAlertRow,
)
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import (
    PortfolioRiskHaltRepository,
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.services.campaign_decisions import (
    CampaignDecision,
    CampaignDecisionService,
    _risk_state,
    latest_equity_mark,
    record_equity_mark,
)
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.services.campaign_supervisor import CampaignSupervisor
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.paper_execution import PaperExecutionService
from oracle.services.universe import UniverseEngine
from oracle.trading.paper import PaperBroker, PaperClock, PaperOrderRejectedError
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    AccountEnvironment,
    AlphaSignal,
    CampaignMandate,
    ForecastMode,
    LedgerAccount,
    OperatingModes,
    OrderEventKind,
    OutcomeSide,
    RiskDisposition,
    SignalReason,
    StrategyId,
    StrategyRules,
    TradingMode,
    hash_model,
)
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.fees import incremental_taker_fees_microdollars
from oracle.venue.kalshi.rest import KalshiClient, parse_kalshi_market
from tests.support.kalshi_fixtures import BASE_URL, RECORDED_AT, RecordedKalshi, load_fixture
from tests.test_campaign_universe import _mandate

_TICKER = "KXNBAGAME-26OCT22CLEPHI-CLE"
_CONTRACT_ID = "contract-nba"


class _RecordedClock(PaperClock):
    def __init__(self) -> None:
        self.current = RECORDED_AT

    def now(self) -> datetime:
        return self.current

    async def advance(self, seconds: int) -> None:
        self.current += timedelta(seconds=seconds)


class _CancellingClock(_RecordedClock):
    async def advance(self, seconds: int) -> None:
        raise asyncio.CancelledError


@dataclass
class _Harness:
    recorded: RecordedKalshi
    client: KalshiClient
    factory: sessionmaker[Session]
    clock: _RecordedClock

    def decisions(self) -> CampaignDecisionService:
        return CampaignDecisionService(
            session_factory=self.factory,
            market_client=self.client,
            clock=self.clock.now,
        )

    def executor(self, clock: PaperClock | None = None) -> CampaignPaperExecutor:
        return CampaignPaperExecutor(
            session_factory=self.factory,
            market_client=self.client,
            clock=clock or self.clock,
        )

    def add_signal(
        self,
        signal_id: str,
        *,
        limit: int,
        lower: int,
        probability: int,
        side: OutcomeSide = OutcomeSide.YES,
        strategy: StrategyId = StrategyId.BLIND_AGGREGATE,
        reason: SignalReason | None = None,
    ) -> str:
        draft = AlphaSignal.model_construct(
            id=signal_id,
            mandate_id="campaign-1",
            run_id="run-nba",
            strategy=strategy,
            contract_version_id=_CONTRACT_ID,
            quote_reference="q" * 64,
            probability_bps=probability,
            interval_lower_bps=lower,
            interval_upper_bps=min(10_000, probability + 500),
            side=side,
            limit_price_units=limit,
            fee_microdollars=0,
            point_edge_bps=probability - limit,
            conservative_edge_bps=lower - limit,
            reason=reason,
            created_at=RECORDED_AT,
            signal_hash="0" * 64,
        )
        signal = AlphaSignal.model_validate(
            {**draft.model_dump(), "signal_hash": hash_model(draft, "signal_hash")}
        )
        with self.factory.begin() as session:
            TradingDecisionRepository(session).save_signal(signal)
        return signal.id

    def balance(self, portfolio_id: str, account: LedgerAccount) -> int:
        with self.factory() as session:
            projection = TradingLedgerRepository(session).rebuild(portfolio_id)
            assert projection.conserved
            return projection.balances_microdollars.get(account, 0)

    def latest_event_kind(self, intent_id: str) -> str:
        with self.factory() as session:
            kind = session.execute(
                select(OrderEventRow.kind)
                .where(OrderEventRow.order_intent_id == intent_id)
                .order_by(OrderEventRow.sequence.desc())
                .limit(1)
            ).scalar_one()
            return str(kind)


async def _harness(
    recorded: RecordedKalshi | None = None,
    *,
    mandate: CampaignMandate | None = None,
) -> _Harness:
    recorded = recorded or RecordedKalshi()
    client = KalshiClient(BASE_URL, transport=recorded.transport, retry_delay_seconds=0)
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    payload = await client.get_market_payload(_TICKER)
    market = parse_kalshi_market(cast(dict[str, Any], payload["market"]))
    contract = build_contract_version(market, observed_at=RECORDED_AT)
    mandate = mandate or _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
        session.add(MarketRow(ticker=_TICKER, title=contract.title))
        session.add(
            ForecastRunRow(
                id="run-nba",
                requested_market=_TICKER,
                market_ticker=_TICKER,
                status="completed",
                execution_mode="live",
                config_hash=mandate.forecast_config_hash,
                created_at=RECORDED_AT,
                completed_at=RECORDED_AT,
                error_type=None,
                error_message=None,
            )
        )
        session.add(
            ContractVersionRow(
                id=_CONTRACT_ID,
                ticker=_TICKER,
                event_ticker=contract.event_ticker,
                category=contract.category,
                close_time=contract.close_time,
                observed_at=RECORDED_AT,
                content_hash=contract.content_hash,
                supersedes_id=None,
                payload={},
            )
        )
        runtime_repository = TradingRuntimeRepository(session)
        runtime = runtime_repository.get_or_create()
        runtime_repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.PAPER,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=runtime.version,
        )
    return _Harness(recorded, client, factory, _RecordedClock())


def _fractional_book() -> dict[str, JsonValue]:
    response = load_fixture("orderbook_fractional.json")["response"]
    assert isinstance(response, dict)
    return response


async def _decide(
    harness: _Harness,
    signal_id: str,
    *,
    mandate: CampaignMandate | None = None,
) -> CampaignDecision:
    decision = await harness.decisions().decide(
        mandate=mandate or _mandate(max_daily_forecasts=1, max_forecasts=1),
        signal_id=signal_id,
    )
    assert decision is not None
    return decision


async def test_partial_take_of_a_deep_level_reserves_the_fee_actually_charged() -> None:
    # The recorded book offers 621k YES contracts at $0.42; the 5% market cap takes ~118.
    harness = await _harness()
    signal_id = harness.add_signal("signal-deep", limit=4_200, lower=5_500, probability=6_000)

    decision = await _decide(harness, signal_id)
    assert decision.intent is not None
    assert 0 < decision.intent.quantity_units < 62_115_538
    assert decision.risk.approved_reservation_microdollars <= 50_000_000

    execution = await harness.executor().execute(decision)

    assert execution is not None
    spent = sum(fill.principal_microdollars + fill.fee_microdollars for fill in execution.fills)
    assert sum(fill.quantity_units for fill in execution.fills) == decision.intent.quantity_units
    assert spent == decision.risk.approved_reservation_microdollars
    assert harness.balance(decision.portfolio_id, LedgerAccount.RESERVED_CASH) == 0


async def test_dust_levels_are_priced_exactly_instead_of_crashing() -> None:
    # A 0.25-contract YES offer at $0.77 costs $0.20 once cent rounding is charged, which is
    # the whole conservative payout; the old per-level fee made MarginalBlock raise here.
    recorded = RecordedKalshi()
    recorded.orderbook = _fractional_book()
    harness = await _harness(recorded)
    signal_id = harness.add_signal("signal-dust", limit=7_700, lower=8_000, probability=8_500)

    decision = await _decide(harness, signal_id)

    assert decision.intent is None
    assert decision.risk.disposition is RiskDisposition.REJECTED
    assert [violation.code for violation in decision.risk.violations] == ["fees_exceed_edge"]


async def test_multi_level_allocation_is_approved_and_fills_across_levels() -> None:
    recorded = RecordedKalshi()
    recorded.orderbook = _fractional_book()
    harness = await _harness(recorded)
    signal_id = harness.add_signal("signal-ladder", limit=8_600, lower=9_300, probability=9_500)

    decision = await _decide(harness, signal_id)

    assert decision.risk.disposition is RiskDisposition.APPROVED
    assert decision.intent is not None
    assert decision.intent.quantity_units == 225
    execution = await harness.executor().execute(decision)
    assert execution is not None
    assert [(fill.price_units, fill.quantity_units) for fill in execution.fills] == [
        (7_700, 25),
        (8_400, 100),
        (8_600, 100),
    ]
    spent = sum(fill.principal_microdollars + fill.fee_microdollars for fill in execution.fills)
    assert spent == decision.risk.approved_reservation_microdollars


async def test_a_book_that_falls_after_the_decision_never_fills_under_the_entry_floor() -> None:
    mandate = _banded_mandate()
    recorded = RecordedKalshi()
    recorded.orderbook = _fractional_book()
    harness = await _harness(recorded, mandate=mandate)
    signal_id = harness.add_signal("signal-floor", limit=8_600, lower=9_300, probability=9_500)
    decision = await _decide(harness, signal_id, mandate=mandate)
    assert decision.intent is not None
    assert decision.intent.quantity_units == 225

    # Between decision and dispatch a seller drops the ask to 5 cents, under the 10-cent floor.
    recorded.orderbook = cast(
        dict[str, JsonValue],
        {
            "orderbook_fp": {
                "yes_dollars": [],
                "no_dollars": [["0.1400", "1.00"], ["0.9500", "5.00"]],
            }
        },
    )
    execution = await harness.executor().execute(decision)

    assert execution is not None
    assert [(fill.price_units, fill.quantity_units) for fill in execution.fills] == [(8_600, 100)]
    assert execution.cancelled_quantity_units == 125


async def test_a_favorite_book_that_falls_after_the_decision_never_fills_under_its_band() -> None:
    mandate = _banded_mandate()
    recorded = RecordedKalshi()
    recorded.orderbook = _fractional_book()
    harness = await _harness(recorded, mandate=mandate)
    signal_id = harness.add_signal(
        "signal-favorite-floor",
        limit=8_600,
        lower=8_600,
        probability=8_600,
        strategy=StrategyId.FAVORITE_BASELINE,
        reason=SignalReason.FAVORITE_BAND,
    )
    decision = await _decide(harness, signal_id, mandate=mandate)
    assert decision.intent is not None
    assert decision.intent.quantity_units > 100

    # The ask drops to 75 cents: inside the entry band, under the 80-cent favorite floor.
    recorded.orderbook = cast(
        dict[str, JsonValue],
        {
            "orderbook_fp": {
                "yes_dollars": [],
                "no_dollars": [["0.1400", "1.00"], ["0.2500", "5.00"]],
            }
        },
    )
    execution = await harness.executor().execute(decision)

    assert execution is not None
    assert [(fill.price_units, fill.quantity_units) for fill in execution.fills] == [(8_600, 100)]


def _banded_mandate() -> CampaignMandate:
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    # The pre-backtest bands keep these fill-time mechanics on the recorded book's levels.
    rules = StrategyRules(
        favorite_min_price_units=8_000,
        favorite_max_price_units=9_700,
        min_entry_price_units=1_000,
        max_entry_price_units=9_900,
    )
    draft = legacy.model_copy(update={"strategy_rules": rules, "mandate_hash": "0" * 64})
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


async def test_series_fee_multiplier_prices_allocation_fills_and_marks() -> None:
    recorded = RecordedKalshi()
    series = copy.deepcopy(recorded.series)
    cast(dict[str, JsonValue], series["series"])["fee_multiplier"] = 0.5
    recorded.series = series
    harness = await _harness(recorded)
    signal_id = harness.add_signal("signal-half", limit=4_200, lower=5_500, probability=6_000)

    decision = await _decide(harness, signal_id)
    execution = await harness.executor().execute(decision)

    assert execution is not None
    fills = tuple((fill.price_units, fill.quantity_units) for fill in execution.fills)
    expected = incremental_taker_fees_microdollars(fills, fee_multiplier=Decimal("0.5"))
    assert tuple(fill.fee_microdollars for fill in execution.fills) == expected
    assert expected != incremental_taker_fees_microdollars(fills)
    spent = sum(fill.principal_microdollars + fill.fee_microdollars for fill in execution.fills)
    assert spent == decision.risk.approved_reservation_microdollars
    valued = await CampaignValuationService(
        session_factory=harness.factory,
        market_client=harness.client,
        clock=harness.clock.now,
    ).poll()
    assert valued == 1


async def test_flat_fee_series_is_not_traded() -> None:
    recorded = RecordedKalshi()
    series = copy.deepcopy(recorded.series)
    cast(dict[str, JsonValue], series["series"])["fee_type"] = "flat"
    recorded.series = series
    harness = await _harness(recorded)
    signal_id = harness.add_signal("signal-flat", limit=4_200, lower=5_500, probability=6_000)

    decision = await _decide(harness, signal_id)

    assert decision.intent is None
    assert [violation.code for violation in decision.risk.violations] == ["empty_allocation"]


async def test_paused_exchange_index_rejects_the_paper_fill_and_allows_reentry() -> None:
    recorded = RecordedKalshi()
    status = copy.deepcopy(recorded.exchange_status)
    for entry in cast(list[dict[str, JsonValue]], status["exchange_index_statuses"]):
        if entry["exchange_index"] == 3:
            entry["trading_active"] = False
    recorded.exchange_status = status
    harness = await _harness(recorded)
    first = await _decide(
        harness, harness.add_signal("signal-paused", limit=4_200, lower=5_500, probability=6_000)
    )
    assert first.intent is not None

    with pytest.raises(PaperOrderRejectedError, match="exchange index 3"):
        await harness.executor().execute(first)

    assert harness.latest_event_kind(first.intent.id) == OrderEventKind.REJECTED.value
    assert harness.balance(first.portfolio_id, LedgerAccount.RESERVED_CASH) == 0
    second = await _decide(
        harness, harness.add_signal("signal-retry", limit=4_200, lower=5_500, probability=6_000)
    )
    assert second.intent is not None
    assert "active_order_exists" not in {violation.code for violation in second.risk.violations}


async def test_cancelled_dispatch_rejects_and_releases_its_reservation() -> None:
    harness = await _harness()
    decision = await _decide(
        harness, harness.add_signal("signal-cancel", limit=4_200, lower=5_500, probability=6_000)
    )
    assert decision.intent is not None

    with pytest.raises(asyncio.CancelledError):
        await harness.executor(_CancellingClock()).execute(decision)

    assert harness.latest_event_kind(decision.intent.id) == OrderEventKind.REJECTED.value
    assert harness.balance(decision.portfolio_id, LedgerAccount.RESERVED_CASH) == 0


async def test_redeciding_after_a_crash_releases_the_stranded_reservation() -> None:
    harness = await _harness()
    signal_id = harness.add_signal("signal-crash", limit=4_200, lower=5_500, probability=6_000)
    decision = await _decide(harness, signal_id)
    assert decision.intent is not None
    # A process kill after the reservation commit leaves only the CREATED event behind.
    PaperExecutionService(
        session_factory=harness.factory,
        broker=PaperBroker(
            market_client=harness.client,
            clock=harness.clock,
            risk_is_approved=lambda: True,
        ),
        now=harness.clock.now,
    )._persist_reservation(
        decision.intent,
        portfolio_id=decision.portfolio_id,
        reservation_microdollars=decision.risk.approved_reservation_microdollars,
    )
    assert harness.balance(decision.portfolio_id, LedgerAccount.RESERVED_CASH) > 0

    again = await harness.decisions().decide(
        mandate=_mandate(max_daily_forecasts=1, max_forecasts=1),
        signal_id=signal_id,
    )

    assert again is None
    assert harness.latest_event_kind(decision.intent.id) == OrderEventKind.REJECTED.value
    assert harness.balance(decision.portfolio_id, LedgerAccount.RESERVED_CASH) == 0
    assert harness.balance(decision.portfolio_id, LedgerAccount.CASH) == 1_000_000_000


async def test_closed_market_marks_keep_the_last_executable_value_for_drawdown() -> None:
    harness = await _harness()
    decision = await _decide(
        harness, harness.add_signal("signal-open", limit=4_200, lower=5_500, probability=6_000)
    )
    await harness.executor().execute(decision)
    valuation = CampaignValuationService(
        session_factory=harness.factory,
        market_client=harness.client,
        clock=harness.clock.now,
    )
    assert await valuation.poll() == 1
    # A closed market awaiting settlement serves this live empty book.
    harness.recorded.orderbook = {"orderbook_fp": {"no_dollars": [], "yes_dollars": []}}
    harness.clock.current += timedelta(minutes=15)
    assert await valuation.poll() == 1

    later = await _decide(
        harness, harness.add_signal("signal-later", limit=4_200, lower=5_500, probability=6_000)
    )

    codes = {violation.code for violation in later.risk.violations}
    assert "drawdown_halt" not in codes
    with harness.factory() as session:
        mark = latest_equity_mark(session, decision.portfolio_id)
        assert mark is not None
        assert mark.fallback_marked_positions == 1
        assert mark.peak_equity_microdollars == 1_000_000_000
        # The fill marks at the recorded $0.41 bid less exit fees: a spread loss, not a total
        # loss of the ~$50 position.
        assert 0 < mark.drawdown_bps < 100
        runtime = TradingRuntimeRepository(session).get_or_create()
        assert not runtime.risk_halted


def test_equity_marks_carry_a_running_peak() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    observed = (1_000_000_000, 1_200_000_000, 1_100_000_000, 1_250_000_000, 1_000_000_000)
    with factory.begin() as session:
        rows = [
            record_equity_mark(
                session,
                portfolio_id="portfolio-peak",
                bankroll_microdollars=1_000_000_000,
                equity_microdollars=equity,
                fallback_marked_positions=0,
                marked_at=RECORDED_AT + timedelta(minutes=15 * index),
            )
            for index, equity in enumerate(observed)
        ]
        assert [row.peak_equity_microdollars for row in rows] == [
            1_000_000_000,
            1_200_000_000,
            1_200_000_000,
            1_250_000_000,
            1_250_000_000,
        ]
        assert rows[-1].drawdown_bps == 2_000
        assert [row.sequence for row in rows] == [1, 2, 3, 4, 5]
    with factory() as session:
        assert session.query(PortfolioEquityMarkRow).count() == 5
        assert session.query(FillRow).count() == 0


def test_minute_marks_append_every_new_peak_and_throttle_the_rest() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    bankroll = 1_000_000_000
    # A maker tick every minute: equity wanders, sets two new highs, then sits still.
    observed = (
        1_000_000_000,
        1_000_000_000,
        1_010_000_000,
        1_005_000_000,
        1_020_000_000,
        1_018_000_000,
        1_018_000_000,
        *(1_018_000_000 for _ in range(20)),
        1_021_000_000,
        1_019_000_000,
    )
    returned_peaks: list[int] = []
    running_peak = bankroll
    with factory.begin() as session:
        for minute, equity in enumerate(observed):
            running_peak = max(running_peak, equity)
            row = record_equity_mark(
                session,
                portfolio_id="portfolio-minutes",
                bankroll_microdollars=bankroll,
                equity_microdollars=equity,
                fallback_marked_positions=0,
                marked_at=RECORDED_AT + timedelta(minutes=minute),
            )
            returned_peaks.append(row.peak_equity_microdollars)
            # The peak the risk engine reads is the true running peak on every tick.
            assert row.peak_equity_microdollars == running_peak
        # 15 minutes after the last appended mark, a changed equity is due once.
        late = record_equity_mark(
            session,
            portfolio_id="portfolio-minutes",
            bankroll_microdollars=bankroll,
            equity_microdollars=1_015_000_000,
            fallback_marked_positions=0,
            marked_at=RECORDED_AT + timedelta(minutes=len(observed) + 15),
        )
        again = record_equity_mark(
            session,
            portfolio_id="portfolio-minutes",
            bankroll_microdollars=bankroll,
            equity_microdollars=1_015_000_000,
            fallback_marked_positions=0,
            marked_at=RECORDED_AT + timedelta(minutes=len(observed) + 600),
        )
    with factory() as session:
        rows = session.scalars(
            select(PortfolioEquityMarkRow)
            .where(PortfolioEquityMarkRow.portfolio_id == "portfolio-minutes")
            .order_by(PortfolioEquityMarkRow.sequence)
        ).all()
    assert [row.equity_microdollars for row in rows] == [
        1_000_000_000,
        1_010_000_000,
        1_020_000_000,
        # 1,018 is appended once 15 minutes have passed since the 1,020 mark.
        1_018_000_000,
        1_021_000_000,
        1_015_000_000,
    ]
    assert [row.peak_equity_microdollars for row in rows] == [
        1_000_000_000,
        1_010_000_000,
        1_020_000_000,
        1_020_000_000,
        1_021_000_000,
        1_021_000_000,
    ]
    assert max(returned_peaks) == rows[-1].peak_equity_microdollars == max(observed)
    assert late.sequence == again.sequence == len(rows)
    assert rows[-1].drawdown_bps == (1_021_000_000 - 1_015_000_000) * 10_000 // 1_021_000_000


async def test_one_portfolio_drawdown_halts_only_that_portfolio() -> None:
    harness = await _harness()
    blind = campaign_portfolio_id("campaign-1", StrategyId.BLIND_AGGREGATE.value)
    priced = campaign_portfolio_id("campaign-1", StrategyId.PRICE_AWARE_AGGREGATE.value)
    with harness.factory.begin() as session:
        # A 1,200 high-water mark puts the 1,000 bankroll at a 16.7% drawdown.
        record_equity_mark(
            session,
            portfolio_id=blind,
            bankroll_microdollars=1_000_000_000,
            equity_microdollars=1_200_000_000,
            fallback_marked_positions=0,
            marked_at=RECORDED_AT,
        )

    halted = await _decide(
        harness, harness.add_signal("signal-halt", limit=4_200, lower=5_500, probability=6_000)
    )
    again = await _decide(
        harness, harness.add_signal("signal-again", limit=4_200, lower=5_500, probability=6_000)
    )
    sibling = await _decide(
        harness,
        harness.add_signal(
            "signal-sibling",
            limit=4_200,
            lower=5_500,
            probability=6_000,
            strategy=StrategyId.PRICE_AWARE_AGGREGATE,
        ),
    )

    assert halted.intent is None
    assert "drawdown_halt" in {violation.code for violation in halted.risk.violations}
    assert again.intent is None
    assert sibling.intent is not None
    assert not {"drawdown_halt", "risk_halted"} & {
        violation.code for violation in sibling.risk.violations
    }
    with harness.factory() as session:
        halts = PortfolioRiskHaltRepository(session)
        assert halts.get(blind) is not None
        assert halts.get(priced) is None
        assert not TradingRuntimeRepository(session).get_or_create().risk_halted
        assert [
            alert.related_id
            for alert in session.scalars(
                select(TradingAlertRow).where(TradingAlertRow.code == "drawdown_halt")
            )
        ] == [blind]
        summary = mandate_for_reporting(session, now=RECORDED_AT, mandate_id="campaign-1")
        assert summary is not None
        by_strategy = {item.strategy: item for item in mandate_pnl(session, summary)}
        assert by_strategy[StrategyId.BLIND_AGGREGATE.value].risk_halted
        assert not by_strategy[StrategyId.PRICE_AWARE_AGGREGATE.value].risk_halted


async def test_reported_equity_uses_the_risk_engines_fallback_mark_on_a_closed_book() -> None:
    harness = await _harness()
    decision = await _decide(
        harness, harness.add_signal("signal-closed", limit=4_200, lower=5_500, probability=6_000)
    )
    await harness.executor().execute(decision)
    valuation = CampaignValuationService(
        session_factory=harness.factory,
        market_client=harness.client,
        clock=harness.clock.now,
    )
    assert await valuation.poll() == 1
    harness.recorded.orderbook = {"orderbook_fp": {"no_dollars": [], "yes_dollars": []}}
    harness.clock.current += timedelta(minutes=15)
    assert await valuation.poll() == 1

    with harness.factory() as session:
        mark = latest_equity_mark(session, decision.portfolio_id)
        assert mark is not None
        summary = mandate_for_reporting(session, now=harness.clock.now(), mandate_id="campaign-1")
        assert summary is not None
        blind = mandate_pnl(session, summary)[0]
        positions = portfolio_payload(
            session, now=harness.clock.now(), mandate_id="campaign-1"
        ).positions

    # One valuation for equity, PnL and drawdown: no full-principal loss on an empty book.
    assert blind.equity_microdollars == mark.equity_microdollars
    assert blind.drawdown_bps == mark.drawdown_bps
    assert blind.fallback_marked_positions == 1
    assert not blind.valuation_complete
    assert blind.reconciles
    assert -blind.open_exposure_microdollars < blind.unrealized_microdollars < 0
    assert [position.mark_source for position in positions] == ["last_executable"]


async def test_settled_portfolios_get_a_fresh_equity_mark() -> None:
    harness = await _harness()
    decision = await _decide(
        harness, harness.add_signal("signal-settle", limit=4_200, lower=5_500, probability=6_000)
    )
    await harness.executor().execute(decision)
    valuation = CampaignValuationService(
        session_factory=harness.factory,
        market_client=harness.client,
        clock=harness.clock.now,
    )
    harness.recorded.orderbook = {"orderbook_fp": {"no_dollars": [], "yes_dollars": []}}
    await valuation.poll()
    with harness.factory.begin() as session:
        stale = latest_equity_mark(session, decision.portfolio_id)
        assert stale is not None and stale.fallback_marked_positions == 1
        for position in session.scalars(select(PositionRow)):
            position.quantity_units = 0
    harness.clock.current += timedelta(minutes=15)

    await valuation.poll()
    await valuation.poll()

    with harness.factory() as session:
        fresh = latest_equity_mark(session, decision.portfolio_id)
        assert fresh is not None
        assert fresh.sequence == stale.sequence + 1
        assert fresh.fallback_marked_positions == 0


async def test_a_reservation_stranded_after_authority_ends_is_released() -> None:
    harness = await _harness()
    decision = await _decide(
        harness, harness.add_signal("signal-strand", limit=4_200, lower=5_500, probability=6_000)
    )
    assert decision.intent is not None
    PaperExecutionService(
        session_factory=harness.factory,
        broker=PaperBroker(
            market_client=harness.client,
            clock=harness.clock,
            risk_is_approved=lambda: True,
        ),
        now=harness.clock.now,
    )._persist_reservation(
        decision.intent,
        portfolio_id=decision.portfolio_id,
        reservation_microdollars=decision.risk.approved_reservation_microdollars,
    )
    with harness.factory.begin() as session:
        repository = TradingRuntimeRepository(session)
        repository.emergency_stop(expected_version=repository.get_or_create().version)
    supervisor = CampaignSupervisor(
        session_factory=harness.factory,
        universe_engine=cast(UniverseEngine, object()),
        clock=harness.clock.now,
    )

    supervisor._release_interrupted_intents(harness.clock.now() + timedelta(minutes=1))
    assert harness.latest_event_kind(decision.intent.id) == OrderEventKind.CREATED.value

    supervisor._release_interrupted_intents(harness.clock.now() + timedelta(minutes=11))

    assert harness.latest_event_kind(decision.intent.id) == OrderEventKind.REJECTED.value
    assert harness.balance(decision.portfolio_id, LedgerAccount.RESERVED_CASH) == 0


async def test_migration_moves_a_legacy_global_latch_onto_its_portfolio() -> None:
    harness = await _harness()
    decision = await _decide(
        harness,
        harness.add_signal(
            "signal-legacy",
            limit=4_200,
            lower=5_500,
            probability=6_000,
            strategy=StrategyId.PRICE_AWARE_AGGREGATE,
        ),
    )
    with harness.factory.begin() as session:
        # Exactly what the old drawdown halt wrote: a runtime-wide flag and its alert.
        repository = TradingRuntimeRepository(session)
        repository.latch_risk_halt(
            expected_version=repository.get_or_create().version,
            alert_id="alert-legacy",
            code="drawdown_halt",
            detail="portfolio drawdown reached the immutable campaign limit",
            related_type="risk_decision",
            related_id=decision.risk.id,
        )

    with harness.factory.begin() as session:
        _localize_legacy_drawdown_halts(session.connection())

    with harness.factory() as session:
        halts = PortfolioRiskHaltRepository(session)
        halt = halts.get(decision.portfolio_id)
        assert halt is not None and halt.risk_decision_id == decision.risk.id
        assert (
            halts.get(campaign_portfolio_id("campaign-1", StrategyId.BLIND_AGGREGATE.value)) is None
        )
        assert not TradingRuntimeRepository(session).get_or_create().risk_halted


async def test_a_mark_taken_before_an_add_on_counts_the_added_units_at_cost() -> None:
    # A pre-add valuation read as the whole position once faked a 460 bps drawdown.
    h = await _harness()
    deep = copy.deepcopy(h.recorded.orderbook)
    h.recorded.orderbook = {
        "orderbook_fp": {
            "yes_dollars": [["0.4100", "100000.00"]],
            "no_dollars": [["0.5800", "10.00"]],
        }
    }
    first = await _decide(h, h.add_signal("s1", limit=4_200, lower=5_500, probability=6_000))
    await h.executor().execute(first)
    valuation = CampaignValuationService(
        session_factory=h.factory, market_client=h.client, clock=h.clock.now
    )
    assert await valuation.poll() == 1
    with h.factory.begin() as session:
        mandate = CampaignMandateRepository(session).get("campaign-1")
        assert mandate is not None
        before = _risk_state(
            session, mandate, StrategyId.BLIND_AGGREGATE, first.portfolio_id, now=h.clock.now()
        ).equity_microdollars
    h.recorded.orderbook = deep
    h.clock.current += timedelta(minutes=1)
    second = await _decide(h, h.add_signal("s2", limit=4_200, lower=5_500, probability=6_000))
    assert second.intent is not None
    await h.executor().execute(second)

    with h.factory.begin() as session:
        mandate = CampaignMandateRepository(session).get("campaign-1")
        assert mandate is not None
        after = _risk_state(
            session, mandate, StrategyId.BLIND_AGGREGATE, first.portfolio_id, now=h.clock.now()
        )
    # Buying at cost moves cash into the position one for one; only the add-on's
    # fees may lower equity, never the add-on's principal.
    assert before - after.equity_microdollars < 5_000_000
    assert after.drawdown_bps < 100
