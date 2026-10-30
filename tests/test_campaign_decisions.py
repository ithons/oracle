from __future__ import annotations

from datetime import datetime

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import (
    ContractVersionRow,
    ForecastRunRow,
    MarketRow,
    PositionRow,
    SettlementVersionRow,
    ValuationRow,
)
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_reporting import RISK_VIOLATION_LABELS, risk_violation_counts
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.trading.paper import PaperClock
from oracle.trading.schemas import (
    AccountEnvironment,
    AlphaSignal,
    CampaignMandate,
    ForecastMode,
    LedgerAccount,
    OperatingModes,
    OutcomeSide,
    StrategyId,
    StrategyRules,
    TradingMode,
    hash_model,
)
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.rest import parse_kalshi_market
from tests.support.kalshi_fixtures import load_fixture
from tests.test_campaign_universe import _NOW, _mandate, _market


class _BookClient:
    def __init__(self) -> None:
        self.market = _market("KX-DECIDE", category="Economics", volume=200)
        self.series = load_fixture("series_nba_game.json")["series"]
        self.exchange_status = load_fixture("exchange_status.json")

    async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]:
        event = load_fixture("event_nba_game_plain.json")["event"]
        assert isinstance(event, dict)
        return event

    async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]:
        assert series_ticker == "KXNBAGAME"
        assert isinstance(self.series, dict)
        return self.series

    async def get_exchange_status_payload(self) -> dict[str, JsonValue]:
        return self.exchange_status

    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]:
        raise AssertionError("mandates without a recent-move threshold never read candles")

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        assert ticker == "KX-DECIDE"
        return {"market": self.market}

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        return await self.get_live_market_payload(ticker)

    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]:
        assert ticker == "KX-DECIDE"
        assert depth is None
        return {"orderbook_fp": {"yes_dollars": [], "no_dollars": [["0.6000", "2.00"]]}}


class _ImmediateClock(PaperClock):
    def now(self) -> datetime:
        return _NOW

    async def advance(self, seconds: int) -> None:
        assert seconds == 2


async def test_campaign_decision_allocates_with_isolated_balanced_bankroll() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    signal = _signal(mandate.id)
    market_client = _BookClient()
    _seed(factory, mandate, signal, market_client)

    decision = await CampaignDecisionService(
        session_factory=factory,
        market_client=market_client,
    ).decide(mandate=mandate, signal_id=signal.id)

    assert decision is not None
    assert decision.intent is not None
    assert decision.intent.quantity_units == 200
    assert decision.intent.limit_price_units == 4_000
    assert decision.risk.approved_reservation_microdollars <= 50_000_000
    execution = await CampaignPaperExecutor(
        session_factory=factory,
        market_client=market_client,
        clock=_ImmediateClock(),
    ).execute(decision)
    assert execution is not None
    assert sum(fill.quantity_units for fill in execution.fills) == 200
    valued = await CampaignValuationService(
        session_factory=factory,
        market_client=market_client,
        clock=lambda: _NOW,
    ).poll()
    assert valued == 1
    with factory() as session:
        valuation = session.query(ValuationRow).one()
        assert valuation.market_value_microdollars == 0
        assert valuation.executable_exit_price_units is None
    market_client.market["status"] = "finalized"
    market_client.market["result"] = "yes"
    market_client.market["settlement_value_dollars"] = "1.0000"
    market_client.market["settlement_ts"] = _NOW.isoformat()
    settled = await CampaignSettlementService(
        session_factory=factory,
        market_client=market_client,
        clock=lambda: _NOW,
    ).poll()
    assert settled == 1
    with factory() as session:
        projection = TradingLedgerRepository(session).rebuild(decision.portfolio_id)
        assert projection.conserved
        assert projection.balances_microdollars[LedgerAccount.CASH] > 1_000_000_000
        assert projection.balances_microdollars[LedgerAccount.POSITION_COST] == 0
        assert projection.balances_microdollars[LedgerAccount.CAPITAL] == -1_000_000_000
        assert session.query(SettlementVersionRow).count() == 1
        assert session.query(PositionRow).one().quantity_units == 0


def _seed(
    factory: sessionmaker[Session],
    mandate: CampaignMandate,
    signal: AlphaSignal,
    market_client: _BookClient,
) -> None:
    contract = build_contract_version(
        parse_kalshi_market(market_client.market),
        observed_at=_NOW,
    )
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
        session.add(MarketRow(ticker="KX-DECIDE", title="Decision test"))
        session.add(
            ForecastRunRow(
                id="run-decide",
                requested_market="KX-DECIDE",
                market_ticker="KX-DECIDE",
                status="completed",
                execution_mode="live",
                config_hash=mandate.forecast_config_hash,
                created_at=_NOW,
                completed_at=_NOW,
                error_type=None,
                error_message=None,
            )
        )
        session.add(
            ContractVersionRow(
                id="contract-decide",
                ticker="KX-DECIDE",
                event_ticker="EVENT-DECIDE",
                category="Economics",
                close_time=_NOW,
                observed_at=_NOW,
                content_hash=contract.content_hash,
                supersedes_id=None,
                payload={},
            )
        )
        session.flush()
        TradingDecisionRepository(session).save_signal(signal)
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


async def test_a_signal_priced_outside_the_entry_band_is_rejected_with_its_own_code() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    draft = legacy.model_copy(update={"strategy_rules": StrategyRules(min_entry_price_units=4_500)})
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    signal = _signal(mandate.id)
    market_client = _BookClient()
    _seed(factory, mandate, signal, market_client)

    decision = await CampaignDecisionService(
        session_factory=factory,
        market_client=market_client,
    ).decide(mandate=mandate, signal_id=signal.id)

    assert decision is not None
    assert decision.intent is None
    assert [violation.code for violation in decision.risk.violations] == ["entry_price_band"]
    with factory() as session:
        assert risk_violation_counts(session, mandate.id, "blind_aggregate") == (
            ("entry_price_band", 1),
        )
    assert RISK_VIOLATION_LABELS["entry_price_band"] == "Price outside the entry band"


def _signal(mandate_id: str) -> AlphaSignal:
    draft = AlphaSignal.model_construct(
        id="signal-decide",
        mandate_id=mandate_id,
        run_id="run-decide",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-decide",
        quote_reference="q" * 64,
        probability_bps=7_000,
        interval_lower_bps=6_500,
        interval_upper_bps=7_500,
        side=OutcomeSide.YES,
        limit_price_units=4_000,
        fee_microdollars=10_000,
        point_edge_bps=2_900,
        conservative_edge_bps=2_400,
        created_at=_NOW,
        signal_hash="0" * 64,
    )
    return AlphaSignal.model_validate(
        {**draft.model_dump(), "signal_hash": hash_model(draft, "signal_hash")}
    )
