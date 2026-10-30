"""The favorite baseline buys its own scan candidates end to end on recorded Kalshi payloads."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import JsonValue
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.models import (
    AllocationPlanRow,
    AlphaSignalRow,
    FavoriteScanSignalRow,
    FillRow,
    ForecastJobRow,
    OrderIntentRow,
    ProviderBudgetReservationRow,
    RiskDecisionRow,
    UniverseScanRow,
)
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.services.campaign_decisions import CampaignDecision, CampaignDecisionService
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_supervisor import CampaignSupervisor
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.favorite_scan import FavoriteScanTrader
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    CampaignMandate,
    ForecastPolicy,
    SelectorRules,
    StrategyId,
    StrategyRules,
    hash_model,
)
from oracle.venue.kalshi.rest import KalshiClient
from tests.support.kalshi_fixtures import BASE_URL, RECORDED_AT, RecordedKalshi
from tests.test_campaign_supervisor import _ENVELOPE, _factory, _FakeDispatcher, _paper
from tests.test_campaign_universe import _NOW, FakeUniverseClient, _mandate, _market
from tests.test_four_strategy_campaign import _SteppingClock

_TICKER = "KXNBAGAME-26OCT22CLEPHI-CLE"
# The recorded game asks 0.42 YES and 0.59 NO with a 0.415 mid. The band moves to catch the
# NO ask, and the selector's mid range moves above the mid, so no forecast is ever scheduled.
_RULES = StrategyRules.current(favorite_min_price_units=5_500, favorite_max_price_units=6_500)
_POLICY = ForecastPolicy(selector=SelectorRules(min_yes_mid_units=4_500))


def _favorite_mandate(rules: StrategyRules = _RULES) -> CampaignMandate:
    draft = _mandate(max_daily_forecasts=2, max_forecasts=2).model_copy(
        update={
            "created_at": RECORDED_AT - timedelta(days=1),
            "starts_at": RECORDED_AT - timedelta(hours=1),
            "expires_at": RECORDED_AT + timedelta(days=14),
            "strategies": ALL_STRATEGIES,
            "strategy_rules": rules,
            "forecast_policy": _POLICY,
        }
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def _supervisor(
    factory: sessionmaker[Session], kalshi: KalshiClient, clock: list[datetime]
) -> tuple[CampaignSupervisor, _FakeDispatcher]:
    decisions = CampaignDecisionService(
        session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
    )
    paper = CampaignPaperExecutor(
        session_factory=factory, market_client=kalshi, clock=_SteppingClock(RECORDED_AT)
    )
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=UniverseEngine(
            session_factory=factory, market_client=kalshi, per_forecast_budget=_ENVELOPE
        ),
        clock=lambda: clock[0],
        decision_service=decisions,
        paper_executor=paper,
        valuation_service=CampaignValuationService(
            session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
        ),
        settlement_service=CampaignSettlementService(
            session_factory=factory, market_client=kalshi, clock=lambda: clock[0]
        ),
        usage_finalizer=CampaignUsageFinalizer(factory),
        favorite_service=FavoriteScanTrader(
            session_factory=factory,
            market_client=kalshi,
            decision_service=decisions,
            paper_executor=paper,
            clock=lambda: clock[0],
        ),
    )
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)
    return supervisor, dispatcher


def _count(session: Session, row: type) -> int:
    return int(session.scalar(select(func.count()).select_from(row)) or 0)


async def test_the_favorite_baseline_buys_a_scan_candidate_with_no_forecast(
    tmp_path: Path,
) -> None:
    factory = _factory()
    mandate = _favorite_mandate()
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    recorded = RecordedKalshi()
    recorded.restrict_to_recorded_market()
    kalshi = KalshiClient(BASE_URL, transport=recorded.transport)
    clock = [RECORDED_AT]
    supervisor, dispatcher = _supervisor(factory, kalshi, clock)

    assert await supervisor.run_once() == 0

    with factory() as session:
        scan = session.scalars(select(UniverseScanRow)).one()
        assert scan.funnel is not None
        assert (scan.funnel["eligible"], scan.funnel["favorite_eligible"]) == (0, 1)
        # No forecast slot, reservation, dispatch or LLM signal was used.
        assert _count(session, ForecastJobRow) == 0
        assert _count(session, ProviderBudgetReservationRow) == 0
        assert _count(session, AlphaSignalRow) == 0
        pick = session.scalars(select(FavoriteScanSignalRow)).one()
        assert (pick.ticker, pick.side, pick.limit_price_units) == (_TICKER, "no", 5_900)
        assert pick.payload["reason"] == "favorite_band"
        assert pick.scan_id == scan.id
        intent = session.scalars(select(OrderIntentRow)).one()
        assert (intent.strategy, intent.ticker, intent.side) == (
            StrategyId.FAVORITE_BASELINE.value,
            _TICKER,
            "no",
        )
        risk = session.get(RiskDecisionRow, intent.risk_decision_id)
        assert risk is not None and risk.payload["disposition"] == "approved"
        fills = session.scalars(select(FillRow).where(FillRow.order_intent_id == intent.id)).all()
        assert fills and {fill.price_units for fill in fills} == {5_900}
        assert (
            0
            < sum(fill.principal_microdollars + fill.fee_microdollars for fill in fills)
            <= (mandate.bankroll_microdollars * mandate.risk_caps.max_market_exposure_bps // 10_000)
        )
    assert dispatcher.submitted == []

    clock[0] = RECORDED_AT + timedelta(minutes=15)
    assert await supervisor.run_once() == 0
    with factory() as session:
        # A picked market is never bought again from a scan.
        assert _count(session, FavoriteScanSignalRow) == 1
        assert _count(session, OrderIntentRow) == 1

    recorded.finalize_recorded_market(result="no", settled_at=RECORDED_AT + timedelta(hours=18))
    clock[0] = RECORDED_AT + timedelta(days=1)
    assert await supervisor.run_once() == 0
    with factory() as session:
        summary = mandate_for_reporting(session, now=clock[0])
        assert summary is not None
        pnl = {item.strategy: item for item in mandate_pnl(session, summary)}
    baseline = pnl[StrategyId.FAVORITE_BASELINE.value]
    assert baseline.settled_positions == 1 and baseline.open_positions == 0
    assert baseline.realized_microdollars > 0
    assert baseline.provider.gross_microdollars == 0
    assert all(pnl[name].settled_positions == 0 for name in pnl if name != baseline.strategy)

    audit = audit_store(
        factory.kw["bind"],
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    assert [finding.code for finding in audit.findings] == []


async def test_rules_without_a_daily_favorite_count_never_buy_from_scans() -> None:
    factory = _factory()
    legacy = _RULES.model_copy(update={"favorite_markets_per_day": None})
    mandate = _favorite_mandate(legacy)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    recorded = RecordedKalshi()
    recorded.restrict_to_recorded_market()
    clock = [RECORDED_AT]
    supervisor, _ = _supervisor(
        factory, KalshiClient(BASE_URL, transport=recorded.transport), clock
    )

    assert await supervisor.run_once() == 0

    with factory() as session:
        assert _count(session, FavoriteScanSignalRow) == 0
        assert _count(session, OrderIntentRow) == 0
        scan = session.scalars(select(UniverseScanRow)).one()
        assert scan.funnel is not None and scan.funnel["favorite_eligible"] == 0


async def test_the_daily_favorite_count_caps_scan_buys() -> None:
    bought: dict[int, int] = {}
    for per_day in (1, 2):
        factory = _factory()
        mandate = _favorite_mandate(_RULES.model_copy(update={"favorite_markets_per_day": per_day}))
        with factory.begin() as session:
            CampaignMandateRepository(session).save(mandate)
        _paper(factory)
        recorded = RecordedKalshi()
        recorded.restrict_to_recorded_market()
        kalshi = KalshiClient(BASE_URL, transport=recorded.transport)
        scan = await UniverseEngine(
            session_factory=factory, market_client=kalshi, per_forecast_budget=_ENVELOPE
        ).scan(mandate, now=RECORDED_AT)
        assert scan.funnel is not None
        candidate = scan.funnel.favorite_candidates[0]
        with factory.begin() as session:
            UniverseRepository(session).save_contract(candidate.contract)
            # One pick of another market already happened earlier this UTC day.
            session.add(
                FavoriteScanSignalRow(
                    id="signal_earlier",
                    mandate_id=mandate.id,
                    scan_id=scan.scan_id,
                    contract_version_id=candidate.contract.id,
                    ticker="KX-EARLIER",
                    event_ticker="EVENT-EARLIER",
                    side="yes",
                    limit_price_units=6_000,
                    fee_microdollars=0,
                    created_at=RECORDED_AT - timedelta(hours=1),
                    signal_hash="e" * 64,
                    payload={},
                )
            )
        trader = FavoriteScanTrader(
            session_factory=factory,
            market_client=kalshi,
            decision_service=CampaignDecisionService(
                session_factory=factory, market_client=kalshi, clock=lambda: RECORDED_AT
            ),
            paper_executor=CampaignPaperExecutor(
                session_factory=factory, market_client=kalshi, clock=_SteppingClock(RECORDED_AT)
            ),
            clock=lambda: RECORDED_AT,
        )
        bought[per_day] = len(await trader.trade(mandate, scan))
        with factory() as session:
            assert _count(session, OrderIntentRow) == bought[per_day]
    assert bought == {1: 0, 2: 1}


class _EmptyBooks:
    """Public market data after both scanned books emptied before the decision."""

    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]:
        del ticker, depth
        return {"orderbook_fp": {"yes_dollars": [], "no_dollars": []}}

    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]:
        raise AssertionError(f"the baseline never reads recent moves ({ticker})")

    async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]:
        return {"event_ticker": event_ticker, "series_ticker": ""}

    async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]:
        raise AssertionError(f"no series lookup expected for {series_ticker}")


class _NoFills:
    async def execute(self, decision: CampaignDecision) -> object:
        raise AssertionError(f"nothing is approved to fill: {decision.plan.id}")


async def test_two_picks_of_one_tick_whose_books_emptied_keep_separate_decisions() -> None:
    factory = _factory()
    draft = _favorite_mandate().model_copy(
        update={
            "created_at": _NOW - timedelta(days=1),
            "starts_at": _NOW - timedelta(hours=1),
            "expires_at": _NOW + timedelta(days=14),
        }
    )
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    # Each asks 0.45 YES over a 0.40 bid: the NO side asks 0.60, inside the moved band.
    markets = tuple(_market(f"KX-FAV-{n}", category=f"Cat{n}", volume=50) for n in (1, 2))
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(markets),
        per_forecast_budget=_ENVELOPE,
    ).scan(mandate, now=_NOW)
    assert scan.funnel is not None and len(scan.funnel.favorite_candidates) == 2
    books = _EmptyBooks()
    trader = FavoriteScanTrader(
        session_factory=factory,
        market_client=books,
        decision_service=CampaignDecisionService(
            session_factory=factory, market_client=books, clock=lambda: _NOW
        ),
        paper_executor=_NoFills(),
        clock=lambda: _NOW,
    )

    picked = await trader.trade(mandate, scan)

    assert len(picked) == 2
    with factory() as session:
        assert _count(session, FavoriteScanSignalRow) == 2
        assert _count(session, AllocationPlanRow) == _count(session, RiskDecisionRow) == 2
        assert _count(session, OrderIntentRow) == 0


async def test_a_favorite_only_mandate_scans_but_never_forecasts() -> None:
    factory = _factory()
    # A legacy favorite-only mandate kept forecast limits; it must still never dispatch.
    draft = _favorite_mandate(StrategyRules.current()).model_copy(
        update={"strategies": (StrategyId.FAVORITE_BASELINE,), "forecast_policy": None}
    )
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    assert mandate.provider_limits.max_daily_forecasts > 0 and not mandate.calls_providers
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    recorded = RecordedKalshi()
    recorded.restrict_to_recorded_market()
    clock = [RECORDED_AT]
    supervisor, dispatcher = _supervisor(
        factory, KalshiClient(BASE_URL, transport=recorded.transport), clock
    )

    assert await supervisor.run_once() == 0

    with factory() as session:
        scan = session.scalars(select(UniverseScanRow)).one()
        assert scan.funnel is not None and scan.funnel["eligible"] == 1
        assert _count(session, ForecastJobRow) == 0
        assert _count(session, ProviderBudgetReservationRow) == 0
    assert dispatcher.submitted == []
