from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import cast

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from oracle.core.types import JsonValue
from oracle.persistence.models import (
    AllocationPlanRow,
    CampaignMandateRow,
    ContractVersionRow,
    FillRow,
    OrderEventRow,
    PositionRow,
    RiskDecisionRow,
)
from oracle.persistence.order_repositories import OrderRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.services.paper_execution import PaperExecutionService
from oracle.trading.accounting import (
    fill_transaction,
    release_transaction,
    reservation_transaction,
    settlement_transaction,
)
from oracle.trading.paper import (
    EntryBand,
    PaperBroker,
    PaperOrderRejectedError,
    cross_orderbook,
    exact_orderbook,
)
from oracle.trading.portfolio import executable_exit_valuation
from oracle.trading.schemas import (
    BrokerId,
    Fill,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    Position,
    SettlementResult,
    SettlementVersion,
    StrategyId,
    hash_model,
)
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.fees import accumulate_order_rounding, taker_fee_steps
from oracle.venue.kalshi.rest import parse_kalshi_orderbook
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus
from tests.support.kalshi_fixtures import load_fixture

_NOW = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


class ManualPaperClock:
    def __init__(self) -> None:
        self.current = _NOW

    def now(self) -> datetime:
        return self.current

    async def advance(self, seconds: int) -> None:
        self.current += timedelta(seconds=seconds)


class FakePaperMarketClient:
    def __init__(
        self,
        market: KalshiMarket,
        orderbook: dict[str, JsonValue],
    ) -> None:
        self.market = market
        self.orderbook = orderbook
        self.depths: list[int | None] = []

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        assert ticker == self.market.ticker
        return cast(
            dict[str, JsonValue],
            {
                "market": {
                    "ticker": self.market.ticker,
                    "event_ticker": self.market.event_ticker,
                    "title": self.market.title,
                    "category": self.market.category,
                    "rules_primary": self.market.rules_primary,
                    "settlement_sources": "Official publication",
                    "close_time": self.market.close_time.isoformat()
                    if self.market.close_time
                    else None,
                    "status": "active",
                    "market_type": "binary",
                    "notional_value_dollars": "1.0000",
                    **{
                        key: value.isoformat()
                        for key, value in (
                            ("occurrence_datetime", self.market.occurrence_datetime),
                            ("expected_expiration_time", self.market.expected_expiration_time),
                        )
                        if value is not None
                    },
                }
            },
        )

    async def get_orderbook_payload(
        self,
        ticker: str,
        *,
        depth: int | None = None,
    ) -> dict[str, JsonValue]:
        assert ticker == self.market.ticker
        self.depths.append(depth)
        return self.orderbook


async def test_paper_broker_delays_crosses_full_depth_and_cancels_remainder() -> None:
    market = _market()
    book = _book(no=[["0.6200", "0.50"], ["0.6000", "0.75"]])
    clock = ManualPaperClock()
    client = FakePaperMarketClient(market, book)
    broker = PaperBroker(market_client=client, clock=clock, risk_is_approved=lambda: True)
    intent = _intent(OutcomeSide.YES, quantity=150, limit=4_000)

    result = await broker.execute(
        intent,
        expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
    )

    assert clock.now() == _NOW + timedelta(seconds=2)
    assert client.depths == [None]
    assert [(fill.price_units, fill.quantity_units) for fill in result.fills] == [
        (3_800, 50),
        (4_000, 75),
    ]
    assert result.cancelled_quantity_units == 25
    assert [event.kind for event in result.events] == [
        OrderEventKind.CREATED,
        OrderEventKind.PARTIALLY_FILLED,
        OrderEventKind.PARTIALLY_FILLED,
        OrderEventKind.CANCELLED,
    ]
    assert result.label == "simulated book-cross fills"


def test_buy_no_crosses_yes_bids_and_honors_limit_equality() -> None:
    intent = _intent(OutcomeSide.NO, quantity=100, limit=4_000)
    crossed = cross_orderbook(
        intent,
        _book(yes=[["0.6100", "0.25"], ["0.6000", "0.50"], ["0.5900", "1.00"]]),
    )
    assert crossed == ((3_900, 25), (4_000, 50))


def test_entry_band_skips_offers_outside_the_mandate_band_at_fill_time() -> None:
    intent = _intent(OutcomeSide.YES, quantity=300, limit=9_950)
    book = _book(no=[["0.9500", "1.00"], ["0.5000", "1.00"], ["0.0050", "1.00"]])

    unbanded = cross_orderbook(intent, book)
    banded = cross_orderbook(intent, book, entry_band=EntryBand(1_000, 9_900))

    assert unbanded == ((500, 100), (5_000, 100), (9_950, 100))
    assert banded == ((5_000, 100),)


def test_entry_band_rejects_an_inverted_or_unbounded_range() -> None:
    with pytest.raises(ValueError, match="entry band"):
        EntryBand(5_000, 4_000)
    with pytest.raises(ValueError, match="entry band"):
        EntryBand(0, 9_900)


def test_exact_orderbook_prefers_fixed_point_and_rejects_excess_precision() -> None:
    intent = _intent(OutcomeSide.YES, quantity=100, limit=5_000)
    assert cross_orderbook(
        intent,
        {
            "orderbook_fp": {"yes_dollars": [], "no_dollars": [["0.5000", "1.00"]]},
            "orderbook": {"yes": [], "no": [[99, 10]]},
        },
    ) == ((5_000, 100),)
    with pytest.raises(PaperOrderRejectedError, match="not exact"):
        cross_orderbook(intent, _book(no=[["0.50001", "1.00"]]))
    with pytest.raises(PaperOrderRejectedError, match="not exact"):
        cross_orderbook(intent, _book(no=[["0.5000", "1.001"]]))


def test_exact_orderbook_rejects_the_fabricated_yes_no_shape() -> None:
    with pytest.raises(PaperOrderRejectedError, match="neither yes_dollars nor no_dollars"):
        exact_orderbook({"orderbook_fp": {"yes": [], "no": [["0.6000", "2.00"]]}})


def test_recorded_live_orderbook_keeps_fractional_and_dust_levels() -> None:
    recorded = load_fixture("orderbook_fractional.json")["response"]
    assert isinstance(recorded, dict)
    fixed = cast(dict[str, JsonValue], recorded["orderbook_fp"])
    yes_bids, no_bids = exact_orderbook(recorded)

    assert yes_bids == ()
    assert len(no_bids) == len(cast(list[JsonValue], fixed["no_dollars"]))
    assert (2_300, 25) in no_bids
    dust = _book(no=[["0.6000", "0.01"], ["0.5000", "0.00"]])
    assert exact_orderbook(dust) == ((), ((6_000, 1),))
    intent = _intent(OutcomeSide.YES, quantity=100, limit=9_900)
    assert cross_orderbook(intent, recorded)[0] == (7_700, 25)


def test_recorded_live_orderbook_matches_the_float_parser() -> None:
    recorded = load_fixture("orderbook_nba_game.json")
    yes_bids, no_bids = exact_orderbook(recorded)
    snapshot = parse_kalshi_orderbook(recorded)

    assert len(yes_bids) == len(snapshot.yes_bids) > 0
    assert len(no_bids) == len(snapshot.no_bids) > 0
    assert [round(level.price * 10_000) for level in snapshot.yes_bids] == [
        price for price, _ in yes_bids
    ]


async def test_paper_broker_rejects_contract_change_and_risk_change() -> None:
    changed = _market(rules="Changed material terms.")
    original = _market()
    clock = ManualPaperClock()
    broker = PaperBroker(
        market_client=FakePaperMarketClient(changed, _book(no=[])),
        clock=clock,
        risk_is_approved=lambda: True,
    )
    with pytest.raises(PaperOrderRejectedError, match="terms changed"):
        await broker.execute(
            _intent(OutcomeSide.YES, quantity=100, limit=5_000),
            expected_contract_hash=build_contract_version(original, observed_at=_NOW).content_hash,
        )

    approvals = iter((True, False))
    broker = PaperBroker(
        market_client=FakePaperMarketClient(original, _book(no=[])),
        clock=ManualPaperClock(),
        risk_is_approved=lambda: next(approvals),
    )
    with pytest.raises(PaperOrderRejectedError, match="during dispatch"):
        await broker.execute(
            _intent(OutcomeSide.YES, quantity=100, limit=5_000),
            expected_contract_hash=build_contract_version(original, observed_at=_NOW).content_hash,
        )


def test_order_fee_accumulator_matches_fragmented_rounding_examples() -> None:
    steps = accumulate_order_rounding(
        (55_000, 55_000, 55_000),
        (8_500, 8_500, 8_500),
    )
    assert [step.net_fee_microdollars for step in steps] == [15_000, 5_000, 15_000]
    assert [step.accumulator_after_microdollars for step in steps] == [6_500, 3_000, 9_500]

    exact_threshold = accumulate_order_rounding((5_000, 5_000, 1), (0, 0, 10_000))
    assert exact_threshold[1].accumulator_after_microdollars == 10_000
    assert exact_threshold[1].rebate_microdollars == 0
    assert exact_threshold[2].rebate_microdollars == 10_000


def test_taker_fee_replay_is_deterministic_across_price_levels() -> None:
    fills = ((3_800, 50), (4_000, 75))
    first = taker_fee_steps(fills, fee_multiplier=Decimal("0.5"))
    assert first == taker_fee_steps(fills, fee_multiplier=Decimal("0.5"))
    assert all(step.net_fee_microdollars >= 0 for step in first)


async def test_order_repository_replays_execution_idempotently() -> None:
    market = _market()
    broker = PaperBroker(
        market_client=FakePaperMarketClient(
            market,
            _book(no=[["0.6000", "0.50"]]),
        ),
        clock=ManualPaperClock(),
        risk_is_approved=lambda: True,
    )
    result = await broker.execute(
        _intent(OutcomeSide.YES, quantity=100, limit=4_000),
        expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
    )
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        _seed_order_parents(session, market)
        repository = OrderRepository(session)
        repository.persist_execution(result)
        repository.persist_execution(result)

    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(OrderEventRow)) == 3
        assert session.scalar(select(func.count()).select_from(FillRow)) == 1


async def test_paper_execution_service_rebuilds_ledger_and_position() -> None:
    market = _market()
    clock = ManualPaperClock()
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with factory.begin() as session:
        _seed_order_parents(session, market)
    client = FakePaperMarketClient(
        market,
        _book(no=[["0.6000", "0.50"]]),
    )
    service = PaperExecutionService(
        session_factory=factory,
        broker=PaperBroker(
            market_client=client,
            clock=clock,
            risk_is_approved=lambda: True,
        ),
        now=clock.now,
    )

    result = await service.execute(
        _intent(OutcomeSide.YES, quantity=100, limit=4_000),
        portfolio_id="blind-portfolio",
        reservation_microdollars=500_000,
        expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
    )
    replay = await service.execute(
        _intent(OutcomeSide.YES, quantity=100, limit=4_000),
        portfolio_id="blind-portfolio",
        reservation_microdollars=500_000,
        expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
    )

    with factory() as session:
        projection = TradingLedgerRepository(session).rebuild("blind-portfolio")
        position = session.scalar(select(PositionRow))
        reserved_account = next(
            account
            for account in projection.balances_microdollars
            if account.value == "reserved_cash"
        )
        assert projection.balances_microdollars[reserved_account] == 0
        assert position is not None
        assert position.quantity_units == sum(fill.quantity_units for fill in result.fills)
        assert position.cost_microdollars == sum(
            fill.principal_microdollars for fill in result.fills
        )
        assert replay == result
        assert client.depths == [None]


async def test_paper_fill_after_tip_off_is_rejected_and_releases_its_reservation() -> None:
    # Live game shape: close is a backstop two days out, occurrence is the expected game end.
    market = _market().model_copy(
        update={
            "close_time": _NOW + timedelta(days=2),
            "occurrence_datetime": _NOW + timedelta(hours=2),
            "expected_expiration_time": _NOW + timedelta(hours=2),
        }
    )
    clock = ManualPaperClock()
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with factory.begin() as session:
        _seed_order_parents(session, market)
    service = PaperExecutionService(
        session_factory=factory,
        broker=PaperBroker(
            market_client=FakePaperMarketClient(market, _book(no=[["0.6000", "0.50"]])),
            clock=clock,
            risk_is_approved=lambda: True,
        ),
        now=clock.now,
    )

    with pytest.raises(PaperOrderRejectedError, match="event has started"):
        await service.execute(
            _intent(OutcomeSide.YES, quantity=100, limit=4_000),
            portfolio_id="blind-portfolio",
            reservation_microdollars=500_000,
            expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
        )

    with factory() as session:
        projection = TradingLedgerRepository(session).rebuild("blind-portfolio")
        reserved_account = next(
            account
            for account in projection.balances_microdollars
            if account.value == "reserved_cash"
        )
        assert projection.balances_microdollars[reserved_account] == 0
        assert session.scalar(select(func.count()).select_from(FillRow)) == 0
        kinds = session.scalars(select(OrderEventRow.kind).order_by(OrderEventRow.sequence)).all()
        assert list(kinds) == ["created", "rejected"]


def test_accounting_transactions_conserve_reservation_and_settlement() -> None:
    fill = _fill()
    reservation = reservation_transaction(
        portfolio_id="blind-portfolio",
        order_intent_id="intent-yes",
        amount_microdollars=500_000,
        sequence=1,
        occurred_at=_NOW,
        previous_hash=None,
    )
    filled = fill_transaction(
        portfolio_id="blind-portfolio",
        fill=fill,
        sequence=2,
        previous_hash=reservation.transaction_hash,
    )
    release = release_transaction(
        portfolio_id="blind-portfolio",
        order_intent_id="intent-yes",
        amount_microdollars=(500_000 - fill.principal_microdollars - fill.fee_microdollars),
        sequence=3,
        occurred_at=_NOW,
        previous_hash=filled.transaction_hash,
    )
    assert release is not None
    accounts = {
        posting.account
        for transaction in (reservation, filled, release)
        for posting in transaction.postings
    }
    totals = {
        account: sum(
            posting.amount_microdollars
            for transaction in (reservation, filled, release)
            for posting in transaction.postings
            if posting.account is account
        )
        for account in accounts
    }
    assert totals[next(account for account in totals if account.value == "reserved_cash")] == 0

    position = _position(quantity=100, cost=fill.principal_microdollars)
    settlement = _settlement("settlement-1", version=1, result=SettlementResult.YES)
    transaction = settlement_transaction(
        portfolio_id="blind-portfolio",
        position=position,
        settlement=settlement,
        sequence=4,
        previous_hash=release.transaction_hash,
    )
    assert transaction is not None
    assert sum(posting.amount_microdollars for posting in transaction.postings) == 0


def test_valuation_uses_executable_exit_depth_and_fails_closed_when_thin() -> None:
    position = _position(quantity=100, cost=400_000)
    full = executable_exit_valuation(
        position,
        orderbook_payload=_book(yes=[["0.5500", "0.50"], ["0.5000", "0.50"]]),
        valued_at=_NOW,
    )
    thin = executable_exit_valuation(
        position,
        orderbook_payload=_book(yes=[["0.5500", "0.50"]]),
        valued_at=_NOW,
    )

    assert full.executable_exit_price_units == 5_250
    assert full.market_value_microdollars < 525_000
    assert thin.executable_exit_price_units is None
    assert thin.market_value_microdollars == 0


def _intent(side: OutcomeSide, *, quantity: int, limit: int) -> OrderIntent:
    draft = OrderIntent.model_construct(
        id=f"intent-{side.value}",
        client_order_id=f"client-{side.value}",
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        allocation_plan_id="allocation-1",
        risk_decision_id="risk-1",
        contract_version_id="contract-1",
        ticker="KXTEST",
        side=side,
        quantity_units=quantity,
        limit_price_units=limit,
        broker=BrokerId.PAPER,
        created_at=_NOW,
        mandate_hash="a" * 64,
        intent_hash="0" * 64,
    )
    return OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )


def _market(*, rules: str = "Resolves Yes if the event happens.") -> KalshiMarket:
    return KalshiMarket(
        ticker="KXTEST",
        event_ticker="EVENT-KXTEST",
        title="Will the event happen?",
        category="Testing",
        rules_primary=rules,
        settlement_sources=("Official publication",),
        close_time=_NOW + timedelta(days=1),
        status=MarketStatus.ACTIVE,
    )


def _book(
    *,
    yes: list[list[str]] | None = None,
    no: list[list[str]] | None = None,
) -> dict[str, JsonValue]:
    return cast(
        dict[str, JsonValue],
        {"orderbook_fp": {"yes_dollars": yes or [], "no_dollars": no or []}},
    )


def _fill() -> Fill:
    return Fill(
        id="fill-1",
        order_intent_id="intent-yes",
        order_event_sequence=2,
        broker_fill_id="paper-fill-1",
        quantity_units=100,
        price_units=4_000,
        principal_microdollars=400_000,
        fee_microdollars=10_000,
        filled_at=_NOW,
    )


def _position(*, quantity: int, cost: int) -> Position:
    return Position(
        id="position-1",
        portfolio_id="blind-portfolio",
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        side=OutcomeSide.YES,
        quantity_units=quantity,
        cost_microdollars=cost,
        fees_microdollars=10_000,
        as_of_ledger_sequence=3,
        version=1,
    )


def _settlement(
    settlement_id: str,
    *,
    version: int,
    result: SettlementResult,
) -> SettlementVersion:
    payout = {
        SettlementResult.YES: 10_000,
        SettlementResult.NO: 0,
        SettlementResult.VOID: 5_000,
    }[result]
    return SettlementVersion(
        id=settlement_id,
        contract_version_id="contract-1",
        version=version,
        result=result,
        payout_price_units=payout,
        settled_at=_NOW + timedelta(days=1),
        observed_at=_NOW + timedelta(days=1, seconds=1),
        supersedes_id=None if version == 1 else "settlement-1",
        source_hash="f" * 64,
    )


def _seed_order_parents(session: Session, market: KalshiMarket) -> None:
    contract = build_contract_version(market, observed_at=_NOW)
    session.add(
        CampaignMandateRow(
            id="campaign-1",
            version=1,
            created_at=_NOW,
            starts_at=_NOW,
            expires_at=_NOW + timedelta(days=2),
            bankroll_microdollars=1_000_000_000,
            mandate_hash="a" * 64,
            payload={},
        )
    )
    session.add(
        ContractVersionRow(
            id="contract-1",
            ticker=market.ticker,
            event_ticker=market.event_ticker,
            category=market.category,
            close_time=market.close_time,
            observed_at=_NOW,
            content_hash=contract.content_hash,
            supersedes_id=None,
            payload={},
        )
    )
    session.flush()
    session.add(
        AllocationPlanRow(
            id="allocation-1",
            mandate_id="campaign-1",
            strategy=StrategyId.BLIND_AGGREGATE.value,
            created_at=_NOW,
            expected_profit_microdollars=1,
            conservative_profit_microdollars=1,
            reserved_microdollars=500_000,
            plan_hash="b" * 64,
            payload={},
        )
    )
    session.flush()
    session.add(
        RiskDecisionRow(
            id="risk-1",
            allocation_plan_id="allocation-1",
            disposition="approved",
            approved_quantity_units=100,
            approved_reservation_microdollars=500_000,
            risk_state_version=1,
            decided_at=_NOW,
            decision_hash="c" * 64,
            payload={},
        )
    )
    session.flush()
