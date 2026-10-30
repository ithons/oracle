"""Resting order states, post-only refusal, the self-trade guard and cash reservations."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.marketdata.book import BookSnapshot
from oracle.marketdata.mentions import EventSchedule, parse_mention_event
from oracle.marketdata.tape import TradePrint, TradeTapeRepository, parse_trades_page
from oracle.oms.resting import (
    OrderState,
    OrderStateError,
    PostOutcome,
    PostRequest,
    PostResult,
    apply_fill,
    cancel_order,
    open_orders,
    order_state,
    outstanding_reservation,
    post_resting_order,
    reservation_bound_microdollars,
    self_trade_conflict,
)
from oracle.persistence.models import OrderEventRow, OrderIntentRow
from oracle.persistence.order_repositories import OrderRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.services.campaign_decisions import _ensure_opening_balance
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.paper import PaperBroker, PaperOrderRejectedError, order_event
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.risk import PortfolioRiskState, RiskLineContext, evaluate_risk
from oracle.trading.schemas import (
    BrokerId,
    CampaignMandate,
    ContractVersion,
    LedgerAccount,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    RiskCaps,
    StrategyId,
    hash_model,
)
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.rest import enrich_market_payload, parse_kalshi_market
from tests.support.maker_campaign import (
    BANKROLL,
    Clock,
    maker_mandate,
    recorded_client,
    start,
    store,
)
from tests.support.mention_fixtures import (
    BOOKS_RECORDED_AT,
    EVENT,
    EVENT_STARTS_AT,
    RecordedMentions,
    load,
    ticker,
)

NOW = datetime(2026, 10, 29, 23, 39, tzinfo=UTC)
PORTFOLIO = campaign_portfolio_id("maker-campaign-1", "mentions_maker")
SCHEDULE = EventSchedule(EVENT, EVENT_STARTS_AT, "702a10a4-4713-481f-98fb-ccbdcc6fc7bc")


def _book() -> BookSnapshot:
    return BookSnapshot.from_payload(
        ticker("2028"), load("orderbook_mention_2028.json"), observed_at=BOOKS_RECORDED_AT
    )


def _contract() -> ContractVersion:
    event = parse_mention_event(load("event_mention_vance_town_hall.json"))
    market = load("market_mention_2028_active.json")["market"]
    assert isinstance(market, dict)
    enriched = enrich_market_payload(market, event.metadata)
    return build_contract_version(
        parse_kalshi_market(cast(dict[str, Any], enriched)), observed_at=NOW
    )


def _setup() -> tuple[sessionmaker[Session], CampaignMandate, ContractVersion]:
    factory = store()
    mandate = maker_mandate(NOW)
    start(factory, mandate)
    with factory.begin() as session:
        _ensure_opening_balance(session, mandate, PORTFOLIO)
        contract = UniverseRepository(session).save_contract(_contract())
    return factory, mandate, contract


def _post(
    factory: sessionmaker[Session],
    mandate: CampaignMandate,
    contract: ContractVersion,
    *,
    side: OutcomeSide = OutcomeSide.NO,
    price: int = 5_000,
    quantity: int = 1_000,
    client_order_id: str | None = None,
    now: datetime = NOW,
) -> PostResult:
    block_id = f"quote-{side.value}-{price}-{quantity}-{client_order_id}-{now.isoformat()}"
    value = 10_000 - 4_300 if side is OutcomeSide.NO else 4_300
    value = max(value, price + 1)
    plan = allocate_blocks(
        mandate_id=mandate.id,
        strategy=StrategyId.MENTIONS_MAKER,
        blocks=(
            MarginalBlock(
                signal_id=block_id,
                market_id=contract.ticker,
                event_id=contract.event_ticker,
                category=contract.category,
                quantity_units=quantity,
                price_units=price,
                point_probability_bps=value,
                conservative_probability_bps=value,
                fee_microdollars_per_unit=0,
            ),
        ),
        capacity=AllocationCapacity(
            available_cash_microdollars=BANKROLL,
            market_limits={contract.ticker: BANKROLL},
            event_limits={contract.event_ticker: BANKROLL},
            category_limits={contract.category: BANKROLL},
            total_limit_microdollars=BANKROLL,
        ),
        created_at=now,
    )
    state = PortfolioRiskState(
        version=1,
        bankroll_microdollars=BANKROLL,
        available_cash_microdollars=BANKROLL,
        peak_equity_microdollars=BANKROLL,
        equity_microdollars=BANKROLL,
        total_open_exposure_microdollars=0,
        market_exposure_microdollars={},
        event_exposure_microdollars={},
        category_exposure_microdollars={},
    )
    risk = evaluate_risk(
        plan,
        contexts={
            block_id: RiskLineContext(
                signal_id=block_id,
                ticker=contract.ticker,
                event_id=contract.event_ticker,
                category=contract.category,
                ladder=((price, quantity),),
                fee_multiplier=Decimal(0),
            )
        },
        state=state,
        caps=RiskCaps(),
        decided_at=now,
    )
    with factory.begin() as session:
        return post_resting_order(
            session,
            PostRequest(
                mandate=mandate,
                strategy=StrategyId.MENTIONS_MAKER,
                portfolio_id=PORTFOLIO,
                contract=contract,
                side=side,
                price_units=price,
                plan=plan,
                risk=risk,
                book=_book(),
                schedule=SCHEDULE,
                fair_yes_units=4_300,
                maker_fee_multiplier=Decimal(0),
                fill_latency=timedelta(seconds=60),
                now=now,
                client_order_id=client_order_id,
            ),
        )


def _kinds(session: Session, intent_id: str) -> list[str]:
    return [
        row.kind
        for row in session.scalars(
            select(OrderEventRow)
            .where(OrderEventRow.order_intent_id == intent_id)
            .order_by(OrderEventRow.sequence)
        )
    ]


def _balances(session: Session) -> dict[LedgerAccount, int]:
    return TradingLedgerRepository(session).rebuild(PORTFOLIO).balances_microdollars


def _through_prints() -> tuple[TradePrint, ...]:
    """The recorded 23:40:04 YES prints at .51 in trade id order: 2.42, 9.82, 6.71 contracts."""
    prints, _ = parse_trades_page(load("trades_mention_2028_history.json"))
    selected = [
        item
        for item in prints
        if item.created_time == datetime(2026, 10, 29, 23, 40, 4, 34461, tzinfo=UTC)
    ]
    return tuple(sorted(selected, key=lambda item: item.trade_id))


def _record(session: Session, prints: tuple[TradePrint, ...]) -> None:
    TradeTapeRepository(session).record(prints, observed_at=NOW)


def test_post_creates_submits_and_rests_with_reserved_cash() -> None:
    factory, mandate, contract = _setup()
    result = _post(factory, mandate, contract)
    assert result.outcome is PostOutcome.RESTING
    with factory() as session:
        assert _kinds(session, result.intent_id) == ["created", "submitted", "acknowledged"]
        assert order_state(session, result.intent_id) is OrderState.RESTING
        bound = reservation_bound_microdollars(5_000, 1_000, Decimal(0))
        assert bound == 5_000_000 + 1_000 + 40_000
        assert outstanding_reservation(session, result.intent_id) == bound
        assert _balances(session)[LedgerAccount.RESERVED_CASH] == bound
        (order,) = open_orders(session, ticker=ticker("2028"))
        assert (order.limit_price_units, order.remaining_units) == (5_000, 1_000)
        assert order.fillable_after == NOW + timedelta(seconds=60)
        assert order.event_starts_at == EVENT_STARTS_AT


def test_partial_then_full_fill_books_cost_and_releases_the_rest() -> None:
    factory, mandate, contract = _setup()
    result = _post(factory, mandate, contract)
    first, second, third = _through_prints()
    assert [item.count_units for item in (first, second, third)] == [242, 982, 671]
    with factory.begin() as session:
        _record(session, (first, second, third))
        (order,) = open_orders(session, ticker=ticker("2028"))
        apply_fill(
            session,
            order,
            first,
            quantity_units=242,
            maker_fee_multiplier=Decimal(0),
            portfolio_id=PORTFOLIO,
        )
        assert order_state(session, result.intent_id) is OrderState.PARTIALLY_FILLED
        (order,) = open_orders(session, ticker=ticker("2028"))
        assert order.remaining_units == 758
        apply_fill(
            session,
            order,
            second,
            quantity_units=758,
            maker_fee_multiplier=Decimal(0),
            portfolio_id=PORTFOLIO,
        )
        assert order_state(session, result.intent_id) is OrderState.FILLED
        assert open_orders(session, ticker=ticker("2028")) == ()
        balances = _balances(session)
        # $10 x .50 at exact cents: no rounding, no maker fee; the slack goes back to cash.
        assert balances[LedgerAccount.POSITION_COST] == 5_000_000
        assert balances[LedgerAccount.FEES] == 0
        assert balances[LedgerAccount.RESERVED_CASH] == 0
        assert balances[LedgerAccount.CASH] == BANKROLL - 5_000_000
        with pytest.raises(OrderStateError, match="not resting"):
            apply_fill(
                session,
                order,
                third,
                quantity_units=1,
                maker_fee_multiplier=Decimal(0),
                portfolio_id=PORTFOLIO,
            )


def test_fill_cannot_exceed_what_rests() -> None:
    factory, mandate, contract = _setup()
    _post(factory, mandate, contract, quantity=100)
    first, _, _ = _through_prints()
    with factory.begin() as session:
        _record(session, (first,))
        (order,) = open_orders(session, ticker=ticker("2028"))
        with pytest.raises(OrderStateError, match="exceeds"):
            apply_fill(
                session,
                order,
                first,
                quantity_units=242,
                maker_fee_multiplier=Decimal(0),
                portfolio_id=PORTFOLIO,
            )


def test_cancel_releases_everything_and_ends_the_order() -> None:
    factory, mandate, contract = _setup()
    result = _post(factory, mandate, contract)
    first, _, _ = _through_prints()
    with factory.begin() as session:
        _record(session, (first,))
        (order,) = open_orders(session, ticker=ticker("2028"))
        apply_fill(
            session,
            order,
            first,
            quantity_units=242,
            maker_fee_multiplier=Decimal(0),
            portfolio_id=PORTFOLIO,
        )
        assert cancel_order(session, result.intent_id, now=NOW, reason="reprice")
        assert not cancel_order(session, result.intent_id, now=NOW, reason="again")
        assert order_state(session, result.intent_id) is OrderState.CANCELLED
        cancelled = session.scalars(
            select(OrderEventRow).where(
                OrderEventRow.order_intent_id == result.intent_id,
                OrderEventRow.kind == "cancelled",
            )
        ).one()
        assert (cancelled.quantity_units, cancelled.detail) == (758, "reprice")
        balances = _balances(session)
        assert balances[LedgerAccount.RESERVED_CASH] == 0
        assert balances[LedgerAccount.CASH] == BANKROLL - 242 * 5_000
        # A terminal lifecycle cannot be extended, not even by a well-formed event.
        latest = OrderRepository(session).latest_event(result.intent_id)
        assert latest is not None
        with pytest.raises(ValueError, match="terminal"):
            OrderRepository(session).append_event(
                order_event(
                    result.intent_id,
                    latest.sequence + 1,
                    OrderEventKind.ACKNOWLEDGED,
                    NOW,
                    previous_hash=latest.event_hash,
                )
            )


def test_resting_order_cannot_skip_back_to_created() -> None:
    factory, mandate, contract = _setup()
    result = _post(factory, mandate, contract)
    with factory.begin() as session:
        latest = OrderRepository(session).latest_event(result.intent_id)
        assert latest is not None
        with pytest.raises(ValueError, match="invalid order transition"):
            OrderRepository(session).append_event(
                order_event(
                    result.intent_id,
                    latest.sequence + 1,
                    OrderEventKind.SUBMITTED,
                    NOW,
                    previous_hash=latest.event_hash,
                )
            )


def test_post_only_refuses_an_order_that_would_take_liquidity() -> None:
    factory, mandate, contract = _setup()
    # The recorded best YES bid is .43, so a NO bid at .57 would match it.
    result = _post(factory, mandate, contract, price=5_700)
    assert result.outcome is PostOutcome.REJECTED
    assert result.detail == "post_only: order would take liquidity"
    with factory() as session:
        assert _kinds(session, result.intent_id) == ["created", "rejected"]
        assert order_state(session, result.intent_id) is OrderState.REJECTED
        assert outstanding_reservation(session, result.intent_id) == 0
        assert _balances(session)[LedgerAccount.CASH] == BANKROLL
    assert _post(factory, mandate, contract, price=5_600).outcome is PostOutcome.RESTING


def test_self_trade_guard_refuses_a_cross_of_the_accounts_own_resting_order() -> None:
    factory, mandate, contract = _setup()
    resting = _post(factory, mandate, contract, side=OutcomeSide.YES, price=5_000)
    assert resting.outcome is PostOutcome.RESTING
    # YES .50 + NO .50 = $1: the two own orders would match each other.
    crossing = _post(factory, mandate, contract, side=OutcomeSide.NO, price=5_000)
    assert crossing.outcome is PostOutcome.REJECTED
    assert crossing.detail.startswith("would cross own resting yes bid at 5000")
    clear = _post(factory, mandate, contract, side=OutcomeSide.NO, price=4_900)
    assert clear.outcome is PostOutcome.RESTING
    with factory() as session:
        conflict = self_trade_conflict(
            session, ticker=ticker("2028"), side=OutcomeSide.YES, price_units=5_100
        )
        assert conflict is not None and "own resting no bid at 4900" in conflict


def test_client_order_id_is_idempotent() -> None:
    factory, mandate, contract = _setup()
    first = _post(factory, mandate, contract, client_order_id="oracle-fixed")
    again = _post(factory, mandate, contract, client_order_id="oracle-fixed")
    assert first.outcome is PostOutcome.RESTING
    assert again.outcome is PostOutcome.DUPLICATE
    assert again.intent_id == first.intent_id
    with factory() as session:
        assert len(tuple(session.scalars(select(OrderIntentRow)))) == 1
        reserved = reservation_bound_microdollars(5_000, 1_000, Decimal(0))
        assert _balances(session)[LedgerAccount.RESERVED_CASH] == reserved
    derived = _post(factory, mandate, contract, price=4_800)
    with factory() as session:
        intent = session.get(OrderIntentRow, derived.intent_id)
        assert intent is not None and intent.client_order_id.startswith("oracle-")


@pytest.mark.asyncio
async def test_taker_paper_order_refuses_to_cross_an_own_resting_maker_order() -> None:
    factory, mandate, contract = _setup()
    assert _post(factory, mandate, contract, price=5_000).outcome is PostOutcome.RESTING
    clock = Clock(NOW)
    recorded = RecordedMentions(clock)
    client = recorded_client(recorded)

    class _Clock:
        def now(self) -> datetime:
            return clock.now

        async def advance(self, seconds: int) -> None:
            clock.now += timedelta(seconds=seconds)

    def guard(intent: OrderIntent) -> str | None:
        with factory() as session:
            return self_trade_conflict(
                session,
                ticker=intent.ticker,
                side=intent.side,
                price_units=intent.limit_price_units,
            )

    broker = PaperBroker(
        market_client=client,
        clock=_Clock(),
        risk_is_approved=lambda: True,
        exchange_status=client,
        self_trade_check=guard,
    )
    draft = OrderIntent.model_construct(
        id="intent_taker",
        client_order_id="oracle-taker",
        mandate_id=mandate.id,
        strategy=StrategyId.FAVORITE_BASELINE,
        allocation_plan_id="allocation_taker",
        risk_decision_id="risk_taker",
        contract_version_id=contract.id,
        ticker=contract.ticker,
        side=OutcomeSide.YES,
        quantity_units=100,
        limit_price_units=5_100,
        broker=BrokerId.PAPER,
        created_at=NOW,
        mandate_hash=mandate.mandate_hash,
        intent_hash="0" * 64,
    )
    intent = OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )
    with pytest.raises(PaperOrderRejectedError, match="self-trade guard"):
        await broker.execute(intent, expected_contract_hash=contract.content_hash)
