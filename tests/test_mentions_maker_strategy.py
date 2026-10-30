"""The mentions maker's quoting, pre-event cancels, per-event cap, kill rule and halts."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import func, select

from oracle.marketdata.book import BookSnapshot
from oracle.marketdata.mentions import EventSchedule, parse_mention_event
from oracle.oms.resting import OrderState, RestingOrder, open_orders, outstanding_reservation
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.models import OrderEventRow, OrderIntentRow, TradingAlertRow
from oracle.persistence.trading_repositories import PortfolioRiskHaltRepository
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.mentions_maker import maker_risk_caps, quotable_schedule
from oracle.strategies.mentions_maker import (
    FillOutcomes,
    MentionsMakerStrategy,
    QuoteCandidate,
    QuoteSkip,
    kill_rule_armed,
    kill_rule_tripped,
    must_be_gone,
    quote_for,
)
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import MakerRules, OutcomeSide, RiskCaps
from tests.support.maker_campaign import (
    Clock,
    maker_mandate,
    recorded_client,
    start,
    store,
)
from tests.support.maker_service import maker_service
from tests.support.mention_fixtures import (
    BOOKS_RECORDED_AT,
    EVENT,
    EVENT_STARTS_AT,
    RecordedMentions,
    load,
    ticker,
)

POST_AT = datetime(2026, 10, 29, 23, 39, tzinfo=UTC)
LAST_POLL_AT = datetime(2026, 10, 29, 23, 49, 30, tzinfo=UTC)
PORTFOLIO = campaign_portfolio_id("maker-campaign-1", "mentions_maker")
SCHEDULE = EventSchedule(EVENT, EVENT_STARTS_AT, "702a10a4-4713-481f-98fb-ccbdcc6fc7bc")
RANGES = ({"start": "0.0000", "end": "1.0000", "step": "0.0100"},)


def _candidate(suffix: str) -> QuoteCandidate:
    return QuoteCandidate(
        ticker=ticker(suffix),
        event_ticker=EVENT,
        schedule=SCHEDULE,
        book=BookSnapshot.from_payload(
            ticker(suffix), load(f"orderbook_mention_{suffix}.json"), observed_at=BOOKS_RECORDED_AT
        ),
        price_ranges=RANGES,
    )


def _resting(suffix: str, no_price: int, *, starts: datetime = EVENT_STARTS_AT) -> RestingOrder:
    return RestingOrder(
        intent_id=f"intent-{suffix}",
        client_order_id=f"oracle-{suffix}",
        mandate_id="maker-campaign-1",
        strategy="mentions_maker",
        ticker=ticker(suffix),
        contract_version_id="contract",
        side=OutcomeSide.NO,
        limit_price_units=no_price,
        quantity_units=1_000,
        filled_units=0,
        state=OrderState.RESTING,
        event_ticker=EVENT,
        event_starts_at=starts,
        posted_at=POST_AT,
        fillable_after=POST_AT + timedelta(seconds=60),
    )


def test_quote_sells_yes_at_least_min_edge_over_shrunk_fair_and_one_tick_inside() -> None:
    rules = MakerRules()
    quote = quote_for(_candidate("2028"), rules)
    assert not isinstance(quote, QuoteSkip)
    # bid .43 ask .51: mid .47, fair .43; max(.44, .50, .44) = .50.
    assert (quote.yes_mid_units, quote.fair_yes_units, quote.yes_ask_units) == (
        4_700,
        4_300,
        5_000,
    )
    assert (quote.no_price_units, quote.edge_units) == (5_000, 700)
    # A one-tick spread is joined, never crossed: bid .83 ask .84 quotes .84.
    iran = quote_for(_candidate("iran"), rules)
    assert not isinstance(iran, QuoteSkip) and iran.yes_ask_units == 8_400
    # A larger edge than the spread allows pushes the quote behind the ask.
    wide = quote_for(_candidate("2028"), MakerRules(min_edge_units=1_200))
    assert not isinstance(wide, QuoteSkip) and wide.yes_ask_units == 5_500


def test_quote_skips_mids_outside_the_band() -> None:
    skip = quote_for(_candidate("2028"), MakerRules(max_yes_mid_units=4_000))
    assert skip == QuoteSkip(ticker("2028"), "mid_outside_band")


def test_quotes_leave_once_the_next_poll_would_land_in_the_pre_event_lead() -> None:
    rules = MakerRules()
    assert not must_be_gone(
        EVENT_STARTS_AT, now=datetime(2026, 10, 29, 23, 48, 59, tzinfo=UTC), rules=rules
    )
    assert must_be_gone(
        EVENT_STARTS_AT, now=datetime(2026, 10, 29, 23, 49, tzinfo=UTC), rules=rules
    )


def test_strategy_keeps_cancels_and_reprices_resting_quotes() -> None:
    strategy = MentionsMakerStrategy(MakerRules())
    decision = strategy.evaluate(
        now=POST_AT,
        candidates=(_candidate("2028"), _candidate("iran")),
        resting=(
            _resting("2028", 5_000),
            _resting("iran", 1_700),
            _resting("chin", 7_700),
        ),
    )
    cancels = {item.client_order_id: item.reason for item in decision.output.cancels}
    # 2028 rests at its quote and is kept; IRAN moved; CHIN is no longer a candidate.
    assert cancels == {"oracle-iran": "reprice", "oracle-chin": "no_longer_quoted"}
    (proposal,) = decision.output.proposals
    (leg,) = proposal.legs
    assert (leg.ticker, leg.side, leg.limit_price_units) == (ticker("iran"), OutcomeSide.NO, 1_600)
    assert proposal.post_only and proposal.expires_at == EVENT_STARTS_AT - timedelta(minutes=10)


def test_strategy_cancels_every_quote_of_an_event_about_to_start() -> None:
    strategy = MentionsMakerStrategy(MakerRules())
    decision = strategy.evaluate(
        now=datetime(2026, 10, 29, 23, 49, 30, tzinfo=UTC),
        candidates=(_candidate("2028"),),
        resting=(_resting("2028", 5_000), _resting("chin", 7_700)),
    )
    assert {item.reason for item in decision.output.cancels} == {"event_start_lead"}
    assert len(decision.output.cancels) == 2
    assert decision.output.proposals == ()
    # A speech moved earlier than the posted start still clears the quote.
    moved = MentionsMakerStrategy(MakerRules()).evaluate(
        now=POST_AT,
        candidates=(),
        resting=(_resting("2028", 5_000, starts=POST_AT + timedelta(minutes=5)),),
    )
    assert [item.reason for item in moved.output.cancels] == ["event_start_lead"]


def test_halted_strategy_cancels_everything_and_quotes_nothing() -> None:
    decision = MentionsMakerStrategy(MakerRules()).evaluate(
        now=POST_AT,
        candidates=(_candidate("2028"),),
        resting=(_resting("2028", 5_000),),
        halted=True,
    )
    assert [item.reason for item in decision.output.cancels] == ["halted"]
    assert decision.output.proposals == ()


def test_kill_rule_needs_its_sample_then_compares_exactly() -> None:
    rules = MakerRules(kill_min_contracts=300, kill_min_events=30, kill_margin_units=100)
    # 300 contracts sold at an average YES price of .60 that resolve YES 59% of the time.
    at_threshold = FillOutcomes(
        settled_units=30_000,
        settled_events=30,
        yes_payout_microdollars=5_900 * 30_000,
        yes_price_microdollars=6_000 * 30_000,
    )
    assert kill_rule_armed(at_threshold, rules)
    assert kill_rule_tripped(at_threshold, rules)
    below = FillOutcomes(30_000, 30, 5_899 * 30_000, 6_000 * 30_000)
    assert not kill_rule_tripped(below, rules)
    few_events = FillOutcomes(30_000, 29, 6_000 * 30_000, 6_000 * 30_000)
    assert not kill_rule_armed(few_events, rules) and not kill_rule_tripped(few_events, rules)
    few_contracts = FillOutcomes(29_999, 30, 6_000 * 29_999, 6_000 * 29_999)
    assert not kill_rule_tripped(few_contracts, rules)


def test_maker_caps_bind_the_event_and_market_below_the_mandate() -> None:
    caps = maker_risk_caps(RiskCaps(), MakerRules(max_event_exposure_bps=300))
    assert (caps.max_market_exposure_bps, caps.max_event_exposure_bps) == (300, 300)
    assert caps.max_category_exposure_bps == RiskCaps().max_category_exposure_bps


@pytest.mark.asyncio
async def test_per_event_cap_bounds_every_quote_of_one_event_together() -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    # $1000 bankroll, 1% per event: $10 for all of the town hall's words together.
    rules = MakerRules(max_quoted_markets=6, max_event_exposure_bps=100)
    start(factory, maker_mandate(POST_AT, rules=rules))
    tick = await maker_service(factory, recorded_client(recorded), clock).run_once()
    with factory() as session:
        resting = open_orders(session, strategy="mentions_maker")
        reserved = sum(outstanding_reservation(session, order.intent_id) for order in resting)
        quantities = {order.ticker: order.quantity_units for order in resting}
    assert reserved <= 10_000_000
    # AMER reserves $7.141 (NO .71 x 10 plus slack). 2028 then has $10 - $7.141 - its own
    # $0.041 slack = $2.818 left. 5.63 at .50 costs $2.815 plus half a cent of rounding, over
    # the limit, so risk cuts it to 5.62. CHIN and IRAN find the event full.
    assert quantities == {ticker("amer"): 1_000, ticker("2028"): 562}
    assert tick.posts == 2
    assert reserved == 7_141_000 + 562 * 5_000 + 562 + 40_000


@pytest.mark.asyncio
async def test_a_halt_cancels_every_quote_and_blocks_new_ones() -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    mandate = maker_mandate(POST_AT)
    start(factory, mandate)
    service = maker_service(factory, recorded_client(recorded), clock)
    assert (await service.run_once()).posts == 4
    with factory.begin() as session:
        PortfolioRiskHaltRepository(session).halt(
            portfolio_id=PORTFOLIO,
            mandate_id=mandate.id,
            strategy="mentions_maker",
            halted_at=POST_AT,
            risk_decision_id=None,
            detail="operator test halt",
        )
    clock.now = POST_AT + timedelta(seconds=30)
    tick = await service.run_once()
    assert tick.halted and tick.cancels == 4 and tick.posts == 0
    with factory() as session:
        assert open_orders(session, strategy="mentions_maker") == ()


@pytest.mark.asyncio
async def test_no_authority_or_a_closed_exchange_cancels_every_quote() -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    mandate = maker_mandate(POST_AT)
    start(factory, mandate)
    service = maker_service(factory, recorded_client(recorded), clock)
    assert (await service.run_once()).posts == 4
    recorded.exchange_open = False
    clock.now = POST_AT + timedelta(seconds=30)
    closed = await service.run_once()
    assert (closed.cancels, closed.posts) == (4, 0)
    recorded.exchange_open = True
    clock.now = POST_AT + timedelta(seconds=60)
    assert (await service.run_once()).posts == 4
    with factory.begin() as session:
        CampaignMandateRepository(session).end(mandate.id, at=clock.now, reason="test")
    clock.now = POST_AT + timedelta(seconds=90)
    ended = await service.run_once()
    assert (ended.cancels, ended.posts) == (4, 0)
    with factory() as session:
        reasons = set(
            session.scalars(select(OrderEventRow.detail).where(OrderEventRow.kind == "cancelled"))
        )
    assert reasons == {"exchange_closed", "no_trading_authority"}


@pytest.mark.asyncio
async def test_kill_rule_halts_the_maker_and_raises_a_critical_alert() -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    rules = MakerRules(
        max_quoted_markets=6, kill_min_contracts=1, kill_min_events=1, kill_margin_units=100
    )
    start(factory, maker_mandate(POST_AT, rules=rules))
    client = recorded_client(recorded)
    service = maker_service(factory, client, clock)
    await service.run_once()
    clock.now = LAST_POLL_AT
    assert (await service.run_once()).fills == 6
    # Every word is said: YES pays on 24 contracts sold at an average of .4691.
    settled_at = datetime(2026, 10, 30, 2, 0, tzinfo=UTC)
    for suffix in ("2028", "iran", "amer"):
        recorded.finalize(suffix, result="yes", settled_at=settled_at)
    clock.now = settled_at
    settlement = CampaignSettlementService(
        session_factory=factory, market_client=client, clock=clock
    )
    assert await settlement.poll() == 3
    tick = await service.run_once()
    assert tick.halted
    with factory() as session:
        halt = PortfolioRiskHaltRepository(session).get(PORTFOLIO)
        assert halt is not None and halt.detail.startswith("mentions maker kill rule")
        alert = session.scalars(
            select(TradingAlertRow).where(TradingAlertRow.code == "maker_kill_rule")
        ).one()
        assert alert.severity == "critical"
        assert "YES rate 10000 >= average fill YES price 4691" in alert.detail
        posted = session.scalar(select(func.count()).select_from(OrderIntentRow))
    assert (await service.run_once()).posts == 0
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(OrderIntentRow)) == posted


@pytest.mark.asyncio
async def test_a_missing_tape_pulls_the_quote_instead_of_guessing_fills() -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    start(factory, maker_mandate(POST_AT))
    service = maker_service(factory, recorded_client(recorded), clock)
    assert (await service.run_once()).posts == 4
    recorded.trades.pop(ticker("2028"))
    recorded.fail_trades_for = {ticker("2028")}
    clock.now = POST_AT + timedelta(minutes=2)
    await service.run_once()
    with factory() as session:
        detail = session.scalars(
            select(OrderEventRow.detail)
            .join(OrderIntentRow, OrderIntentRow.id == OrderEventRow.order_intent_id)
            .where(OrderIntentRow.ticker == ticker("2028"), OrderEventRow.kind == "cancelled")
        ).first()
        alert = session.scalars(
            select(TradingAlertRow).where(TradingAlertRow.code == "maker_tape_failed")
        ).first()
    assert detail == "tape_unavailable"
    assert alert is not None


def test_a_market_occurring_before_its_milestone_leaves_before_its_own_occurrence() -> None:
    event = parse_mention_event(load("event_mention_vance_town_hall.json"))
    market = next(item for item in event.markets if item["ticker"] == ticker("2028"))
    rules = MakerRules()
    recorded = quotable_schedule(market, rules, SCHEDULE)
    # Recorded mention markets occur two weeks after the speech: the milestone binds.
    assert recorded is not None and recorded.starts_at == EVENT_STARTS_AT
    early = {**market, "occurrence_datetime": "2026-10-29T23:30:00Z"}
    moved = quotable_schedule(early, rules, SCHEDULE)
    assert moved is not None
    assert moved.starts_at == datetime(2026, 10, 29, 23, 30, tzinfo=UTC)
    assert must_be_gone(
        moved.starts_at, now=datetime(2026, 10, 29, 23, 19, tzinfo=UTC), rules=rules
    )
    assert quotable_schedule({**market, "status": "closed"}, rules, SCHEDULE) is None
