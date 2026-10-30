"""The mentions maker loop: tape, fills, kill rule, universe, quotes, in that order.

Each tick books fills from prints recorded since the last one before any cancel, so a print
that reached a quote before it was pulled is never lost. Without trading authority, a halt or
a closed exchange, every resting quote is cancelled and nothing new is posted.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Protocol, cast

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.core.units import PRICE_SCALE, parse_price_units, parse_quantity_units
from oracle.execution.paper_maker import MakerOrderView, maker_fills
from oracle.marketdata.book import BookSnapshot
from oracle.marketdata.mentions import (
    EventSchedule,
    MentionEvent,
    event_schedules,
    mention_series_tickers,
    next_cursor,
    parse_mention_event,
)
from oracle.marketdata.pacing import RequestPacer
from oracle.marketdata.tape import TradeTapeRepository, fetch_trades_since
from oracle.oms.resting import (
    PostOutcome,
    PostRequest,
    RestingOrder,
    apply_fill,
    cancel_order,
    consumed_trade_ids,
    open_orders,
    outstanding_reservation,
    post_resting_order,
    reservation_bound_microdollars,
)
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.models import ContractVersionRow
from oracle.persistence.trading_repositories import (
    PortfolioRiskHaltRepository,
    TradingRuntimeRepository,
    record_trading_alert,
)
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.services.campaign_decisions import (
    FeeMetadataClient,
    _ensure_opening_balance,
    _risk_state,
    resolve_fee_policy,
)
from oracle.services.maker_reporting import fill_outcomes
from oracle.strategies.mentions_maker import (
    MakerQuote,
    MentionsMakerStrategy,
    QuoteCandidate,
    cancel_cutoff,
    kill_rule_tripped,
    must_be_gone,
)
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.risk import PortfolioRiskState, RiskLineContext, evaluate_risk
from oracle.trading.schemas import (
    AlertSeverity,
    AllocationPlan,
    CampaignMandate,
    ForecastMode,
    MakerRules,
    OutcomeSide,
    RiskCaps,
    RiskDecision,
    RiskDisposition,
    StrategyId,
    TradingMode,
)
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.fees import (
    UnsupportedFeePolicyError,
    taker_trade_fee_per_unit_microdollars,
)
from oracle.venue.kalshi.rest import exchange_trading_active, parse_kalshi_market
from oracle.venue.kalshi.schemas import MarketStatus

logger = logging.getLogger(__name__)

MAKER = StrategyId.MENTIONS_MAKER
SERIES_TTL = timedelta(hours=6)
EVENT_TTL = timedelta(minutes=15)
# Overlap re-reads a few seconds of tape; trade ids dedupe it.
TAPE_OVERLAP = timedelta(seconds=5)
MAX_MILESTONE_PAGES = 5
# Two public requests per second.
DEFAULT_REQUEST_SPACING_SECONDS = 0.5


class MakerMarketClient(FeeMetadataClient, Protocol):
    async def get_series_list_payload(self, *, category: str) -> dict[str, JsonValue]: ...

    async def get_milestones_payload(
        self,
        *,
        category: str,
        minimum_start_date: datetime,
        limit: int = ...,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]: ...

    async def get_event_payload(self, event_ticker: str) -> dict[str, JsonValue]: ...

    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]: ...

    async def get_trades_payload(
        self,
        *,
        ticker: str,
        min_ts: datetime | None = None,
        limit: int = ...,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]: ...

    async def get_exchange_status_payload(self) -> dict[str, JsonValue]: ...

    async def enrich_market(self, market: dict[str, JsonValue]) -> dict[str, JsonValue]: ...

    def remember_event(self, event: dict[str, JsonValue]) -> dict[str, JsonValue]: ...


@dataclass(frozen=True, slots=True)
class MakerTick:
    fills: int = 0
    cancels: int = 0
    posts: int = 0
    rejected_posts: int = 0
    candidates: int = 0
    halted: bool = False


@dataclass(slots=True)
class _Exposure:
    """Risk state plus what this portfolio's resting quotes could still spend."""

    state: PortfolioRiskState

    def add(self, *, ticker: str, event: str, category: str, amount: int) -> None:
        state = self.state
        self.state = replace(
            state,
            total_open_exposure_microdollars=state.total_open_exposure_microdollars + amount,
            market_exposure_microdollars=_bump(state.market_exposure_microdollars, ticker, amount),
            event_exposure_microdollars=_bump(state.event_exposure_microdollars, event, amount),
            category_exposure_microdollars=_bump(
                state.category_exposure_microdollars, category, amount
            ),
        )

    def spend(self, amount: int) -> None:
        self.state = replace(
            self.state,
            available_cash_microdollars=self.state.available_cash_microdollars - amount,
        )


class MentionsMakerService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: MakerMarketClient,
        clock: Callable[[], datetime] = utc_now,
        pacer: RequestPacer | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._client = market_client
        self._clock = clock
        self._pacer = pacer or RequestPacer(min_interval_seconds=DEFAULT_REQUEST_SPACING_SECONDS)
        self._series: tuple[datetime, frozenset[str]] | None = None
        self._events: dict[str, tuple[datetime, MentionEvent | None]] = {}
        self._fee_multipliers: dict[str, Decimal | None] = {}

    async def run_once(self, *, stand_down: str | None = None) -> MakerTick:
        """One maker tick; ``stand_down`` books fills, then cancels every quote and posts none."""
        now = self._clock()
        mandate = self._authorized_mandate(now)
        if mandate is None:
            cancelled = self._cancel_all(None, now, "no_trading_authority")
            return MakerTick(cancels=cancelled)
        rules = _rules(mandate)
        portfolio_id = campaign_portfolio_id(mandate.id, MAKER.value)
        with self._session_factory.begin() as session:
            _ensure_opening_balance(session, mandate, portfolio_id)
        fills, blind = await self._book_fills(mandate, rules, portfolio_id, now)
        halted = self._apply_kill_rule(mandate, rules, portfolio_id, now)
        if halted:
            return MakerTick(
                fills=fills, cancels=self._cancel_all(mandate.id, now, "halted"), halted=True
            )
        if stand_down is not None:
            return MakerTick(
                fills=fills, cancels=self._cancel_all(mandate.id, now, stand_down), halted=True
            )
        if not await self._exchange_open():
            cancelled = self._cancel_all(mandate.id, now, "exchange_closed")
            return MakerTick(fills=fills, cancels=cancelled)
        # A market whose tape failed this tick is not requoted until the tape is back.
        candidates = tuple(
            candidate
            for candidate in await self._candidates(mandate, rules, now)
            if candidate.ticker not in blind
        )
        with self._session_factory() as session:
            resting = open_orders(session, mandate_id=mandate.id, strategy=MAKER.value)
        decision = MentionsMakerStrategy(rules).evaluate(
            now=now, candidates=candidates, resting=resting
        )
        by_client = {order.client_order_id: order for order in resting}
        cancels = 0
        for request in decision.output.cancels:
            order = by_client.get(request.client_order_id)
            if order is not None and self._cancel(order.intent_id, now, request.reason):
                cancels += 1
        posts, rejected, halted = await self._post_quotes(
            mandate, rules, portfolio_id, decision.quotes, candidates, now
        )
        if halted:
            cancels += self._cancel_all(mandate.id, now, "halted")
        return MakerTick(
            fills=fills,
            cancels=cancels,
            posts=posts,
            rejected_posts=rejected,
            candidates=len(candidates),
            halted=halted,
        )

    def _authorized_mandate(self, now: datetime) -> CampaignMandate | None:
        with self._session_factory() as session:
            runtime = TradingRuntimeRepository(session).get_or_create()
            if (
                runtime.emergency_stopped
                or runtime.modes.trading_mode is not TradingMode.PAPER
                or runtime.modes.forecast_mode is not ForecastMode.PROVIDER_BACKED
            ):
                return None
            mandate = CampaignMandateRepository(session).active(at=now)
        if mandate is None or MAKER not in mandate.strategies:
            return None
        return mandate

    # Fills -----------------------------------------------------------------------------

    async def _book_fills(
        self, mandate: CampaignMandate, rules: MakerRules, portfolio_id: str, now: datetime
    ) -> tuple[int, frozenset[str]]:
        """Fills booked, and the tickers whose tape could not be read."""
        with self._session_factory() as session:
            resting = open_orders(session, mandate_id=mandate.id, strategy=MAKER.value)
        booked = 0
        blind: set[str] = set()
        for order in resting:
            try:
                booked += await self._fill_order(order, rules, portfolio_id, now)
            except Exception as exc:
                blind.add(order.ticker)
                # Without the tape a quote cannot be filled honestly, so it leaves the book.
                logger.exception("maker tape failed for %s", order.ticker)
                self._alert(
                    "maker_tape_failed",
                    "order_intent",
                    order.intent_id,
                    f"{order.ticker}: {type(exc).__name__}: {exc}",
                    now,
                )
                self._cancel(order.intent_id, now, "tape_unavailable")
        return booked, frozenset(blind)

    async def _fill_order(
        self, order: RestingOrder, rules: MakerRules, portfolio_id: str, now: datetime
    ) -> int:
        if order.posted_at is None or order.fillable_after is None or order.event_ticker is None:
            raise ValueError(f"maker order {order.intent_id} has no quote record")
        with self._session_factory() as session:
            latest = TradeTapeRepository(session).latest_time(order.ticker)
        since = max(latest or order.posted_at, order.posted_at) - TAPE_OVERLAP
        await self._pacer.wait()
        prints = await fetch_trades_since(self._client, order.ticker, since)
        multiplier = await self._maker_multiplier(order.event_ticker)
        if multiplier is None:
            raise ValueError(f"{order.event_ticker} has an unmodeled maker fee")
        fillable_until = (
            cancel_cutoff(order.event_starts_at, rules) if order.event_starts_at else None
        )
        with self._session_factory.begin() as session:
            tape = TradeTapeRepository(session)
            tape.record(prints, observed_at=now)
            view = MakerOrderView(
                ticker=order.ticker,
                side=order.side,
                limit_price_units=order.limit_price_units,
                remaining_units=order.remaining_units,
                fillable_after=order.fillable_after,
                fillable_until=fillable_until,
            )
            fills = maker_fills(
                view,
                tape.prints_after(order.ticker, order.fillable_after),
                consumed=consumed_trade_ids(session, order.intent_id),
            )
            current = order
            for fill in fills:
                apply_fill(
                    session,
                    current,
                    fill.trade,
                    quantity_units=fill.quantity_units,
                    maker_fee_multiplier=multiplier,
                    portfolio_id=portfolio_id,
                )
                current = replace(current, filled_units=current.filled_units + fill.quantity_units)
        return len(fills)

    async def _maker_multiplier(self, event_ticker: str) -> Decimal | None:
        if event_ticker not in self._fee_multipliers:
            await self._pacer.wait()
            try:
                policy = await resolve_fee_policy(self._client, event_ticker)
                self._fee_multipliers[event_ticker] = policy.maker_multiplier
            except UnsupportedFeePolicyError as exc:
                logger.warning("maker cannot price fees on %s: %s", event_ticker, exc)
                self._fee_multipliers[event_ticker] = None
        return self._fee_multipliers[event_ticker]

    # Kill rule and halts ---------------------------------------------------------------

    def _apply_kill_rule(
        self, mandate: CampaignMandate, rules: MakerRules, portfolio_id: str, now: datetime
    ) -> bool:
        with self._session_factory.begin() as session:
            halts = PortfolioRiskHaltRepository(session)
            if halts.get(portfolio_id) is not None:
                return True
            outcomes = fill_outcomes(session, mandate.id)
            if not kill_rule_tripped(outcomes, rules):
                return False
            detail = (
                f"mentions maker kill rule: fill-conditional YES rate {outcomes.yes_rate_units} "
                f">= average fill YES price {outcomes.average_yes_price_units} less "
                f"{rules.kill_margin_units} over {outcomes.settled_units} units in "
                f"{outcomes.settled_events} events"
            )
            self._halt(session, mandate, portfolio_id, now, detail, code="maker_kill_rule")
        return True

    def _halt(
        self,
        session: Session,
        mandate: CampaignMandate,
        portfolio_id: str,
        now: datetime,
        detail: str,
        *,
        code: str,
        risk_decision_id: str | None = None,
    ) -> None:
        _, created = PortfolioRiskHaltRepository(session).halt(
            portfolio_id=portfolio_id,
            mandate_id=mandate.id,
            strategy=MAKER.value,
            halted_at=now,
            risk_decision_id=risk_decision_id,
            detail=detail,
        )
        if created:
            record_trading_alert(
                session,
                code=code,
                severity=AlertSeverity.CRITICAL,
                detail=detail,
                related_type="portfolio",
                related_id=portfolio_id,
                dedupe_key=portfolio_id,
                now=now,
            )

    async def _exchange_open(self) -> bool:
        await self._pacer.wait()
        status = await self._client.get_exchange_status_payload()
        return exchange_trading_active(status, 0)

    # Universe --------------------------------------------------------------------------

    async def _candidates(
        self, mandate: CampaignMandate, rules: MakerRules, now: datetime
    ) -> tuple[QuoteCandidate, ...]:
        series = await self._mention_series(now)
        schedules = await self._schedules(now)
        with self._session_factory() as session:
            resting = {
                order.ticker
                for order in open_orders(session, mandate_id=mandate.id, strategy=MAKER.value)
            }
        horizon = now + timedelta(hours=rules.max_lead_hours)
        ranked: list[tuple[bool, int, str, dict[str, JsonValue], EventSchedule]] = []
        for schedule in sorted(schedules.values(), key=lambda item: item.starts_at):
            if schedule.starts_at > horizon or must_be_gone(
                schedule.starts_at, now=now, rules=rules
            ):
                continue
            event = await self._event(schedule.event_ticker, now)
            if event is None or event.series_ticker not in series:
                continue
            for market in event.markets:
                ticker = str(market.get("ticker"))
                effective = quotable_schedule(market, rules, schedule)
                if effective is None or must_be_gone(effective.starts_at, now=now, rules=rules):
                    continue
                ranked.append((ticker in resting, _volume_units(market), ticker, market, effective))
        ranked.sort(key=lambda item: (not item[0], -item[1], item[2]))
        candidates: list[QuoteCandidate] = []
        for _, _, ticker, market, schedule in ranked[: rules.max_quoted_markets]:
            try:
                await self._pacer.wait()
                payload = await self._client.get_orderbook_payload(ticker)
                book = BookSnapshot.from_payload(ticker, payload, observed_at=self._clock())
            except Exception as exc:
                logger.warning("maker skipped %s: book unavailable: %s", ticker, exc)
                continue
            ranges = market.get("price_ranges")
            candidates.append(
                QuoteCandidate(
                    ticker=ticker,
                    event_ticker=schedule.event_ticker,
                    schedule=schedule,
                    book=book,
                    price_ranges=tuple(ranges) if isinstance(ranges, list) else (),
                )
            )
        return tuple(candidates)

    async def _mention_series(self, now: datetime) -> frozenset[str]:
        if self._series is None or now - self._series[0] >= SERIES_TTL:
            await self._pacer.wait()
            payload = await self._client.get_series_list_payload(category="Mentions")
            self._series = (now, mention_series_tickers(payload))
        return self._series[1]

    async def _schedules(self, now: datetime) -> dict[str, EventSchedule]:
        schedules: dict[str, EventSchedule] = {}
        cursor: str | None = None
        for _ in range(MAX_MILESTONE_PAGES):
            await self._pacer.wait()
            payload = await self._client.get_milestones_payload(
                category="Mentions", minimum_start_date=now, cursor=cursor
            )
            for ticker, schedule in event_schedules(payload).items():
                known = schedules.get(ticker)
                if known is None or schedule.starts_at < known.starts_at:
                    schedules[ticker] = schedule
            cursor = next_cursor(payload)
            if cursor is None:
                break
        return schedules

    async def _event(self, event_ticker: str, now: datetime) -> MentionEvent | None:
        cached = self._events.get(event_ticker)
        if cached is not None and now - cached[0] < EVENT_TTL:
            return cached[1]
        try:
            await self._pacer.wait()
            payload = await self._client.get_event_payload(event_ticker)
            event = parse_mention_event(payload)
        except Exception as exc:
            # Remembered as missing until it expires, so one bad event is not refetched each tick.
            logger.warning("maker skipped event %s: %s", event_ticker, exc)
            self._events[event_ticker] = (now, None)
            return None
        self._client.remember_event(event.metadata)
        self._events[event_ticker] = (now, event)
        return event

    # Quotes ----------------------------------------------------------------------------

    async def _post_quotes(
        self,
        mandate: CampaignMandate,
        rules: MakerRules,
        portfolio_id: str,
        quotes: Sequence[MakerQuote],
        candidates: Sequence[QuoteCandidate],
        now: datetime,
    ) -> tuple[int, int, bool]:
        if not quotes:
            return 0, 0, False
        by_ticker = {candidate.ticker: candidate for candidate in candidates}
        markets = {
            str(market.get("ticker")): market
            for _, event in self._events.values()
            if event is not None
            for market in event.markets
        }
        exposure = self._exposure(mandate, portfolio_id, now)
        caps = maker_risk_caps(mandate.risk_caps, rules)
        posts = rejected = 0
        for quote in quotes:
            candidate = by_ticker[quote.ticker]
            try:
                outcome = await self._post_quote(
                    mandate,
                    portfolio_id,
                    quote,
                    candidate,
                    markets[quote.ticker],
                    exposure,
                    caps,
                    rules,
                    now,
                )
            except Exception as exc:
                logger.exception("maker quote failed for %s", quote.ticker)
                self._alert(
                    "maker_quote_failed",
                    "market",
                    quote.ticker,
                    f"{type(exc).__name__}: {exc}",
                    now,
                )
                continue
            if outcome == "halted":
                return posts, rejected, True
            posts += outcome == PostOutcome.RESTING.value
            rejected += outcome == PostOutcome.REJECTED.value
        return posts, rejected, False

    async def _post_quote(
        self,
        mandate: CampaignMandate,
        portfolio_id: str,
        quote: MakerQuote,
        candidate: QuoteCandidate,
        market_payload: dict[str, JsonValue],
        exposure: _Exposure,
        caps: RiskCaps,
        rules: MakerRules,
        now: datetime,
    ) -> str:
        multiplier = await self._maker_multiplier(quote.event_ticker)
        if multiplier is None:
            return "unpriced"
        enriched = await self._client.enrich_market(market_payload)
        market = parse_kalshi_market(cast(dict[str, Any], enriched))
        contract = build_contract_version(market, observed_at=now)
        price = quote.no_price_units
        quote_id = (
            "maker_quote_"
            + sha256_json(
                {
                    "mandate": mandate.id,
                    "ticker": quote.ticker,
                    "at": now.isoformat(),
                    "price": price,
                }
            )[:32]
        )
        plan, risk = size_quote(
            mandate_id=mandate.id,
            quote_id=quote_id,
            quote=quote,
            category=contract.category,
            maker_fee_multiplier=multiplier,
            state=exposure.state,
            caps=caps,
            now=now,
        )
        if any(violation.code == "drawdown_halt" for violation in risk.violations):
            with self._session_factory.begin() as session:
                detail = (
                    f"mentions_maker portfolio drawdown reached the "
                    f"{caps.max_drawdown_bps / 100:g}% campaign limit"
                )
                self._halt(session, mandate, portfolio_id, now, detail, code="drawdown_halt")
            return "halted"
        if risk.disposition is RiskDisposition.REJECTED:
            return "risk_rejected"
        with self._session_factory.begin() as session:
            stored = UniverseRepository(session).save_contract(contract)
            result = post_resting_order(
                session,
                PostRequest(
                    mandate=mandate,
                    strategy=MAKER,
                    portfolio_id=portfolio_id,
                    contract=stored,
                    side=OutcomeSide.NO,
                    price_units=price,
                    plan=plan,
                    risk=risk,
                    book=candidate.book,
                    schedule=candidate.schedule,
                    fair_yes_units=quote.fair_yes_units,
                    maker_fee_multiplier=multiplier,
                    fill_latency=timedelta(seconds=rules.poll_interval_seconds),
                    now=now,
                ),
            )
            if result.outcome is PostOutcome.RESTING:
                reserved = outstanding_reservation(session, result.intent_id)
                exposure.add(
                    ticker=quote.ticker,
                    event=quote.event_ticker,
                    category=stored.category,
                    amount=reserved,
                )
                exposure.spend(reserved)
        if result.outcome is PostOutcome.REJECTED:
            logger.info("maker post on %s refused: %s", quote.ticker, result.detail)
        return result.outcome.value

    def _exposure(self, mandate: CampaignMandate, portfolio_id: str, now: datetime) -> _Exposure:
        """The risk state once per tick, with resting quotes counted at their reservations."""
        with self._session_factory.begin() as session:
            exposure = _Exposure(_risk_state(session, mandate, MAKER, portfolio_id, now=now))
            for order in open_orders(session, mandate_id=mandate.id, strategy=MAKER.value):
                contract = session.get(ContractVersionRow, order.contract_version_id)
                if contract is None:
                    raise ValueError(f"maker order {order.intent_id} has no contract")
                exposure.add(
                    ticker=order.ticker,
                    event=order.event_ticker or contract.event_ticker,
                    category=contract.category,
                    amount=outstanding_reservation(session, order.intent_id),
                )
        return exposure

    # Cancels and alerts ----------------------------------------------------------------

    def _cancel(self, intent_id: str, now: datetime, reason: str) -> bool:
        try:
            with self._session_factory.begin() as session:
                return cancel_order(session, intent_id, now=now, reason=reason)
        except Exception as exc:
            logger.exception("maker cancel failed for %s", intent_id)
            self._alert(
                "maker_cancel_failed",
                "order_intent",
                intent_id,
                f"{type(exc).__name__}: {exc}",
                now,
                severity=AlertSeverity.CRITICAL,
            )
            return False

    def _cancel_all(self, mandate_id: str | None, now: datetime, reason: str) -> int:
        with self._session_factory() as session:
            resting = open_orders(session, mandate_id=mandate_id, strategy=MAKER.value)
        return sum(self._cancel(order.intent_id, now, reason) for order in resting)

    def _alert(
        self,
        code: str,
        related_type: str,
        related_id: str,
        detail: str,
        now: datetime,
        *,
        severity: AlertSeverity = AlertSeverity.WARNING,
    ) -> None:
        try:
            with self._session_factory.begin() as session:
                record_trading_alert(
                    session,
                    code=code,
                    severity=severity,
                    detail=detail[:2_000],
                    related_type=related_type,
                    related_id=related_id,
                    dedupe_key=now.date().isoformat(),
                    now=now,
                )
        except Exception:
            logger.exception("could not record maker alert %s", code)


def size_quote(
    *,
    mandate_id: str,
    quote_id: str,
    quote: MakerQuote,
    category: str,
    maker_fee_multiplier: Decimal,
    state: PortfolioRiskState,
    caps: RiskCaps,
    now: datetime,
) -> tuple[AllocationPlan, RiskDecision]:
    """Allocation and risk for one quote; its reservation slack counts against every cap."""
    price = quote.no_price_units
    slack = reservation_bound_microdollars(price, quote.quantity_units, maker_fee_multiplier) - (
        price * quote.quantity_units
    )
    loaded = _Exposure(state)
    loaded.add(ticker=quote.ticker, event=quote.event_ticker, category=category, amount=slack)
    loaded.spend(slack)
    fee_per_unit = (
        taker_trade_fee_per_unit_microdollars(price, maker_fee_multiplier)
        if maker_fee_multiplier
        else 0
    )
    no_value = PRICE_SCALE - quote.fair_yes_units
    block = MarginalBlock(
        signal_id=quote_id,
        market_id=quote.ticker,
        event_id=quote.event_ticker,
        category=category,
        quantity_units=quote.quantity_units,
        price_units=price,
        point_probability_bps=no_value,
        conservative_probability_bps=no_value,
        fee_microdollars_per_unit=fee_per_unit,
    )
    plan = allocate_blocks(
        mandate_id=mandate_id,
        strategy=MAKER,
        blocks=(block,),
        capacity=_capacity(loaded.state, caps, quote.ticker, quote.event_ticker, category),
        created_at=now,
    )
    context = RiskLineContext(
        signal_id=quote_id,
        ticker=quote.ticker,
        event_id=quote.event_ticker,
        category=category,
        ladder=((price, quote.quantity_units),),
        fee_multiplier=maker_fee_multiplier,
    )
    risk = evaluate_risk(
        plan, contexts={quote_id: context}, state=loaded.state, caps=caps, decided_at=now
    )
    return plan, risk


def maker_risk_caps(caps: RiskCaps, rules: MakerRules) -> RiskCaps:
    """The mandate caps with the maker's tighter per-event cap; a market never exceeds it."""
    event = min(caps.max_event_exposure_bps, rules.max_event_exposure_bps)
    return caps.model_copy(
        update={
            "max_event_exposure_bps": event,
            "max_market_exposure_bps": min(caps.max_market_exposure_bps, event),
        }
    )


def _capacity(
    state: PortfolioRiskState,
    caps: RiskCaps,
    ticker: str,
    event: str,
    category: str,
) -> AllocationCapacity:
    bankroll = state.bankroll_microdollars

    def remaining(bps: int, used: int) -> int:
        return max(0, bankroll * bps // 10_000 - used)

    return AllocationCapacity(
        available_cash_microdollars=max(0, state.available_cash_microdollars),
        market_limits={
            ticker: remaining(
                caps.max_market_exposure_bps, state.market_exposure_microdollars.get(ticker, 0)
            )
        },
        event_limits={
            event: remaining(
                caps.max_event_exposure_bps, state.event_exposure_microdollars.get(event, 0)
            )
        },
        category_limits={
            category: remaining(
                caps.max_category_exposure_bps,
                state.category_exposure_microdollars.get(category, 0),
            )
        },
        total_limit_microdollars=remaining(
            caps.max_total_open_exposure_bps, state.total_open_exposure_microdollars
        ),
    )


def quotable_schedule(
    market: dict[str, JsonValue], rules: MakerRules, schedule: EventSchedule
) -> EventSchedule | None:
    """The market's own schedule if its nested snapshot is worth a book request.

    Quotes leave before the earlier of the milestone start and the market's own occurrence
    or close, so a market that resolves before its speech is never rested through.
    """
    try:
        parsed = parse_kalshi_market(cast(dict[str, Any], market))
        bid = parse_price_units(str(market.get("yes_bid_dollars")))
        ask = parse_price_units(str(market.get("yes_ask_dollars")))
    except (ValueError, TypeError):
        return None
    if parsed.status is not MarketStatus.ACTIVE or parsed.market_type != "binary":
        return None
    if parsed.close_time is None or not 0 < bid < ask < PRICE_SCALE:
        return None
    if not rules.min_yes_mid_units <= (bid + ask) // 2 <= rules.max_yes_mid_units:
        return None
    starts = min(
        value
        for value in (schedule.starts_at, parsed.occurrence_datetime, parsed.close_time)
        if value is not None
    )
    return replace(schedule, starts_at=starts)


def _volume_units(market: dict[str, JsonValue]) -> int:
    try:
        return parse_quantity_units(str(market.get("volume_24h_fp")))
    except ValueError:
        return 0


def _rules(mandate: CampaignMandate) -> MakerRules:
    if mandate.maker_rules is None:
        raise ValueError("a mentions maker mandate carries maker rules")
    return mandate.maker_rules


def _bump(values: dict[str, int], key: str, amount: int) -> dict[str, int]:
    return {**values, key: values.get(key, 0) + amount}
