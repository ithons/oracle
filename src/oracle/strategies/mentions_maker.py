"""Quote mention markets from the NO side, where calibration says YES is overpriced.

Recorded mention markets resolved YES about 4c below their pre-event mid in every price
bucket. The strategy rests a NO bid (it sells YES) at least ``min_edge`` above a shrunk fair
value, never more than one tick inside the spread, holds every fill to settlement, and is gone
from the book ``cancel_lead`` before the speech starts. It reads only books: no LLM, no taker
exits.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import ClassVar

from oracle.core.units import PRICE_SCALE
from oracle.marketdata.book import BookSnapshot, tick_units
from oracle.marketdata.mentions import EventSchedule
from oracle.oms.resting import RestingOrder
from oracle.strategies.base import (
    CancelRequest,
    Leg,
    OrderProposal,
    StrategyOutput,
    TimeInForce,
)
from oracle.trading.schemas import MakerRules, OutcomeSide, StrategyId

QUOTED_SIDE = OutcomeSide.NO


@dataclass(frozen=True, slots=True)
class QuoteCandidate:
    ticker: str
    event_ticker: str
    schedule: EventSchedule
    book: BookSnapshot
    price_ranges: tuple[object, ...] = ()


@dataclass(frozen=True, slots=True)
class MakerQuote:
    ticker: str
    event_ticker: str
    yes_mid_units: int
    fair_yes_units: int
    yes_ask_units: int
    quantity_units: int

    @property
    def no_price_units(self) -> int:
        return PRICE_SCALE - self.yes_ask_units

    @property
    def edge_units(self) -> int:
        """What a NO fill earns per contract if YES resolves at the fair value."""
        return self.yes_ask_units - self.fair_yes_units


@dataclass(frozen=True, slots=True)
class QuoteSkip:
    ticker: str
    reason: str


def cancel_cutoff(starts_at: datetime, rules: MakerRules) -> datetime:
    return starts_at - timedelta(minutes=rules.cancel_lead_minutes)


def must_be_gone(starts_at: datetime, *, now: datetime, rules: MakerRules) -> bool:
    """Whether a quote must leave now: the next poll would land inside the pre-event lead."""
    next_poll = now + timedelta(seconds=rules.poll_interval_seconds)
    return next_poll >= cancel_cutoff(starts_at, rules)


def quote_for(candidate: QuoteCandidate, rules: MakerRules) -> MakerQuote | QuoteSkip:
    book = candidate.book
    bid, ask, mid = book.best_yes_bid, book.best_yes_ask, book.yes_mid_units
    if bid is None or ask is None or mid is None:
        return QuoteSkip(candidate.ticker, "one_sided_book")
    if not rules.min_yes_mid_units <= mid <= rules.max_yes_mid_units:
        return QuoteSkip(candidate.ticker, "mid_outside_band")
    fair = mid - rules.fair_shrink_units
    tick = tick_units(candidate.price_ranges, ask)
    # At least min_edge over fair, at most one tick inside the ask, never on the bid.
    target = max(fair + rules.min_edge_units, ask - tick, bid + tick)
    target = -(-target // tick) * tick
    if target >= PRICE_SCALE:
        return QuoteSkip(candidate.ticker, "no_room_above_fair")
    if book.would_take(QUOTED_SIDE, PRICE_SCALE - target):
        return QuoteSkip(candidate.ticker, "would_take")
    return MakerQuote(
        ticker=candidate.ticker,
        event_ticker=candidate.event_ticker,
        yes_mid_units=mid,
        fair_yes_units=fair,
        yes_ask_units=target,
        quantity_units=rules.max_order_quantity_units,
    )


@dataclass(frozen=True, slots=True)
class MakerDecision:
    output: StrategyOutput
    quotes: tuple[MakerQuote, ...]
    skips: tuple[QuoteSkip, ...]


class MentionsMakerStrategy:
    id: ClassVar[StrategyId] = StrategyId.MENTIONS_MAKER
    version: ClassVar[str] = "1"

    def __init__(self, rules: MakerRules) -> None:
        self._rules = rules

    def evaluate(
        self,
        *,
        now: datetime,
        candidates: Sequence[QuoteCandidate],
        resting: Sequence[RestingOrder],
        halted: bool = False,
    ) -> MakerDecision:
        rules = self._rules
        if halted:
            halts = tuple(CancelRequest(order.client_order_id, "halted") for order in resting)
            return MakerDecision(StrategyOutput(cancels=halts), (), ())
        by_ticker = {candidate.ticker: candidate for candidate in candidates}
        cancels: list[CancelRequest] = []
        kept: set[str] = set()
        quotes: list[MakerQuote] = []
        skips: list[QuoteSkip] = []
        decided: dict[str, MakerQuote | QuoteSkip] = {}
        for candidate in candidates:
            if must_be_gone(candidate.schedule.starts_at, now=now, rules=rules):
                decided[candidate.ticker] = QuoteSkip(candidate.ticker, "event_start_lead")
            else:
                decided[candidate.ticker] = quote_for(candidate, rules)
        for order in resting:
            reason = self._cancel_reason(order, by_ticker.get(order.ticker), decided, now)
            if reason is None:
                kept.add(order.ticker)
            else:
                cancels.append(CancelRequest(order.client_order_id, reason))
        proposals: list[OrderProposal] = []
        for ticker, outcome in decided.items():
            if isinstance(outcome, QuoteSkip):
                skips.append(outcome)
                continue
            if ticker in kept:
                continue
            quotes.append(outcome)
            proposals.append(_proposal(outcome, by_ticker[ticker].schedule, rules))
        return MakerDecision(
            StrategyOutput(proposals=tuple(proposals), cancels=tuple(cancels)),
            tuple(quotes),
            tuple(skips),
        )

    def _cancel_reason(
        self,
        order: RestingOrder,
        candidate: QuoteCandidate | None,
        decided: dict[str, MakerQuote | QuoteSkip],
        now: datetime,
    ) -> str | None:
        starts = [
            value
            for value in (
                order.event_starts_at,
                candidate.schedule.starts_at if candidate is not None else None,
            )
            if value is not None
        ]
        # The earlier of the posted and the latest schedule: a speech moved up still clears us.
        if not starts or must_be_gone(min(starts), now=now, rules=self._rules):
            return "event_start_lead"
        outcome = decided.get(order.ticker)
        if outcome is None:
            return "no_longer_quoted"
        if isinstance(outcome, QuoteSkip):
            return f"no_quote:{outcome.reason}"
        if outcome.no_price_units != order.limit_price_units or order.side is not QUOTED_SIDE:
            return "reprice"
        return None


def _proposal(quote: MakerQuote, schedule: EventSchedule, rules: MakerRules) -> OrderProposal:
    return OrderProposal(
        legs=(
            Leg(
                ticker=quote.ticker,
                side=QUOTED_SIDE,
                quantity_units=quote.quantity_units,
                limit_price_units=quote.no_price_units,
            ),
        ),
        time_in_force=TimeInForce.GTD,
        post_only=True,
        expires_at=cancel_cutoff(schedule.starts_at, rules),
        rationale=(
            f"sell YES at {quote.yes_ask_units} vs fair {quote.fair_yes_units} "
            f"(mid {quote.yes_mid_units}, edge {quote.edge_units})"
        ),
    )


@dataclass(frozen=True, slots=True)
class FillOutcomes:
    """Settled NO fills: quantity, distinct events, and YES payout and YES price, both x qty."""

    settled_units: int
    settled_events: int
    yes_payout_microdollars: int
    yes_price_microdollars: int

    @property
    def yes_rate_units(self) -> int | None:
        if not self.settled_units:
            return None
        return self.yes_payout_microdollars // self.settled_units

    @property
    def average_yes_price_units(self) -> int | None:
        if not self.settled_units:
            return None
        return self.yes_price_microdollars // self.settled_units


def kill_rule_armed(outcomes: FillOutcomes, rules: MakerRules) -> bool:
    return (
        outcomes.settled_units >= rules.kill_min_contracts * 100
        and outcomes.settled_events >= rules.kill_min_events
    )


def kill_rule_tripped(outcomes: FillOutcomes, rules: MakerRules) -> bool:
    """YES resolves at or above the average price we sold it at, less the margin: no edge.

    Compared exactly in microdollars: rate >= price - margin, both scaled by settled quantity.
    """
    if not kill_rule_armed(outcomes, rules):
        return False
    margin = rules.kill_margin_units * outcomes.settled_units
    return outcomes.yes_payout_microdollars >= outcomes.yes_price_microdollars - margin
