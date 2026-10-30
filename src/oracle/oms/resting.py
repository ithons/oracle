"""Resting post-only orders on the paper account.

Lifecycle: CREATED -> SUBMITTED -> ACKNOWLEDGED (resting) -> PARTIALLY_FILLED* -> FILLED, or
CANCELLED from any resting state, or REJECTED straight from CREATED when the order would take
liquidity, cross one of the account's own resting orders, or lacks risk approval. Every step is
an append-only, hash-chained order event; cash is reserved when the order rests and released
when it ends.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.time import normalize_utc
from oracle.core.units import PRICE_SCALE, principal_microdollars
from oracle.marketdata.book import BookSnapshot
from oracle.marketdata.mentions import EventSchedule
from oracle.marketdata.tape import TradePrint
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import (
    FillRow,
    LedgerPostingRow,
    MakerFillSourceRow,
    MakerQuoteRow,
    OrderEventRow,
    OrderIntentRow,
)
from oracle.persistence.order_repositories import OrderRepository
from oracle.persistence.portfolio_repositories import PortfolioRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.trading.accounting import (
    fill_transaction,
    release_transaction,
    reservation_transaction,
)
from oracle.trading.paper import order_event
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    AllocationPlan,
    BrokerId,
    CampaignMandate,
    ContractVersion,
    Fill,
    LedgerAccount,
    LedgerTransaction,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    RiskDecision,
    RiskDisposition,
    StrategyId,
    hash_model,
)
from oracle.venue.kalshi.fees import (
    NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS,
    taker_fee_steps,
    taker_trade_fee_microdollars,
)

RESTING_KINDS = frozenset(
    {
        OrderEventKind.ACKNOWLEDGED.value,
        OrderEventKind.PARTIALLY_FILLED.value,
        OrderEventKind.CANCEL_REQUESTED.value,
    }
)
# Builds the next ledger transaction from (sequence, previous hash).
_TransactionBuilder = Callable[[int, str | None], LedgerTransaction | None]
# Fractional fills each round to the cent without a rebate when the fee itself is under a
# cent, so a reservation carries this many quanta of headroom; a fill beyond it tops up.
ROUNDING_HEADROOM_QUANTA = 4


class OrderState(StrEnum):
    CREATED = "created"
    SUBMITTED = "submitted"
    RESTING = "resting"
    PARTIALLY_FILLED = "partially_filled"
    CANCEL_REQUESTED = "cancel_requested"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"

    @property
    def resting(self) -> bool:
        return self in {
            OrderState.RESTING,
            OrderState.PARTIALLY_FILLED,
            OrderState.CANCEL_REQUESTED,
        }


_STATE_BY_KIND = {
    OrderEventKind.CREATED.value: OrderState.CREATED,
    OrderEventKind.SUBMITTED.value: OrderState.SUBMITTED,
    OrderEventKind.SUBMISSION_UNKNOWN.value: OrderState.SUBMITTED,
    OrderEventKind.ACKNOWLEDGED.value: OrderState.RESTING,
    OrderEventKind.PARTIALLY_FILLED.value: OrderState.PARTIALLY_FILLED,
    OrderEventKind.CANCEL_REQUESTED.value: OrderState.CANCEL_REQUESTED,
    OrderEventKind.FILLED.value: OrderState.FILLED,
    OrderEventKind.CANCELLED.value: OrderState.CANCELLED,
    OrderEventKind.REJECTED.value: OrderState.REJECTED,
}


class OrderStateError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class RestingOrder:
    intent_id: str
    client_order_id: str
    mandate_id: str
    strategy: str
    ticker: str
    contract_version_id: str
    side: OutcomeSide
    limit_price_units: int
    quantity_units: int
    filled_units: int
    state: OrderState
    event_ticker: str | None
    event_starts_at: datetime | None
    posted_at: datetime | None
    fillable_after: datetime | None

    @property
    def remaining_units(self) -> int:
        return self.quantity_units - self.filled_units


def order_state(session: Session, intent_id: str) -> OrderState:
    latest = OrderRepository(session).latest_event(intent_id)
    if latest is None:
        raise OrderStateError(f"order {intent_id} has no lifecycle")
    return _STATE_BY_KIND[latest.kind]


def open_orders(
    session: Session,
    *,
    ticker: str | None = None,
    mandate_id: str | None = None,
    strategy: str | None = None,
) -> tuple[RestingOrder, ...]:
    """The account-wide resting index: every order of every strategy still in the book."""
    latest = (
        select(
            OrderEventRow.order_intent_id,
            func.max(OrderEventRow.sequence).label("sequence"),
        )
        .group_by(OrderEventRow.order_intent_id)
        .subquery()
    )
    query = (
        select(OrderIntentRow, OrderEventRow.kind, MakerQuoteRow)
        .join(latest, latest.c.order_intent_id == OrderIntentRow.id)
        .join(
            OrderEventRow,
            (OrderEventRow.order_intent_id == latest.c.order_intent_id)
            & (OrderEventRow.sequence == latest.c.sequence),
        )
        .outerjoin(MakerQuoteRow, MakerQuoteRow.order_intent_id == OrderIntentRow.id)
        .where(OrderEventRow.kind.in_(RESTING_KINDS))
        .order_by(OrderIntentRow.created_at, OrderIntentRow.id)
    )
    if ticker is not None:
        query = query.where(OrderIntentRow.ticker == ticker)
    if mandate_id is not None:
        query = query.where(OrderIntentRow.mandate_id == mandate_id)
    if strategy is not None:
        query = query.where(OrderIntentRow.strategy == strategy)
    return tuple(
        _resting(session, intent, kind, quote) for intent, kind, quote in session.execute(query)
    )


def self_trade_conflict(
    session: Session,
    *,
    ticker: str,
    side: OutcomeSide,
    price_units: int,
) -> str | None:
    """Why a buy on ``side`` at ``price_units`` would cross the account's own resting order.

    A YES bid at y and a NO bid at n on one market match each other when y + n >= $1.
    """
    for order in open_orders(session, ticker=ticker):
        if order.side is side:
            continue
        if order.limit_price_units + price_units >= PRICE_SCALE:
            return (
                f"would cross own resting {order.side.value} bid at "
                f"{order.limit_price_units} ({order.client_order_id})"
            )
    return None


@dataclass(frozen=True, slots=True)
class PostRequest:
    mandate: CampaignMandate
    strategy: StrategyId
    portfolio_id: str
    contract: ContractVersion
    side: OutcomeSide
    price_units: int
    plan: AllocationPlan
    risk: RiskDecision
    book: BookSnapshot
    schedule: EventSchedule
    fair_yes_units: int
    maker_fee_multiplier: Decimal
    fill_latency: timedelta
    now: datetime
    client_order_id: str | None = None


class PostOutcome(StrEnum):
    RESTING = "resting"
    REJECTED = "rejected"
    DUPLICATE = "duplicate"


@dataclass(frozen=True, slots=True)
class PostResult:
    outcome: PostOutcome
    intent_id: str
    client_order_id: str
    detail: str = ""


def reservation_bound_microdollars(
    price_units: int, quantity_units: int, maker_fee_multiplier: Decimal
) -> int:
    """Cash a resting buy can spend: principal, the whole-order maker fee, ceiling slack."""
    principal = principal_microdollars(price_units, quantity_units)
    fee = (
        taker_trade_fee_microdollars(price_units, quantity_units, maker_fee_multiplier)
        if maker_fee_multiplier > 0
        else 0
    )
    # Each fill rounds its fee up by under a microdollar, and each fill can round to the cent.
    slack = quantity_units + ROUNDING_HEADROOM_QUANTA * NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS
    return principal + fee + slack


def post_resting_order(session: Session, request: PostRequest) -> PostResult:
    """Persist a post-only resting buy; refusals end REJECTED and never reserve cash."""
    client_order_id = request.client_order_id or _next_client_order_id(session, request)
    existing = session.scalar(
        select(OrderIntentRow).where(OrderIntentRow.client_order_id == client_order_id)
    )
    if existing is not None:
        return PostResult(PostOutcome.DUPLICATE, existing.id, client_order_id, "already posted")
    decisions = TradingDecisionRepository(session)
    decisions.save_allocation(request.plan)
    decisions.save_risk_decision(request.risk)
    # The intent references both; they must exist before its foreign keys are checked.
    session.flush()
    intent = _intent(request, client_order_id)
    orders = OrderRepository(session)
    orders.save_intent(intent)
    created = order_event(intent.id, 1, OrderEventKind.CREATED, request.now)
    orders.append_event(created)
    refusal = _refusal(session, request, intent)
    if refusal is not None:
        orders.append_event(
            order_event(
                intent.id,
                2,
                OrderEventKind.REJECTED,
                request.now,
                detail=refusal,
                previous_hash=created.event_hash,
            )
        )
        return PostResult(PostOutcome.REJECTED, intent.id, client_order_id, refusal)
    reserved = reservation_bound_microdollars(
        intent.limit_price_units, intent.quantity_units, request.maker_fee_multiplier
    )
    _append_ledger(
        session,
        request.portfolio_id,
        lambda sequence, previous: reservation_transaction(
            portfolio_id=request.portfolio_id,
            order_intent_id=intent.id,
            amount_microdollars=reserved,
            sequence=sequence,
            occurred_at=request.now,
            previous_hash=previous,
        ),
    )
    submitted = order_event(
        intent.id,
        2,
        OrderEventKind.SUBMITTED,
        request.now,
        detail="paper post_only resting order",
        previous_hash=created.event_hash,
    )
    orders.append_event(submitted)
    orders.append_event(
        order_event(
            intent.id,
            3,
            OrderEventKind.ACKNOWLEDGED,
            request.now,
            broker_order_id=client_order_id,
            quantity_units=intent.quantity_units,
            price_units=intent.limit_price_units,
            detail=f"resting orderbook_hash={request.book.payload_hash}",
            previous_hash=submitted.event_hash,
        )
    )
    session.add(_quote_row(request, intent, reserved))
    session.flush()
    return PostResult(PostOutcome.RESTING, intent.id, client_order_id)


def cancel_order(session: Session, intent_id: str, *, now: datetime, reason: str) -> bool:
    """Cancel what rests and release its unspent cash; False when the order already ended."""
    orders = OrderRepository(session)
    latest = orders.latest_event(intent_id)
    if latest is None:
        raise OrderStateError(f"order {intent_id} has no lifecycle")
    if latest.kind not in RESTING_KINDS:
        return False
    intent = session.get(OrderIntentRow, intent_id)
    if intent is None:
        raise OrderStateError(f"order {intent_id} has no intent")
    remaining = intent.quantity_units - _filled_units(session, intent_id)
    orders.append_event(
        order_event(
            intent_id,
            latest.sequence + 1,
            OrderEventKind.CANCELLED,
            now,
            quantity_units=remaining,
            detail=reason,
            previous_hash=latest.event_hash,
        )
    )
    _release_outstanding(session, intent, now=now)
    return True


def apply_fill(
    session: Session,
    order: RestingOrder,
    trade: TradePrint,
    *,
    quantity_units: int,
    maker_fee_multiplier: Decimal,
    portfolio_id: str,
) -> Fill:
    """Book one maker fill at the order's own price, charged maker fees and order rounding."""
    if not 0 < quantity_units <= order.remaining_units:
        raise OrderStateError("fill quantity exceeds what rests")
    orders = OrderRepository(session)
    latest = orders.latest_event(order.intent_id)
    if latest is None or latest.kind not in RESTING_KINDS:
        raise OrderStateError(f"order {order.intent_id} is not resting")
    price = order.limit_price_units
    prior = tuple(
        (row.price_units, row.quantity_units)
        for row in session.scalars(
            select(FillRow)
            .where(FillRow.order_intent_id == order.intent_id)
            .order_by(FillRow.order_event_sequence)
        )
    )
    steps = taker_fee_steps((*prior, (price, quantity_units)), fee_multiplier=maker_fee_multiplier)
    fee = steps[-1].net_fee_microdollars
    sequence = latest.sequence + 1
    terminal = quantity_units == order.remaining_units
    event = order_event(
        order.intent_id,
        sequence,
        OrderEventKind.FILLED if terminal else OrderEventKind.PARTIALLY_FILLED,
        trade.created_time,
        quantity_units=quantity_units,
        price_units=price,
        detail=(
            f"paper_maker through-print trade_id={trade.trade_id} "
            f"yes_price={trade.yes_price_units} count={trade.count_units}"
        ),
        previous_hash=latest.event_hash,
    )
    digest = sha256_json({"intent": order.intent_id, "trade": trade.trade_id})
    fill = Fill(
        id=f"paper_maker_fill_{digest[:32]}",
        order_intent_id=order.intent_id,
        order_event_sequence=sequence,
        broker_fill_id=f"trade:{trade.trade_id}",
        quantity_units=quantity_units,
        price_units=price,
        principal_microdollars=principal_microdollars(price, quantity_units),
        fee_microdollars=fee,
        filled_at=trade.created_time,
    )
    intent = session.get(OrderIntentRow, order.intent_id)
    if intent is None:
        raise OrderStateError(f"order {order.intent_id} has no intent")
    shortfall = fill.principal_microdollars + fee - outstanding_reservation(session, intent.id)
    if shortfall > 0:
        _append_ledger(
            session,
            portfolio_id,
            lambda next_sequence, previous: reservation_transaction(
                portfolio_id=portfolio_id,
                order_intent_id=intent.id,
                amount_microdollars=shortfall,
                sequence=next_sequence,
                occurred_at=trade.created_time,
                previous_hash=previous,
            ),
        )
    orders.append_event(event, fill=fill)
    _append_ledger(
        session,
        portfolio_id,
        lambda next_sequence, previous: fill_transaction(
            portfolio_id=portfolio_id,
            fill=fill,
            sequence=next_sequence,
            previous_hash=previous,
        ),
    )
    session.add(
        MakerFillSourceRow(fill_id=fill.id, order_intent_id=intent.id, trade_id=trade.trade_id)
    )
    session.flush()
    if terminal:
        _release_outstanding(session, intent, now=trade.created_time)
    PortfolioRepository(session).rebuild_position(
        portfolio_id=portfolio_id,
        mandate_id=intent.mandate_id,
        strategy=StrategyId(intent.strategy),
        contract_version_id=intent.contract_version_id,
        side=OutcomeSide(intent.side),
    )
    return fill


def consumed_trade_ids(session: Session, intent_id: str) -> frozenset[str]:
    return frozenset(
        session.scalars(
            select(MakerFillSourceRow.trade_id).where(
                MakerFillSourceRow.order_intent_id == intent_id
            )
        )
    )


def outstanding_reservation(session: Session, intent_id: str) -> int:
    """Cash still reserved for an order: reservations less releases less what fills spent."""
    direct = session.scalar(
        select(func.coalesce(func.sum(LedgerPostingRow.amount_microdollars), 0)).where(
            LedgerPostingRow.reference_type == "order_intent",
            LedgerPostingRow.reference_id == intent_id,
            LedgerPostingRow.account == LedgerAccount.RESERVED_CASH.value,
        )
    )
    fill_ids = select(FillRow.id).where(FillRow.order_intent_id == intent_id)
    spent = session.scalar(
        select(func.coalesce(func.sum(LedgerPostingRow.amount_microdollars), 0)).where(
            LedgerPostingRow.reference_type == "fill",
            LedgerPostingRow.reference_id.in_(fill_ids),
            LedgerPostingRow.account == LedgerAccount.RESERVED_CASH.value,
        )
    )
    return int(direct or 0) + int(spent or 0)


def _refusal(session: Session, request: PostRequest, intent: OrderIntent) -> str | None:
    if request.risk.disposition is RiskDisposition.REJECTED:
        return "risk rejected the quote"
    if request.risk.approved_quantity_units != intent.quantity_units:
        return "quote quantity differs from the risk approval"
    if request.book.would_take(intent.side, intent.limit_price_units):
        return "post_only: order would take liquidity"
    return self_trade_conflict(
        session,
        ticker=intent.ticker,
        side=intent.side,
        price_units=intent.limit_price_units,
    )


def _next_client_order_id(session: Session, request: PostRequest) -> str:
    generation = session.scalar(
        select(func.count())
        .select_from(OrderIntentRow)
        .where(
            OrderIntentRow.mandate_id == request.mandate.id,
            OrderIntentRow.strategy == request.strategy.value,
            OrderIntentRow.ticker == request.contract.ticker,
        )
    )
    digest = sha256_json(
        {
            "mandate": request.mandate.id,
            "strategy": request.strategy.value,
            "ticker": request.contract.ticker,
            "generation": int(generation or 0),
        }
    )
    return f"oracle-{digest[:32]}"


def _intent(request: PostRequest, client_order_id: str) -> OrderIntent:
    draft = OrderIntent.model_construct(
        id=f"intent_{client_order_id.removeprefix('oracle-')}",
        client_order_id=client_order_id,
        mandate_id=request.mandate.id,
        strategy=request.strategy,
        allocation_plan_id=request.plan.id,
        risk_decision_id=request.risk.id,
        contract_version_id=request.contract.id,
        ticker=request.contract.ticker,
        side=request.side,
        quantity_units=request.risk.approved_quantity_units,
        limit_price_units=request.price_units,
        broker=BrokerId.PAPER,
        created_at=request.now,
        mandate_hash=request.mandate.mandate_hash,
        intent_hash="0" * 64,
    )
    return OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )


def _quote_row(request: PostRequest, intent: OrderIntent, reserved: int) -> MakerQuoteRow:
    book = request.book
    best_bid, best_ask, mid = book.best_yes_bid, book.best_yes_ask, book.yes_mid_units
    if best_bid is None or best_ask is None or mid is None:
        raise OrderStateError("a maker quote needs a two-sided book")
    return MakerQuoteRow(
        order_intent_id=intent.id,
        mandate_id=intent.mandate_id,
        event_ticker=request.contract.event_ticker,
        event_starts_at=request.schedule.starts_at,
        milestone_id=request.schedule.milestone_id,
        posted_at=request.now,
        fillable_after=request.now + request.fill_latency,
        yes_mid_units=mid,
        fair_yes_units=request.fair_yes_units,
        best_yes_bid_units=best_bid,
        best_yes_ask_units=best_ask,
        queue_ahead_units=book.quantity_at_or_better(intent.side, intent.limit_price_units),
        reserved_microdollars=reserved,
        orderbook_hash=book.payload_hash,
    )


def _release_outstanding(session: Session, intent: OrderIntentRow, *, now: datetime) -> None:
    amount = outstanding_reservation(session, intent.id)
    if amount < 0:
        raise OrderStateError(f"order {intent.id} spent more than it reserved")
    portfolio_id = campaign_portfolio_id(intent.mandate_id, intent.strategy)
    _append_ledger(
        session,
        portfolio_id,
        lambda sequence, previous: release_transaction(
            portfolio_id=portfolio_id,
            order_intent_id=intent.id,
            amount_microdollars=amount,
            sequence=sequence,
            occurred_at=now,
            previous_hash=previous,
        ),
    )


def _append_ledger(session: Session, portfolio_id: str, build: _TransactionBuilder) -> None:
    ledger = TradingLedgerRepository(session)
    projection = ledger.rebuild(portfolio_id)
    transaction = build(projection.as_of_sequence + 1, projection.as_of_transaction_hash)
    if transaction is not None:
        ledger.append(transaction)


def _filled_units(session: Session, intent_id: str) -> int:
    return int(
        session.scalar(
            select(func.coalesce(func.sum(FillRow.quantity_units), 0)).where(
                FillRow.order_intent_id == intent_id
            )
        )
        or 0
    )


def _resting(
    session: Session, intent: OrderIntentRow, kind: str, quote: MakerQuoteRow | None
) -> RestingOrder:
    return RestingOrder(
        intent_id=intent.id,
        client_order_id=intent.client_order_id,
        mandate_id=intent.mandate_id,
        strategy=intent.strategy,
        ticker=intent.ticker,
        contract_version_id=intent.contract_version_id,
        side=OutcomeSide(intent.side),
        limit_price_units=intent.limit_price_units,
        quantity_units=intent.quantity_units,
        filled_units=_filled_units(session, intent.id),
        state=_STATE_BY_KIND[kind],
        event_ticker=quote.event_ticker if quote is not None else None,
        event_starts_at=normalize_utc(quote.event_starts_at) if quote is not None else None,
        posted_at=normalize_utc(quote.posted_at) if quote is not None else None,
        fillable_after=normalize_utc(quote.fillable_after) if quote is not None else None,
    )
