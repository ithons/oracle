from __future__ import annotations

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.persistence.models import FillRow, OrderEventRow, OrderIntentRow
from oracle.trading.paper import PaperExecutionResult
from oracle.trading.schemas import (
    BrokerId,
    Fill,
    OrderEvent,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    StrategyId,
)

_TERMINAL_KINDS = frozenset(
    {OrderEventKind.FILLED, OrderEventKind.CANCELLED, OrderEventKind.REJECTED}
)
_ALLOWED_TRANSITIONS = {
    OrderEventKind.CREATED: frozenset(
        {
            OrderEventKind.SUBMITTED,
            OrderEventKind.PARTIALLY_FILLED,
            OrderEventKind.FILLED,
            OrderEventKind.CANCELLED,
            OrderEventKind.REJECTED,
        }
    ),
    OrderEventKind.SUBMITTED: frozenset(
        {
            OrderEventKind.SUBMISSION_UNKNOWN,
            OrderEventKind.ACKNOWLEDGED,
            OrderEventKind.REJECTED,
        }
    ),
    OrderEventKind.SUBMISSION_UNKNOWN: frozenset(
        {
            OrderEventKind.ACKNOWLEDGED,
            OrderEventKind.REJECTED,
        }
    ),
    OrderEventKind.ACKNOWLEDGED: frozenset(
        {
            OrderEventKind.PARTIALLY_FILLED,
            OrderEventKind.FILLED,
            OrderEventKind.CANCEL_REQUESTED,
            OrderEventKind.CANCELLED,
            OrderEventKind.REJECTED,
        }
    ),
    OrderEventKind.CANCEL_REQUESTED: frozenset(
        {
            OrderEventKind.PARTIALLY_FILLED,
            OrderEventKind.FILLED,
            OrderEventKind.CANCELLED,
        }
    ),
    OrderEventKind.PARTIALLY_FILLED: frozenset(
        {
            OrderEventKind.PARTIALLY_FILLED,
            OrderEventKind.FILLED,
            OrderEventKind.CANCELLED,
        }
    ),
}


class OrderRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save_intent(self, intent: OrderIntent) -> None:
        existing = self._session.get(OrderIntentRow, intent.id)
        if existing is not None:
            if existing.intent_hash == intent.intent_hash:
                return
            raise ValueError(f"order intent {intent.id!r} already has different contents")
        self._session.add(
            OrderIntentRow(
                id=intent.id,
                client_order_id=intent.client_order_id,
                mandate_id=intent.mandate_id,
                strategy=intent.strategy.value,
                allocation_plan_id=intent.allocation_plan_id,
                risk_decision_id=intent.risk_decision_id,
                contract_version_id=intent.contract_version_id,
                ticker=intent.ticker,
                side=intent.side.value,
                quantity_units=intent.quantity_units,
                limit_price_units=intent.limit_price_units,
                broker=intent.broker.value,
                created_at=intent.created_at,
                mandate_hash=intent.mandate_hash,
                intent_hash=intent.intent_hash,
            )
        )
        self._session.flush()

    def append_event(self, event: OrderEvent, *, fill: Fill | None = None) -> None:
        key = (event.order_intent_id, event.sequence)
        existing = self._session.get(OrderEventRow, key)
        if existing is not None:
            if existing.event_hash == event.event_hash:
                self._validate_existing_fill(fill)
                return
            raise ValueError("order event sequence already has different contents")
        intent = self._session.get(OrderIntentRow, event.order_intent_id)
        if intent is None:
            raise ValueError("order event references an unknown intent")
        prior = self.latest_event(event.order_intent_id)
        self._validate_transition(event, prior)
        self._validate_fill(event, fill, intent.quantity_units)
        self._session.add(
            OrderEventRow(
                order_intent_id=event.order_intent_id,
                sequence=event.sequence,
                kind=event.kind.value,
                occurred_at=event.occurred_at,
                broker_order_id=event.broker_order_id,
                quantity_units=event.quantity_units,
                price_units=event.price_units,
                detail=event.detail,
                previous_hash=event.previous_hash,
                event_hash=event.event_hash,
            )
        )
        self._session.flush()
        if fill is not None:
            self._session.add(
                FillRow(
                    id=fill.id,
                    order_intent_id=fill.order_intent_id,
                    order_event_sequence=fill.order_event_sequence,
                    broker_fill_id=fill.broker_fill_id,
                    quantity_units=fill.quantity_units,
                    price_units=fill.price_units,
                    principal_microdollars=fill.principal_microdollars,
                    fee_microdollars=fill.fee_microdollars,
                    filled_at=fill.filled_at,
                )
            )
            self._session.flush()

    def persist_execution(self, result: PaperExecutionResult) -> None:
        self.save_intent(result.intent)
        fills = {fill.order_event_sequence: fill for fill in result.fills}
        for event in result.events:
            self.append_event(event, fill=fills.get(event.sequence))

    def load_execution(self, order_intent_id: str) -> PaperExecutionResult | None:
        latest = self.latest_event(order_intent_id)
        if latest is None or OrderEventKind(latest.kind) not in _TERMINAL_KINDS:
            return None
        intent_row = self._session.get(OrderIntentRow, order_intent_id)
        if intent_row is None:
            raise ValueError("terminal order lifecycle is missing its intent")
        event_rows = self._session.execute(
            select(OrderEventRow)
            .where(OrderEventRow.order_intent_id == order_intent_id)
            .order_by(OrderEventRow.sequence)
        ).scalars()
        fill_rows = self._session.execute(
            select(FillRow)
            .where(FillRow.order_intent_id == order_intent_id)
            .order_by(FillRow.order_event_sequence)
        ).scalars()
        events = tuple(_order_event(row) for row in event_rows)
        fills = tuple(_fill(row) for row in fill_rows)
        detail = next((event.detail for event in reversed(events) if event.detail), "")
        marker = "orderbook_hash="
        orderbook_hash = detail.partition(marker)[2].split()[0] if marker in detail else ""
        return PaperExecutionResult(
            intent=_order_intent(intent_row),
            events=events,
            fills=fills,
            cancelled_quantity_units=(
                intent_row.quantity_units - sum(fill.quantity_units for fill in fills)
            ),
            orderbook_hash=orderbook_hash,
        )

    def latest_event(self, order_intent_id: str) -> OrderEventRow | None:
        return self._session.execute(
            select(OrderEventRow)
            .where(OrderEventRow.order_intent_id == order_intent_id)
            .order_by(OrderEventRow.sequence.desc())
            .limit(1)
        ).scalar_one_or_none()

    def _validate_transition(
        self,
        event: OrderEvent,
        prior: OrderEventRow | None,
    ) -> None:
        if prior is None:
            if event.sequence != 1 or event.kind is not OrderEventKind.CREATED:
                raise ValueError("order lifecycle must begin with sequence-one created event")
            if event.previous_hash is not None:
                raise ValueError("initial order event cannot have a previous hash")
            return
        prior_kind = OrderEventKind(prior.kind)
        if prior_kind in _TERMINAL_KINDS:
            raise ValueError("terminal order lifecycle cannot be extended")
        if event.sequence != prior.sequence + 1:
            raise ValueError("order event sequence is not contiguous")
        if event.previous_hash != prior.event_hash:
            raise ValueError("order event hash chain is broken")
        if event.kind not in _ALLOWED_TRANSITIONS.get(prior_kind, frozenset()):
            raise ValueError(f"invalid order transition {prior_kind.value} to {event.kind.value}")

    def _validate_fill(
        self,
        event: OrderEvent,
        fill: Fill | None,
        intent_quantity: int,
    ) -> None:
        fill_kind = event.kind in {OrderEventKind.PARTIALLY_FILLED, OrderEventKind.FILLED}
        if fill_kind != (fill is not None):
            raise ValueError("fill event and fill record must be appended together")
        if fill is None:
            return
        if (
            fill.order_intent_id != event.order_intent_id
            or fill.order_event_sequence != event.sequence
            or fill.quantity_units != event.quantity_units
            or fill.price_units != event.price_units
        ):
            raise ValueError("fill does not match its order event")
        filled = self._session.scalar(
            select(func.coalesce(func.sum(FillRow.quantity_units), 0)).where(
                FillRow.order_intent_id == event.order_intent_id
            )
        )
        if int(filled or 0) + fill.quantity_units > intent_quantity:
            raise ValueError("fills exceed order intent quantity")

    def _validate_existing_fill(self, fill: Fill | None) -> None:
        if fill is None:
            return
        existing = self._session.get(FillRow, fill.id)
        if existing is None:
            raise ValueError("existing fill event is missing its fill")
        if (
            existing.order_intent_id != fill.order_intent_id
            or existing.order_event_sequence != fill.order_event_sequence
            or existing.quantity_units != fill.quantity_units
            or existing.price_units != fill.price_units
            or existing.principal_microdollars != fill.principal_microdollars
            or existing.fee_microdollars != fill.fee_microdollars
        ):
            raise ValueError("fill identity already has different contents")


def _order_intent(row: OrderIntentRow) -> OrderIntent:
    return OrderIntent(
        id=row.id,
        client_order_id=row.client_order_id,
        mandate_id=row.mandate_id,
        strategy=StrategyId(row.strategy),
        allocation_plan_id=row.allocation_plan_id,
        risk_decision_id=row.risk_decision_id,
        contract_version_id=row.contract_version_id,
        ticker=row.ticker,
        side=OutcomeSide(row.side),
        quantity_units=row.quantity_units,
        limit_price_units=row.limit_price_units,
        broker=BrokerId(row.broker),
        created_at=row.created_at,
        mandate_hash=row.mandate_hash,
        intent_hash=row.intent_hash,
    )


def _order_event(row: OrderEventRow) -> OrderEvent:
    return OrderEvent(
        order_intent_id=row.order_intent_id,
        sequence=row.sequence,
        kind=OrderEventKind(row.kind),
        occurred_at=row.occurred_at,
        broker_order_id=row.broker_order_id,
        quantity_units=row.quantity_units,
        price_units=row.price_units,
        detail=row.detail,
        previous_hash=row.previous_hash,
        event_hash=row.event_hash,
    )


def _fill(row: FillRow) -> Fill:
    return Fill(
        id=row.id,
        order_intent_id=row.order_intent_id,
        order_event_sequence=row.order_event_sequence,
        broker_fill_id=row.broker_fill_id,
        quantity_units=row.quantity_units,
        price_units=row.price_units,
        principal_microdollars=row.principal_microdollars,
        fee_microdollars=row.fee_microdollars,
        filled_at=row.filled_at,
    )
