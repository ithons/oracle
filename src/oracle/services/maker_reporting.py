"""Mentions maker readouts: fills, fill rate, fees and the kill-criterion YES rate."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.core.units import PRICE_SCALE
from oracle.oms.resting import RESTING_KINDS
from oracle.persistence.models import (
    ContractVersionRow,
    FillRow,
    OrderEventRow,
    OrderIntentRow,
    SettlementVersionRow,
)
from oracle.strategies.mentions_maker import FillOutcomes
from oracle.trading.schemas import OrderEventKind, OutcomeSide, StrategyId

_MAKER = StrategyId.MENTIONS_MAKER.value


@dataclass(frozen=True, slots=True)
class MakerStats:
    posted_orders: int
    rejected_posts: int
    resting_orders: int
    cancelled_orders: int
    filled_orders: int
    orders_with_fills: int
    posted_units: int
    filled_units: int
    fills: int
    filled_events: int
    maker_fees_microdollars: int
    filled_yes_price_microdollars: int
    outcomes: FillOutcomes

    @property
    def order_fill_rate_bps(self) -> int | None:
        """Share of rested orders that filled at least once."""
        if not self.posted_orders:
            return None
        return self.orders_with_fills * 10_000 // self.posted_orders

    @property
    def unit_fill_rate_bps(self) -> int | None:
        """Share of rested contracts that filled."""
        if not self.posted_units:
            return None
        return self.filled_units * 10_000 // self.posted_units

    @property
    def average_fill_yes_price_units(self) -> int | None:
        if not self.filled_units:
            return None
        return self.filled_yes_price_microdollars // self.filled_units


def maker_stats(session: Session, mandate_id: str) -> MakerStats:
    latest_kinds = _latest_kinds(session, mandate_id)
    posted = {
        intent_id: quantity
        for intent_id, (kind, quantity) in latest_kinds.items()
        if kind != OrderEventKind.REJECTED.value
    }
    fills = tuple(
        session.execute(
            select(
                FillRow.order_intent_id,
                FillRow.quantity_units,
                FillRow.price_units,
                FillRow.fee_microdollars,
                OrderIntentRow.side,
                ContractVersionRow.event_ticker,
            )
            .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
            .join(ContractVersionRow, ContractVersionRow.id == OrderIntentRow.contract_version_id)
            .where(OrderIntentRow.mandate_id == mandate_id, OrderIntentRow.strategy == _MAKER)
        ).all()
    )
    return MakerStats(
        posted_orders=len(posted),
        rejected_posts=len(latest_kinds) - len(posted),
        resting_orders=sum(kind in RESTING_KINDS for kind, _ in latest_kinds.values()),
        cancelled_orders=sum(
            kind == OrderEventKind.CANCELLED.value for kind, _ in latest_kinds.values()
        ),
        filled_orders=sum(kind == OrderEventKind.FILLED.value for kind, _ in latest_kinds.values()),
        orders_with_fills=len({row.order_intent_id for row in fills}),
        posted_units=sum(posted.values()),
        filled_units=sum(int(row.quantity_units) for row in fills),
        fills=len(fills),
        filled_events=len({row.event_ticker for row in fills}),
        maker_fees_microdollars=sum(int(row.fee_microdollars) for row in fills),
        filled_yes_price_microdollars=sum(
            _yes_price(row.side, int(row.price_units)) * int(row.quantity_units) for row in fills
        ),
        outcomes=fill_outcomes(session, mandate_id),
    )


def fill_outcomes(session: Session, mandate_id: str) -> FillOutcomes:
    """Settled NO fills, priced in YES terms: what we sold YES at and what YES paid."""
    rows = session.execute(
        select(
            FillRow.quantity_units,
            FillRow.price_units,
            ContractVersionRow.event_ticker,
            SettlementVersionRow.payout_price_units,
        )
        .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
        .join(ContractVersionRow, ContractVersionRow.id == OrderIntentRow.contract_version_id)
        .join(
            SettlementVersionRow,
            (SettlementVersionRow.contract_version_id == ContractVersionRow.id)
            & (SettlementVersionRow.version == 1),
        )
        .where(
            OrderIntentRow.mandate_id == mandate_id,
            OrderIntentRow.strategy == _MAKER,
            OrderIntentRow.side == OutcomeSide.NO.value,
        )
    ).all()
    return FillOutcomes(
        settled_units=sum(int(row.quantity_units) for row in rows),
        settled_events=len({row.event_ticker for row in rows}),
        yes_payout_microdollars=sum(
            int(row.payout_price_units) * int(row.quantity_units) for row in rows
        ),
        yes_price_microdollars=sum(
            (PRICE_SCALE - int(row.price_units)) * int(row.quantity_units) for row in rows
        ),
    )


def _latest_kinds(session: Session, mandate_id: str) -> dict[str, tuple[str, int]]:
    latest = (
        select(
            OrderEventRow.order_intent_id,
            func.max(OrderEventRow.sequence).label("sequence"),
        )
        .group_by(OrderEventRow.order_intent_id)
        .subquery()
    )
    rows = session.execute(
        select(OrderIntentRow.id, OrderEventRow.kind, OrderIntentRow.quantity_units)
        .join(latest, latest.c.order_intent_id == OrderIntentRow.id)
        .join(
            OrderEventRow,
            (OrderEventRow.order_intent_id == latest.c.order_intent_id)
            & (OrderEventRow.sequence == latest.c.sequence),
        )
        .where(OrderIntentRow.mandate_id == mandate_id, OrderIntentRow.strategy == _MAKER)
    ).all()
    return {str(intent_id): (str(kind), int(quantity)) for intent_id, kind, quantity in rows}


def _yes_price(side: str, price_units: int) -> int:
    return PRICE_SCALE - price_units if side == OutcomeSide.NO.value else price_units
