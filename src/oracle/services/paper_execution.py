from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.models import LedgerPostingRow
from oracle.persistence.order_repositories import OrderRepository
from oracle.persistence.portfolio_repositories import PortfolioRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.trading.accounting import (
    fill_transaction,
    release_transaction,
    reservation_transaction,
)
from oracle.trading.paper import EntryBand, PaperBroker, PaperExecutionResult, order_event
from oracle.trading.schemas import LedgerAccount, OrderEventKind, OrderIntent

logger = logging.getLogger(__name__)


class PaperExecutionService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        broker: PaperBroker,
        now: Callable[[], datetime],
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._now = now

    async def execute(
        self,
        intent: OrderIntent,
        *,
        portfolio_id: str,
        reservation_microdollars: int,
        expected_contract_hash: str,
        fee_multiplier: Decimal = Decimal(1),
        entry_band: EntryBand | None = None,
    ) -> PaperExecutionResult:
        self._persist_reservation(
            intent,
            portfolio_id=portfolio_id,
            reservation_microdollars=reservation_microdollars,
        )
        persisted = self._load_terminal(intent.id)
        if persisted is not None:
            return persisted
        try:
            result = await self._broker.execute(
                intent,
                expected_contract_hash=expected_contract_hash,
                fee_multiplier=fee_multiplier,
                max_cost_microdollars=reservation_microdollars,
                entry_band=entry_band,
            )
        # BaseException: a supervisor stop cancels this await, and a cancelled dispatch must
        # not strand its reservation.
        except BaseException as exc:
            self._persist_rejection_and_release(
                intent,
                portfolio_id=portfolio_id,
                reservation_microdollars=reservation_microdollars,
                detail=f"paper dispatch failed: {type(exc).__name__}",
            )
            raise
        self._persist_result(
            result,
            portfolio_id=portfolio_id,
            reservation_microdollars=reservation_microdollars,
        )
        return result

    def _load_terminal(self, order_intent_id: str) -> PaperExecutionResult | None:
        with self._session_factory() as session:
            return OrderRepository(session).load_execution(order_intent_id)

    def _persist_reservation(
        self,
        intent: OrderIntent,
        *,
        portfolio_id: str,
        reservation_microdollars: int,
    ) -> None:
        with self._session_factory.begin() as session:
            orders = OrderRepository(session)
            orders.save_intent(intent)
            orders.append_event(
                order_event(intent.id, 1, OrderEventKind.CREATED, intent.created_at)
            )
            ledger = TradingLedgerRepository(session)
            existing_reservation = session.scalar(
                select(func.count())
                .select_from(LedgerPostingRow)
                .where(
                    LedgerPostingRow.reference_type == "order_intent",
                    LedgerPostingRow.reference_id == intent.id,
                    LedgerPostingRow.account == "reserved_cash",
                    LedgerPostingRow.amount_microdollars > 0,
                )
            )
            if int(existing_reservation or 0):
                return
            projection = ledger.rebuild(portfolio_id)
            ledger.append(
                reservation_transaction(
                    portfolio_id=portfolio_id,
                    order_intent_id=intent.id,
                    amount_microdollars=reservation_microdollars,
                    sequence=projection.as_of_sequence + 1,
                    occurred_at=intent.created_at,
                    previous_hash=projection.as_of_transaction_hash,
                )
            )

    def _persist_result(
        self,
        result: PaperExecutionResult,
        *,
        portfolio_id: str,
        reservation_microdollars: int,
    ) -> None:
        spent = sum(fill.principal_microdollars + fill.fee_microdollars for fill in result.fills)
        if spent > reservation_microdollars:
            self._persist_rejection_and_release(
                result.intent,
                portfolio_id=portfolio_id,
                reservation_microdollars=reservation_microdollars,
                detail="simulated fills exceeded approved reservation",
            )
            raise ValueError("simulated fills exceeded approved reservation")
        with self._session_factory.begin() as session:
            orders = OrderRepository(session)
            orders.persist_execution(result)
            ledger = TradingLedgerRepository(session)
            projection = ledger.rebuild(portfolio_id)
            for fill in result.fills:
                transaction = fill_transaction(
                    portfolio_id=portfolio_id,
                    fill=fill,
                    sequence=projection.as_of_sequence + 1,
                    previous_hash=projection.as_of_transaction_hash,
                )
                ledger.append(transaction)
                projection = ledger.rebuild(portfolio_id)
            release = release_transaction(
                portfolio_id=portfolio_id,
                order_intent_id=result.intent.id,
                amount_microdollars=reservation_microdollars - spent,
                sequence=projection.as_of_sequence + 1,
                occurred_at=result.events[-1].occurred_at,
                previous_hash=projection.as_of_transaction_hash,
            )
            if release is not None:
                ledger.append(release)
            PortfolioRepository(session).rebuild_position(
                portfolio_id=portfolio_id,
                mandate_id=result.intent.mandate_id,
                strategy=result.intent.strategy,
                contract_version_id=result.intent.contract_version_id,
                side=result.intent.side,
            )

    def _persist_rejection_and_release(
        self,
        intent: OrderIntent,
        *,
        portfolio_id: str,
        reservation_microdollars: int,
        detail: str,
    ) -> None:
        with self._session_factory.begin() as session:
            orders = OrderRepository(session)
            created = orders.latest_event(intent.id)
            if created is None:
                raise RuntimeError("reserved order is missing its created event")
            orders.append_event(
                order_event(
                    intent.id,
                    created.sequence + 1,
                    OrderEventKind.REJECTED,
                    self._now(),
                    detail=detail,
                    previous_hash=created.event_hash,
                )
            )
            ledger = TradingLedgerRepository(session)
            projection = ledger.rebuild(portfolio_id)
            release = release_transaction(
                portfolio_id=portfolio_id,
                order_intent_id=intent.id,
                amount_microdollars=reservation_microdollars,
                sequence=projection.as_of_sequence + 1,
                occurred_at=self._now(),
                previous_hash=projection.as_of_transaction_hash,
            )
            if release is None:
                raise RuntimeError("positive paper reservation produced no release")
            ledger.append(release)


def reject_interrupted_intent(
    session: Session,
    *,
    order_intent_id: str,
    portfolio_id: str,
    now: datetime,
) -> bool:
    """Reject a paper intent whose dispatch died after its reservation committed.

    Such an intent ends at CREATED with reserved cash and no fills. It is rejected rather than
    re-driven because its quote is stale. Returns whether anything was recovered.
    """
    orders = OrderRepository(session)
    latest = orders.latest_event(order_intent_id)
    if latest is None or latest.kind != OrderEventKind.CREATED.value:
        return False
    orders.append_event(
        order_event(
            order_intent_id,
            latest.sequence + 1,
            OrderEventKind.REJECTED,
            now,
            detail="paper dispatch interrupted before a broker result was recorded",
            previous_hash=latest.event_hash,
        )
    )
    outstanding = int(
        session.scalar(
            select(func.coalesce(func.sum(LedgerPostingRow.amount_microdollars), 0)).where(
                LedgerPostingRow.reference_type == "order_intent",
                LedgerPostingRow.reference_id == order_intent_id,
                LedgerPostingRow.account == LedgerAccount.RESERVED_CASH.value,
            )
        )
        or 0
    )
    if outstanding > 0:
        ledger = TradingLedgerRepository(session)
        projection = ledger.rebuild(portfolio_id)
        release = release_transaction(
            portfolio_id=portfolio_id,
            order_intent_id=order_intent_id,
            amount_microdollars=outstanding,
            sequence=projection.as_of_sequence + 1,
            occurred_at=now,
            previous_hash=projection.as_of_transaction_hash,
        )
        if release is not None:
            ledger.append(release)
    logger.warning(
        "Rejected interrupted paper intent %s and released %d microdollars",
        order_intent_id,
        outstanding,
    )
    return True
