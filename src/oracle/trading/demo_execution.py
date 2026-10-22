from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.order_repositories import OrderRepository
from oracle.trading.kalshi_demo import (
    DemoSubmission,
    KalshiDemoBroker,
    OrderLookupStatus,
    SubmissionUnknownError,
)
from oracle.trading.paper import order_event
from oracle.trading.schemas import OrderEventKind, OrderIntent


class DemoExecutionService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        broker: KalshiDemoBroker,
        now: Callable[[], datetime],
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._now = now

    async def submit(self, intent: OrderIntent) -> DemoSubmission:
        with self._session_factory.begin() as session:
            repository = OrderRepository(session)
            repository.save_intent(intent)
            created = order_event(intent.id, 1, OrderEventKind.CREATED, intent.created_at)
            repository.append_event(created)
            submitted = order_event(
                intent.id,
                2,
                OrderEventKind.SUBMITTED,
                self._now(),
                detail="kalshi_demo_ioc_submission",
                previous_hash=created.event_hash,
            )
            repository.append_event(submitted)

        try:
            result = await self._broker.submit_ioc(intent)
        except SubmissionUnknownError:
            with self._session_factory.begin() as session:
                repository = OrderRepository(session)
                prior = repository.latest_event(intent.id)
                if prior is None:
                    raise RuntimeError(
                        "persisted demo submission has no lifecycle event"
                    ) from None
                repository.append_event(
                    order_event(
                        intent.id,
                        prior.sequence + 1,
                        OrderEventKind.SUBMISSION_UNKNOWN,
                        self._now(),
                        detail="reconcile_by_client_order_id",
                        previous_hash=prior.event_hash,
                    )
                )
            raise

        with self._session_factory.begin() as session:
            repository = OrderRepository(session)
            prior = repository.latest_event(intent.id)
            if prior is None:
                raise RuntimeError("persisted demo submission has no lifecycle event")
            repository.append_event(
                order_event(
                    intent.id,
                    prior.sequence + 1,
                    OrderEventKind.ACKNOWLEDGED,
                    self._now(),
                    broker_order_id=result.order_id,
                    detail=(
                        f"fill_count={result.fill_count} remaining_count={result.remaining_count}"
                    ),
                    previous_hash=prior.event_hash,
                )
            )
        return result

    async def reconcile_unknown(self, intent: OrderIntent) -> dict[str, object] | None:
        """Acknowledge a found order.

        None leaves the intent submission_unknown; it never means the order is safe to resubmit.
        """
        lookup = await self._broker.reconcile_client_order(
            intent.client_order_id, ticker=intent.ticker
        )
        order = lookup.order
        if lookup.status is not OrderLookupStatus.FOUND or order is None:
            return None
        broker_order_id = order.get("order_id")
        if not isinstance(broker_order_id, str) or not broker_order_id:
            raise ValueError("reconciled Kalshi order is missing order_id")
        with self._session_factory.begin() as session:
            repository = OrderRepository(session)
            prior = repository.latest_event(intent.id)
            if prior is None or prior.kind != OrderEventKind.SUBMISSION_UNKNOWN.value:
                raise ValueError("only submission_unknown intents may be reconciled")
            repository.append_event(
                order_event(
                    intent.id,
                    prior.sequence + 1,
                    OrderEventKind.ACKNOWLEDGED,
                    self._now(),
                    broker_order_id=broker_order_id,
                    detail="reconciled_by_client_order_id",
                    previous_hash=prior.event_hash,
                )
            )
        return dict(order)
