from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.models import ContractVersionRow, PositionRow, ValuationRow
from oracle.persistence.portfolio_repositories import PortfolioRepository
from oracle.persistence.trading_repositories import record_trading_alert
from oracle.trading.portfolio import executable_exit_valuation
from oracle.trading.schemas import AlertSeverity, OutcomeSide, Position, StrategyId, Valuation

logger = logging.getLogger(__name__)


class ValuationMarketClient(Protocol):
    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]:
        raise NotImplementedError


class CampaignValuationService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: ValuationMarketClient,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock

    async def poll(self) -> int:
        """Mark every open position; one unreachable book never blocks the others."""
        with self._session_factory() as session:
            positions = tuple(
                session.execute(
                    select(PositionRow, ContractVersionRow.ticker)
                    .join(
                        ContractVersionRow,
                        ContractVersionRow.id == PositionRow.contract_version_id,
                    )
                    .where(PositionRow.quantity_units > 0)
                ).all()
            )
        books: dict[str, dict[str, JsonValue]] = {}
        recorded = 0
        for row, ticker in positions:
            try:
                book = books.get(ticker)
                if book is None:
                    book = await self._market_client.get_orderbook_payload(ticker, depth=None)
                    books[ticker] = book
                valuation = executable_exit_valuation(
                    _position(row),
                    orderbook_payload=book,
                    valued_at=self._clock(),
                )
                recorded += self._save_if_changed(valuation)
            except Exception as exc:
                logger.exception("valuation poll failed for %s", ticker)
                self._alert(row.id, f"{ticker}: {type(exc).__name__}: {exc}")
        return recorded

    def _save_if_changed(self, valuation: Valuation) -> bool:
        with self._session_factory.begin() as session:
            latest = session.scalars(
                select(ValuationRow)
                .where(ValuationRow.position_id == valuation.position_id)
                .order_by(ValuationRow.valued_at.desc(), ValuationRow.id.desc())
                .limit(1)
            ).first()
            if latest is not None and _same_mark(latest, valuation):
                return False
            PortfolioRepository(session).save_valuation(valuation)
        return True

    def _alert(self, position_id: str, detail: str) -> None:
        now = self._clock()
        try:
            with self._session_factory.begin() as session:
                record_trading_alert(
                    session,
                    code="valuation_poll_failed",
                    severity=AlertSeverity.WARNING,
                    detail=detail,
                    related_type="position",
                    related_id=position_id,
                    dedupe_key=now.date().isoformat(),
                    now=now,
                )
        except Exception:
            logger.exception("could not record valuation alert for %s", position_id)


def _same_mark(latest: ValuationRow, valuation: Valuation) -> bool:
    return (
        latest.source_snapshot_hash == valuation.source_snapshot_hash
        and latest.executable_exit_price_units == valuation.executable_exit_price_units
        and latest.market_value_microdollars == valuation.market_value_microdollars
        and latest.unrealized_pnl_microdollars == valuation.unrealized_pnl_microdollars
    )


def _position(row: PositionRow) -> Position:
    return Position(
        id=row.id,
        portfolio_id=row.portfolio_id,
        mandate_id=row.mandate_id,
        strategy=StrategyId(row.strategy),
        contract_version_id=row.contract_version_id,
        side=OutcomeSide(row.side),
        quantity_units=row.quantity_units,
        cost_microdollars=row.cost_microdollars,
        fees_microdollars=row.fees_microdollars,
        as_of_ledger_sequence=row.as_of_ledger_sequence,
        version=row.version,
    )
