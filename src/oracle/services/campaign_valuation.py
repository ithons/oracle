from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.models import ContractVersionRow, PositionRow
from oracle.persistence.portfolio_repositories import PortfolioRepository
from oracle.services.campaign_decisions import FeeMetadataClient, resolve_fee_policy
from oracle.trading.fees import UnsupportedFeePolicyError
from oracle.trading.portfolio import executable_exit_valuation
from oracle.trading.schemas import OutcomeSide, Position, StrategyId

logger = logging.getLogger(__name__)


class ValuationMarketClient(FeeMetadataClient, Protocol):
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
        with self._session_factory() as session:
            positions = tuple(
                session.execute(
                    select(PositionRow, ContractVersionRow.ticker, ContractVersionRow.event_ticker)
                    .join(
                        ContractVersionRow,
                        ContractVersionRow.id == PositionRow.contract_version_id,
                    )
                    .where(PositionRow.quantity_units > 0)
                ).all()
            )
        books: dict[str, dict[str, JsonValue]] = {}
        multipliers: dict[str, Decimal | None] = {}
        count = 0
        for row, ticker, event_ticker in positions:
            if event_ticker not in multipliers:
                multipliers[event_ticker] = await self._exit_fee_multiplier(event_ticker)
            fee_multiplier = multipliers[event_ticker]
            if fee_multiplier is None:
                continue
            book = books.get(ticker)
            if book is None:
                book = await self._market_client.get_orderbook_payload(ticker, depth=None)
                books[ticker] = book
            valuation = executable_exit_valuation(
                _position(row),
                orderbook_payload=book,
                valued_at=self._clock(),
                fee_multiplier=fee_multiplier,
            )
            with self._session_factory.begin() as session:
                PortfolioRepository(session).save_valuation(valuation)
            count += 1
        return count

    async def _exit_fee_multiplier(self, event_ticker: str) -> Decimal | None:
        try:
            return (await resolve_fee_policy(self._market_client, event_ticker)).taker_multiplier
        except UnsupportedFeePolicyError as exc:
            # Risk falls back to the last executable mark for positions it cannot value.
            logger.warning("Positions on %s cannot be marked: %s", event_ticker, exc)
            return None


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
