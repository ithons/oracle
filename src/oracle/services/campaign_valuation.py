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
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.models import ContractVersionRow, PositionRow, ValuationRow
from oracle.persistence.portfolio_repositories import PortfolioRepository
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    record_trading_alert,
)
from oracle.services.campaign_decisions import (
    FeeMetadataClient,
    _risk_state,
    latest_equity_mark,
    resolve_fee_policy,
)
from oracle.trading.portfolio import executable_exit_valuation
from oracle.trading.schemas import (
    AlertSeverity,
    LedgerAccount,
    OutcomeSide,
    Position,
    StrategyId,
    Valuation,
)
from oracle.venue.kalshi.fees import UnsupportedFeePolicyError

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
        """Mark every open position; one unreachable book never blocks the others."""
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
        recorded = 0
        for row, ticker, event_ticker in positions:
            try:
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
                recorded += self._save_if_changed(valuation)
            except Exception as exc:
                logger.exception("valuation poll failed for %s", ticker)
                detail = f"{ticker}: {type(exc).__name__}: {exc}"
                self._alert("valuation_poll_failed", "position", row.id, detail)
        open_portfolios = {
            (row.mandate_id, row.strategy, row.portfolio_id) for row, _, _ in positions
        }
        self._mark_equity(open_portfolios | self._stale_settled_portfolios(open_portfolios))
        return recorded

    def _stale_settled_portfolios(
        self, open_portfolios: set[tuple[str, str, str]]
    ) -> set[tuple[str, str, str]]:
        """Fully settled portfolios whose latest equity mark no longer matches the ledger.

        Without a fresh mark the high-water mark and fallback count shown beside a
        settled portfolio would freeze at whatever the last open-position mark said.
        """
        stale: set[tuple[str, str, str]] = set()
        with self._session_factory() as session:
            portfolios = set(
                session.execute(
                    select(
                        PositionRow.mandate_id, PositionRow.strategy, PositionRow.portfolio_id
                    ).distinct()
                ).all()
            )
            for mandate_id, strategy, portfolio_id in portfolios:
                key = (str(mandate_id), str(strategy), str(portfolio_id))
                if key in open_portfolios:
                    continue
                mark = latest_equity_mark(session, key[2])
                balances = TradingLedgerRepository(session).rebuild(key[2]).balances_microdollars
                equity = balances[LedgerAccount.CASH] + balances[LedgerAccount.RESERVED_CASH]
                if (
                    mark is None
                    or mark.fallback_marked_positions
                    or mark.equity_microdollars != equity
                ):
                    stale.add(key)
        return stale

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

    def _mark_equity(self, portfolios: set[tuple[str, str, str]]) -> None:
        """Track the drawdown high-water mark between decisions, not only at them."""
        for mandate_id, strategy, portfolio_id in sorted(portfolios):
            try:
                with self._session_factory.begin() as session:
                    mandate = CampaignMandateRepository(session).get(mandate_id)
                    if mandate is None:
                        raise ValueError(f"position mandate {mandate_id!r} is missing")
                    # The risk state is the single definition of marked equity, and
                    # building it appends the equity mark.
                    _risk_state(
                        session,
                        mandate,
                        StrategyId(strategy),
                        portfolio_id,
                        now=self._clock(),
                    )
            except Exception as exc:
                logger.exception("equity mark failed for %s", portfolio_id)
                self._alert(
                    "equity_mark_failed", "portfolio", portfolio_id, f"{type(exc).__name__}: {exc}"
                )

    async def _exit_fee_multiplier(self, event_ticker: str) -> Decimal | None:
        try:
            return (await resolve_fee_policy(self._market_client, event_ticker)).taker_multiplier
        except UnsupportedFeePolicyError as exc:
            # Risk falls back to the last executable mark for positions it cannot value.
            logger.warning("Positions on %s cannot be marked: %s", event_ticker, exc)
            return None

    def _alert(self, code: str, subject_type: str, subject_id: str, detail: str) -> None:
        now = self._clock()
        try:
            with self._session_factory.begin() as session:
                record_trading_alert(
                    session,
                    code=code,
                    severity=AlertSeverity.WARNING,
                    detail=detail,
                    related_type=subject_type,
                    related_id=subject_id,
                    dedupe_key=now.date().isoformat(),
                    now=now,
                )
        except Exception:
            logger.exception("could not record valuation alert for %s", subject_id)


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
