from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol, cast

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.core.units import PRICE_SCALE, parse_price_units
from oracle.persistence.models import (
    ContractVersionRow,
    PositionRow,
    SettlementVersionRow,
    TradingAlertRow,
)
from oracle.persistence.portfolio_repositories import PortfolioRepository, SettlementRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.trading.accounting import settlement_transaction
from oracle.trading.schemas import (
    AlertSeverity,
    OutcomeSide,
    Position,
    SettlementResult,
    SettlementVersion,
    StrategyId,
)
from oracle.venue.kalshi.rest import parse_kalshi_market
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus

logger = logging.getLogger(__name__)

_RESULTS = {
    "yes": SettlementResult.YES,
    "no": SettlementResult.NO,
    "scalar": SettlementResult.SCALAR,
    "void": SettlementResult.VOID,
}
_BINARY_PAYOUTS = {SettlementResult.YES: PRICE_SCALE, SettlementResult.NO: 0}


class SettlementMarketClient(Protocol):
    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]: ...


class SettlementDataError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class SettlementTerms:
    result: SettlementResult
    payout_price_units: int
    settled_at: datetime | None
    source_hash: str


class CampaignSettlementService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: SettlementMarketClient,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock

    async def poll(self) -> int:
        """Book finalized settlements; one bad contract never blocks the others."""
        settled = 0
        for contract_id, (ticker, positions) in self._open_positions().items():
            try:
                if await self._settle_contract(contract_id, ticker, positions):
                    settled += 1
            except Exception as exc:
                logger.exception("settlement poll failed for %s", ticker)
                self._alert(
                    code="settlement_poll_failed",
                    contract_id=contract_id,
                    detail=f"{ticker}: {type(exc).__name__}: {exc}",
                )
        return settled

    def _open_positions(self) -> dict[str, tuple[str, list[Position]]]:
        with self._session_factory() as session:
            rows = session.execute(
                select(PositionRow, ContractVersionRow)
                .join(ContractVersionRow, ContractVersionRow.id == PositionRow.contract_version_id)
                .where(PositionRow.quantity_units > 0)
            ).all()
        grouped: dict[str, tuple[str, list[Position]]] = {}
        for row, contract in rows:
            grouped.setdefault(contract.id, (contract.ticker, []))[1].append(_position(row))
        return grouped

    async def _settle_contract(
        self,
        contract_id: str,
        ticker: str,
        positions: list[Position],
    ) -> bool:
        payload = await self._market_client.get_market_payload(ticker)
        raw = payload.get("market", payload)
        if not isinstance(raw, dict):
            raise SettlementDataError("settlement market payload is malformed")
        market = parse_kalshi_market(cast(dict[str, Any], raw))
        if market.status is MarketStatus.DETERMINED:
            logger.info(
                "observed determined %s result=%s; booking waits for finalized",
                ticker,
                market.result,
            )
            return False
        if market.status is not MarketStatus.FINALIZED:
            return False
        terms = settlement_terms(market)
        observed_at = self._clock()
        # Exchange and local clocks can disagree by seconds; a settlement is
        # never booked as occurring after it was observed.
        settled_at = min(terms.settled_at or observed_at, observed_at)
        with self._session_factory.begin() as session:
            latest = session.scalar(
                select(SettlementVersionRow)
                .where(SettlementVersionRow.contract_version_id == contract_id)
                .order_by(SettlementVersionRow.version.desc())
                .limit(1)
            )
            if latest is not None:
                if latest.source_hash != terms.source_hash:
                    self._record_amendment(session, contract_id, ticker, latest, terms)
                return False
            settlement = _settlement(
                contract_id=contract_id,
                terms=terms,
                settled_at=settled_at,
                observed_at=observed_at,
            )
            SettlementRepository(session).save(settlement)
            _book(session, positions, settlement)
        return True

    def _record_amendment(
        self,
        session: Session,
        contract_id: str,
        ticker: str,
        latest: SettlementVersionRow,
        terms: SettlementTerms,
    ) -> None:
        detail = (
            f"{ticker}: exchange settlement changed from {latest.result}/"
            f"{latest.payout_price_units} to {terms.result.value}/"
            f"{terms.payout_price_units}; manual reconciliation required"
        )
        logger.warning(detail)
        _insert_alert(
            session,
            code="settlement_amended",
            contract_id=contract_id,
            detail=detail,
            severity=AlertSeverity.CRITICAL,
            now=self._clock(),
        )

    def _alert(self, *, code: str, contract_id: str, detail: str) -> None:
        try:
            with self._session_factory.begin() as session:
                _insert_alert(
                    session,
                    code=code,
                    contract_id=contract_id,
                    detail=detail,
                    severity=AlertSeverity.WARNING,
                    now=self._clock(),
                )
        except Exception:
            logger.exception("could not record settlement alert for %s", contract_id)


def settlement_terms(market: KalshiMarket) -> SettlementTerms:
    """Exchange settlement in exact price units, from settlement_value_dollars."""
    result = _RESULTS.get((market.result or "").casefold())
    if result is None:
        raise SettlementDataError(f"finalized market has unsupported result {market.result!r}")
    raw_value = market.raw.get("settlement_value_dollars")
    if isinstance(raw_value, str) and raw_value.strip():
        payout = parse_price_units(raw_value.strip())
    elif result in _BINARY_PAYOUTS:
        payout = _BINARY_PAYOUTS[result]
    else:
        raise SettlementDataError(f"{result.value} settlement has no settlement_value_dollars")
    expected = _BINARY_PAYOUTS.get(result)
    if expected is not None and payout != expected:
        raise SettlementDataError(
            f"{result.value} settlement carries inconsistent value {raw_value!r}"
        )
    source: dict[str, JsonValue] = {
        "ticker": market.ticker,
        "status": market.status.value if market.status is not None else None,
        "result": result.value,
        "payout_price_units": payout,
        "settlement_ts": market.settlement_ts.isoformat() if market.settlement_ts else None,
    }
    return SettlementTerms(
        result=result,
        payout_price_units=payout,
        settled_at=market.settlement_ts,
        source_hash=sha256_json(source),
    )


def _book(session: Session, positions: list[Position], settlement: SettlementVersion) -> None:
    ledger = TradingLedgerRepository(session)
    portfolio_repository = PortfolioRepository(session)
    for position in positions:
        projection = ledger.rebuild(position.portfolio_id)
        transaction = settlement_transaction(
            portfolio_id=position.portfolio_id,
            position=position,
            settlement=settlement,
            sequence=projection.as_of_sequence + 1,
            previous_hash=projection.as_of_transaction_hash,
        )
        if transaction is not None:
            ledger.append(transaction)
        portfolio_repository.rebuild_position(
            portfolio_id=position.portfolio_id,
            mandate_id=position.mandate_id,
            strategy=position.strategy,
            contract_version_id=position.contract_version_id,
            side=position.side,
        )


def _insert_alert(
    session: Session,
    *,
    code: str,
    contract_id: str,
    detail: str,
    severity: AlertSeverity,
    now: datetime,
) -> None:
    digest = sha256_json({"code": code, "contract": contract_id, "detail": detail})
    alert_id = f"alert_{digest[:32]}"
    if session.get(TradingAlertRow, alert_id) is not None:
        return
    session.add(
        TradingAlertRow(
            id=alert_id,
            code=code,
            severity=severity.value,
            status="open",
            created_at=now,
            detail=detail,
            related_type="contract_version",
            related_id=contract_id,
            acknowledged_at=None,
            resolved_at=None,
            version=1,
        )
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


def _settlement(
    *,
    contract_id: str,
    terms: SettlementTerms,
    settled_at: datetime,
    observed_at: datetime,
) -> SettlementVersion:
    digest = sha256_json({"contract": contract_id, "version": 1, "source": terms.source_hash})
    return SettlementVersion(
        id=f"settlement_{digest[:32]}",
        contract_version_id=contract_id,
        version=1,
        result=terms.result,
        payout_price_units=terms.payout_price_units,
        settled_at=settled_at,
        observed_at=observed_at,
        supersedes_id=None,
        source_hash=terms.source_hash,
    )
