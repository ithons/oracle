from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import func, insert, select, update
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.persistence.models import (
    LedgerPostingRow,
    LedgerTransactionRow,
    PortfolioRiskHaltRow,
    TradingAlertRow,
    TradingRuntimeStateRow,
)
from oracle.trading.schemas import (
    AccountEnvironment,
    AlertSeverity,
    ForecastMode,
    LedgerAccount,
    LedgerTransaction,
    OperatingModes,
    TradingMode,
)


@dataclass(frozen=True, slots=True)
class TradingRuntimeState:
    version: int
    modes: OperatingModes
    risk_halted: bool
    emergency_stopped: bool


@dataclass(frozen=True, slots=True)
class LedgerProjection:
    portfolio_id: str
    as_of_sequence: int
    as_of_transaction_hash: str | None
    balances_microdollars: dict[LedgerAccount, int]

    @property
    def conserved(self) -> bool:
        return sum(self.balances_microdollars.values()) == 0


class TradingLedgerRepository:
    """Append balanced transactions and rebuild balances from immutable postings."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def append(self, transaction: LedgerTransaction) -> None:
        existing = self._session.get(LedgerTransactionRow, transaction.id)
        if existing is not None:
            if existing.transaction_hash == transaction.transaction_hash:
                return
            raise ValueError(
                f"ledger transaction {transaction.id!r} already exists with different contents"
            )

        posting_rows = [
            {
                "transaction_id": transaction.id,
                "posting_index": index,
                "account": posting.account.value,
                "amount_microdollars": posting.amount_microdollars,
                "reference_type": posting.reference_type,
                "reference_id": posting.reference_id,
            }
            for index, posting in enumerate(transaction.postings)
        ]
        transaction_row = {
            "id": transaction.id,
            "portfolio_id": transaction.portfolio_id,
            "sequence": transaction.sequence,
            "occurred_at": transaction.occurred_at,
            "previous_hash": transaction.previous_hash,
            "transaction_hash": transaction.transaction_hash,
        }
        with self._session.begin_nested():
            self._session.execute(insert(LedgerPostingRow), posting_rows)
            self._session.execute(insert(LedgerTransactionRow), transaction_row)

    def rebuild(self, portfolio_id: str) -> LedgerProjection:
        latest = self._session.execute(
            select(LedgerTransactionRow)
            .where(LedgerTransactionRow.portfolio_id == portfolio_id)
            .order_by(LedgerTransactionRow.sequence.desc())
            .limit(1)
        ).scalar_one_or_none()
        rows = self._session.execute(
            select(
                LedgerPostingRow.account,
                func.sum(LedgerPostingRow.amount_microdollars),
            )
            .join(
                LedgerTransactionRow,
                LedgerTransactionRow.id == LedgerPostingRow.transaction_id,
            )
            .where(LedgerTransactionRow.portfolio_id == portfolio_id)
            .group_by(LedgerPostingRow.account)
        ).all()
        balances = dict.fromkeys(LedgerAccount, 0)
        for account, amount in rows:
            balances[LedgerAccount(str(account))] = int(amount)
        projection = LedgerProjection(
            portfolio_id=portfolio_id,
            as_of_sequence=latest.sequence if latest is not None else 0,
            as_of_transaction_hash=(latest.transaction_hash if latest is not None else None),
            balances_microdollars=balances,
        )
        if not projection.conserved:
            raise ValueError("persisted ledger is not balanced")
        return projection


class TradingRuntimeRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def get_or_create(self) -> TradingRuntimeState:
        row = self._session.get(TradingRuntimeStateRow, 1)
        if row is None:
            row = TradingRuntimeStateRow(
                id=1,
                version=1,
                forecast_mode=ForecastMode.DETERMINISTIC.value,
                trading_mode=TradingMode.DISABLED.value,
                account_environment=AccountEnvironment.NONE.value,
                risk_halted=False,
                emergency_stopped=False,
                updated_at=utc_now(),
            )
            self._session.add(row)
            self._session.flush()
        return _runtime_state(row)

    def set_modes(
        self,
        modes: OperatingModes,
        *,
        expected_version: int,
    ) -> TradingRuntimeState:
        if modes.trading_mode is TradingMode.LIVE:
            raise ValueError("live trading requires a separately implemented promotion mandate")
        changed_version = self._session.execute(
            update(TradingRuntimeStateRow)
            .where(
                TradingRuntimeStateRow.id == 1,
                TradingRuntimeStateRow.version == expected_version,
                TradingRuntimeStateRow.emergency_stopped.is_(False),
            )
            .values(
                version=expected_version + 1,
                forecast_mode=modes.forecast_mode.value,
                trading_mode=modes.trading_mode.value,
                account_environment=modes.account_environment.value,
                updated_at=utc_now(),
            )
            .returning(TradingRuntimeStateRow.version)
        ).scalar_one_or_none()
        if changed_version is None:
            raise ValueError("trading runtime version changed or emergency stop is active")
        row = self._session.get(TradingRuntimeStateRow, 1)
        if row is None:
            raise RuntimeError("trading runtime state disappeared after update")
        self._session.refresh(row)
        return _runtime_state(row)

    def emergency_stop(self, *, expected_version: int) -> TradingRuntimeState:
        changed_version = self._session.execute(
            update(TradingRuntimeStateRow)
            .where(
                TradingRuntimeStateRow.id == 1,
                TradingRuntimeStateRow.version == expected_version,
            )
            .values(
                version=expected_version + 1,
                trading_mode=TradingMode.DISABLED.value,
                account_environment=AccountEnvironment.NONE.value,
                risk_halted=True,
                emergency_stopped=True,
                updated_at=utc_now(),
            )
            .returning(TradingRuntimeStateRow.version)
        ).scalar_one_or_none()
        if changed_version is None:
            raise ValueError("trading runtime version changed")
        row = self._session.get(TradingRuntimeStateRow, 1)
        if row is None:
            raise RuntimeError("trading runtime state disappeared after emergency stop")
        self._session.refresh(row)
        return _runtime_state(row)

    def latch_risk_halt(
        self,
        *,
        expected_version: int,
        alert_id: str,
        code: str,
        detail: str,
        related_type: str | None = None,
        related_id: str | None = None,
    ) -> TradingRuntimeState:
        now = utc_now()
        changed_version = self._session.execute(
            update(TradingRuntimeStateRow)
            .where(
                TradingRuntimeStateRow.id == 1,
                TradingRuntimeStateRow.version == expected_version,
            )
            .values(
                version=expected_version + 1,
                risk_halted=True,
                updated_at=now,
            )
            .returning(TradingRuntimeStateRow.version)
        ).scalar_one_or_none()
        if changed_version is None:
            raise ValueError("trading runtime version changed")
        self._session.add(
            TradingAlertRow(
                id=alert_id,
                code=code,
                severity="critical",
                status="open",
                created_at=now,
                detail=detail,
                related_type=related_type,
                related_id=related_id,
                acknowledged_at=None,
                resolved_at=None,
                version=1,
            )
        )
        row = self._session.get(TradingRuntimeStateRow, 1)
        if row is None:
            raise RuntimeError("trading runtime state disappeared after risk halt")
        self._session.refresh(row)
        return _runtime_state(row)


@dataclass(frozen=True, slots=True)
class PortfolioRiskHalt:
    portfolio_id: str
    mandate_id: str
    strategy: str
    halted_at: datetime
    risk_decision_id: str | None
    detail: str


class PortfolioRiskHaltRepository:
    """Durable per-portfolio drawdown halts; an emergency stop stays runtime-wide."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def halt(
        self,
        *,
        portfolio_id: str,
        mandate_id: str,
        strategy: str,
        halted_at: datetime,
        risk_decision_id: str | None,
        detail: str,
    ) -> tuple[PortfolioRiskHalt, bool]:
        """Latch a halt once; return it and whether this call created it."""
        existing = self.get(portfolio_id)
        if existing is not None:
            return existing, False
        row = PortfolioRiskHaltRow(
            portfolio_id=portfolio_id,
            mandate_id=mandate_id,
            strategy=strategy,
            halted_at=halted_at,
            risk_decision_id=risk_decision_id,
            detail=detail,
        )
        self._session.add(row)
        self._session.flush()
        return _halt(row), True

    def get(self, portfolio_id: str) -> PortfolioRiskHalt | None:
        row = self._session.get(PortfolioRiskHaltRow, portfolio_id)
        return None if row is None else _halt(row)

    def for_mandate(self, mandate_id: str) -> dict[str, PortfolioRiskHalt]:
        """Halts of one mandate keyed by strategy."""
        rows = self._session.scalars(
            select(PortfolioRiskHaltRow).where(PortfolioRiskHaltRow.mandate_id == mandate_id)
        )
        return {row.strategy: _halt(row) for row in rows}


def _halt(row: PortfolioRiskHaltRow) -> PortfolioRiskHalt:
    return PortfolioRiskHalt(
        portfolio_id=row.portfolio_id,
        mandate_id=row.mandate_id,
        strategy=row.strategy,
        halted_at=row.halted_at,
        risk_decision_id=row.risk_decision_id,
        detail=row.detail,
    )


def record_trading_alert(
    session: Session,
    *,
    code: str,
    severity: AlertSeverity,
    detail: str,
    related_type: str | None,
    related_id: str | None,
    dedupe_key: str,
    now: datetime,
) -> bool:
    """Append one alert per (code, subject, dedupe key); alerts are immutable history."""
    digest = sha256_json(
        {
            "code": code,
            "related_type": related_type,
            "related_id": related_id,
            "dedupe": dedupe_key,
        }
    )
    alert_id = f"alert_{digest[:32]}"
    if session.get(TradingAlertRow, alert_id) is not None:
        return False
    session.add(
        TradingAlertRow(
            id=alert_id,
            code=code,
            severity=severity.value,
            status="open",
            created_at=now,
            detail=detail,
            related_type=related_type,
            related_id=related_id,
            acknowledged_at=None,
            resolved_at=None,
            version=1,
        )
    )
    session.flush()
    return True


def _runtime_state(row: TradingRuntimeStateRow) -> TradingRuntimeState:
    return TradingRuntimeState(
        version=row.version,
        modes=OperatingModes(
            forecast_mode=ForecastMode(row.forecast_mode),
            trading_mode=TradingMode(row.trading_mode),
            account_environment=AccountEnvironment(row.account_environment),
        ),
        risk_halted=row.risk_halted,
        emergency_stopped=row.emergency_stopped,
    )
