from __future__ import annotations

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.persistence.models import (
    FillRow,
    ForecastJobRow,
    LedgerTransactionRow,
    OrderIntentRow,
    PositionRow,
    SettlementVersionRow,
    ValuationRow,
)
from oracle.trading.schemas import (
    OutcomeSide,
    Position,
    SettlementResult,
    SettlementVersion,
    StrategyId,
    Valuation,
)


class PortfolioRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def rebuild_position(
        self,
        *,
        portfolio_id: str,
        mandate_id: str,
        strategy: StrategyId,
        contract_version_id: str,
        side: OutcomeSide,
    ) -> Position:
        quantity, cost, fees = self._session.execute(
            select(
                func.coalesce(func.sum(FillRow.quantity_units), 0),
                func.coalesce(func.sum(FillRow.principal_microdollars), 0),
                func.coalesce(func.sum(FillRow.fee_microdollars), 0),
            )
            .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
            .where(
                OrderIntentRow.mandate_id == mandate_id,
                OrderIntentRow.strategy == strategy.value,
                OrderIntentRow.contract_version_id == contract_version_id,
                OrderIntentRow.side == side.value,
            )
        ).one()
        settled = self._session.scalar(
            select(func.count())
            .select_from(SettlementVersionRow)
            .where(SettlementVersionRow.contract_version_id == contract_version_id)
        )
        if int(settled or 0):
            quantity = 0
            cost = 0
        ledger_sequence = self._session.scalar(
            select(func.coalesce(func.max(LedgerTransactionRow.sequence), 0)).where(
                LedgerTransactionRow.portfolio_id == portfolio_id
            )
        )
        research_quality = self._session.scalar(
            select(ForecastJobRow.research_quality).where(
                ForecastJobRow.mandate_id == mandate_id,
                ForecastJobRow.contract_version_id == contract_version_id,
            )
        )
        position_digest = sha256_json(
            {
                "portfolio": portfolio_id,
                "contract": contract_version_id,
                "side": side.value,
            }
        )
        position_id = f"position_{position_digest[:32]}"
        existing = self._session.get(PositionRow, position_id)
        values = {
            "portfolio_id": portfolio_id,
            "mandate_id": mandate_id,
            "strategy": strategy.value,
            "contract_version_id": contract_version_id,
            "side": side.value,
            "quantity_units": int(quantity),
            "cost_microdollars": int(cost),
            "fees_microdollars": int(fees),
            "as_of_ledger_sequence": int(ledger_sequence or 0),
            "research_quality": research_quality,
        }
        if existing is None:
            existing = PositionRow(id=position_id, version=1, **values)
            self._session.add(existing)
        elif any(getattr(existing, key) != value for key, value in values.items()):
            for key, value in values.items():
                setattr(existing, key, value)
            existing.version += 1
        self._session.flush()
        return Position(
            id=existing.id,
            portfolio_id=existing.portfolio_id,
            mandate_id=existing.mandate_id,
            strategy=StrategyId(existing.strategy),
            contract_version_id=existing.contract_version_id,
            side=OutcomeSide(existing.side),
            quantity_units=existing.quantity_units,
            cost_microdollars=existing.cost_microdollars,
            fees_microdollars=existing.fees_microdollars,
            as_of_ledger_sequence=existing.as_of_ledger_sequence,
            version=existing.version,
        )

    def save_valuation(self, valuation: Valuation) -> None:
        existing = self._session.get(ValuationRow, valuation.id)
        values = (
            valuation.position_id,
            valuation.valued_at,
            valuation.executable_exit_price_units,
            valuation.exit_fee_microdollars,
            valuation.market_value_microdollars,
            valuation.unrealized_pnl_microdollars,
            valuation.source_snapshot_hash,
        )
        if existing is not None:
            persisted = (
                existing.position_id,
                existing.valued_at,
                existing.executable_exit_price_units,
                existing.exit_fee_microdollars,
                existing.market_value_microdollars,
                existing.unrealized_pnl_microdollars,
                existing.source_snapshot_hash,
            )
            if persisted == values:
                return
            raise ValueError("valuation identity already has different contents")
        self._session.add(
            ValuationRow(
                id=valuation.id,
                position_id=valuation.position_id,
                valued_at=valuation.valued_at,
                executable_exit_price_units=valuation.executable_exit_price_units,
                exit_fee_microdollars=valuation.exit_fee_microdollars,
                market_value_microdollars=valuation.market_value_microdollars,
                unrealized_pnl_microdollars=valuation.unrealized_pnl_microdollars,
                source_snapshot_hash=valuation.source_snapshot_hash,
            )
        )


class SettlementRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save(self, settlement: SettlementVersion) -> None:
        existing = self._session.get(SettlementVersionRow, settlement.id)
        if existing is not None:
            if existing.source_hash == settlement.source_hash:
                return
            raise ValueError("settlement identity already has different contents")
        latest = self._session.execute(
            select(SettlementVersionRow)
            .where(SettlementVersionRow.contract_version_id == settlement.contract_version_id)
            .order_by(SettlementVersionRow.version.desc())
            .limit(1)
        ).scalar_one_or_none()
        if latest is None:
            if settlement.version != 1 or settlement.supersedes_id is not None:
                raise ValueError("initial settlement must be version one without a predecessor")
        elif (
            settlement.version != latest.version + 1
            or settlement.supersedes_id != latest.id
        ):
            raise ValueError("settlement amendment must supersede the latest version")
        expected_payout = {
            SettlementResult.YES: 10_000,
            SettlementResult.NO: 0,
            SettlementResult.VOID: 5_000,
        }.get(settlement.result)
        if expected_payout is not None and settlement.payout_price_units != expected_payout:
            raise ValueError("settlement result and payout are inconsistent")
        self._session.add(
            SettlementVersionRow(
                id=settlement.id,
                contract_version_id=settlement.contract_version_id,
                version=settlement.version,
                result=settlement.result.value,
                payout_price_units=settlement.payout_price_units,
                settled_at=settlement.settled_at,
                observed_at=settlement.observed_at,
                supersedes_id=settlement.supersedes_id,
                source_hash=settlement.source_hash,
            )
        )
