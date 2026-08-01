from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Protocol, cast

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import parse_kalshi_market
from oracle.persistence.models import ContractVersionRow, PositionRow, SettlementVersionRow
from oracle.persistence.portfolio_repositories import PortfolioRepository, SettlementRepository
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.trading.accounting import settlement_transaction
from oracle.trading.schemas import (
    OutcomeSide,
    Position,
    SettlementResult,
    SettlementVersion,
    StrategyId,
)


class SettlementMarketClient(Protocol):
    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]: ...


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
        with self._session_factory() as session:
            open_positions = tuple(
                session.execute(
                    select(PositionRow, ContractVersionRow)
                    .join(
                        ContractVersionRow,
                        ContractVersionRow.id == PositionRow.contract_version_id,
                    )
                    .where(PositionRow.quantity_units > 0)
                ).all()
            )
        settled = 0
        by_contract: dict[str, list[Position]] = {}
        contracts: dict[str, ContractVersionRow] = {}
        for row, contract in open_positions:
            by_contract.setdefault(contract.id, []).append(_position(row))
            contracts[contract.id] = contract
        for contract_id, positions in by_contract.items():
            contract = contracts[contract_id]
            payload = await self._market_client.get_market_payload(contract.ticker)
            raw = payload.get("market", payload)
            if not isinstance(raw, dict):
                raise ValueError("settlement market payload is malformed")
            market = parse_kalshi_market(raw)
            result = _settlement_result(market.result)
            if result is None:
                continue
            observed_at = self._clock()
            settled_at = market.settlement_ts or observed_at
            if settled_at > observed_at:
                raise ValueError("exchange settlement timestamp is in the future")
            source_hash = sha256_json(cast(JsonValue, payload))
            settlement = _settlement(
                contract_id=contract_id,
                result=result,
                settled_at=settled_at,
                observed_at=observed_at,
                source_hash=source_hash,
            )
            with self._session_factory.begin() as session:
                existing = session.scalar(
                    select(SettlementVersionRow)
                    .where(SettlementVersionRow.contract_version_id == contract_id)
                    .order_by(SettlementVersionRow.version.desc())
                    .limit(1)
                )
                if existing is not None:
                    if existing.source_hash == source_hash:
                        continue
                    raise ValueError("settlement amendment requires explicit reconciliation")
                SettlementRepository(session).save(settlement)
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
            settled += 1
        return settled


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


def _settlement_result(value: str | None) -> SettlementResult | None:
    if value is None:
        return None
    normalized = value.casefold()
    return {
        "yes": SettlementResult.YES,
        "no": SettlementResult.NO,
        "void": SettlementResult.VOID,
    }.get(normalized)


def _settlement(
    *,
    contract_id: str,
    result: SettlementResult,
    settled_at: datetime,
    observed_at: datetime,
    source_hash: str,
) -> SettlementVersion:
    payout = {
        SettlementResult.YES: 10_000,
        SettlementResult.NO: 0,
        SettlementResult.VOID: 5_000,
    }[result]
    digest = sha256_json({"contract": contract_id, "version": 1, "source": source_hash})
    return SettlementVersion(
        id=f"settlement_{digest[:32]}",
        contract_version_id=contract_id,
        version=1,
        result=result,
        payout_price_units=payout,
        settled_at=settled_at,
        observed_at=observed_at,
        supersedes_id=None,
        source_hash=source_hash,
    )
