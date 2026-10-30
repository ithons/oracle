from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.time import utc_now
from oracle.oms.resting import self_trade_conflict
from oracle.persistence.models import ContractVersionRow, RiskDecisionRow
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.services.campaign_decisions import (
    CampaignDecision,
    FeeMetadataClient,
    resolve_fee_policy,
)
from oracle.services.paper_execution import PaperExecutionService
from oracle.trading.paper import (
    EntryBand,
    ExchangeStatusClient,
    PaperBroker,
    PaperClock,
    PaperExecutionResult,
    PaperMarketClient,
)
from oracle.trading.schemas import OrderIntent, RiskDisposition, StrategyId, TradingMode


class CampaignPaperMarketClient(
    PaperMarketClient, FeeMetadataClient, ExchangeStatusClient, Protocol
):
    pass


class SystemPaperClock(PaperClock):
    def __init__(self, clock: Callable[[], datetime] = utc_now) -> None:
        self._clock = clock

    def now(self) -> datetime:
        return self._clock()

    async def advance(self, seconds: int) -> None:
        await asyncio.sleep(seconds)


class CampaignPaperExecutor:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: CampaignPaperMarketClient,
        clock: PaperClock | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock or SystemPaperClock()

    async def execute(self, decision: CampaignDecision) -> PaperExecutionResult | None:
        intent = decision.intent
        if intent is None:
            return None
        with self._session_factory() as session:
            contract = session.get(ContractVersionRow, intent.contract_version_id)
            if contract is None:
                raise ValueError("paper intent contract version is missing")
            expected_contract_hash = contract.content_hash
            event_ticker = contract.event_ticker
        # The same resolver priced the decision; fills use the policy current at dispatch.
        fee_policy = await resolve_fee_policy(self._market_client, event_ticker)
        broker = PaperBroker(
            market_client=self._market_client,
            clock=self._clock,
            risk_is_approved=lambda: self._risk_is_approved(decision),
            exchange_status=self._market_client,
            self_trade_check=self._self_trade_conflict,
        )
        service = PaperExecutionService(
            session_factory=self._session_factory,
            broker=broker,
            now=self._clock.now,
        )
        return await service.execute(
            intent,
            portfolio_id=decision.portfolio_id,
            reservation_microdollars=decision.risk.approved_reservation_microdollars,
            expected_contract_hash=expected_contract_hash,
            fee_multiplier=fee_policy.taker_multiplier,
            entry_band=_entry_band(decision),
        )

    def _self_trade_conflict(self, intent: OrderIntent) -> str | None:
        with self._session_factory() as session:
            return self_trade_conflict(
                session,
                ticker=intent.ticker,
                side=intent.side,
                price_units=intent.limit_price_units,
            )

    def _risk_is_approved(self, decision: CampaignDecision) -> bool:
        with self._session_factory() as session:
            row = session.get(RiskDecisionRow, decision.risk.id)
            runtime = TradingRuntimeRepository(session).get_or_create()
            return (
                row is not None
                and row.decision_hash == decision.risk.decision_hash
                and RiskDisposition(row.disposition)
                in {RiskDisposition.APPROVED, RiskDisposition.REDUCED}
                and not runtime.risk_halted
                and not runtime.emergency_stopped
                and runtime.modes.trading_mode is TradingMode.PAPER
            )


def _entry_band(decision: CampaignDecision) -> EntryBand | None:
    rules = decision.rules
    if rules is None:
        return None
    # The favorite band lies inside the entry band, so it alone bounds the baseline's fills.
    intent = decision.intent
    spread = rules.max_entry_spread_units
    if intent is not None and intent.strategy is StrategyId.FAVORITE_BASELINE:
        return EntryBand(rules.favorite_min_price_units, rules.favorite_max_price_units, spread)
    return EntryBand(rules.min_entry_price_units, rules.max_entry_price_units, spread)
