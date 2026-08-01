from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import (
    AllocationPlanRow,
    AlphaSignalRow,
    ContractVersionRow,
    OrderIntentRow,
    PositionRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.trading.accounting import opening_balance_transaction
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.fees import incremental_taker_fees_microdollars
from oracle.trading.paper import exact_orderbook
from oracle.trading.risk import (
    PortfolioRiskState,
    RiskLineContext,
    evaluate_risk,
)
from oracle.trading.schemas import (
    AllocationPlan,
    AlphaSignal,
    BrokerId,
    CampaignMandate,
    LedgerAccount,
    OrderIntent,
    OutcomeSide,
    RiskDecision,
    RiskDisposition,
    StrategyId,
    TradingMode,
    hash_model,
)


class DecisionMarketClient(Protocol):
    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]: ...


@dataclass(frozen=True, slots=True)
class CampaignDecision:
    plan: AllocationPlan
    risk: RiskDecision
    intent: OrderIntent | None
    portfolio_id: str


class CampaignDecisionService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: DecisionMarketClient,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client

    async def decide(
        self,
        *,
        mandate: CampaignMandate,
        signal_id: str,
    ) -> CampaignDecision | None:
        with self._session_factory.begin() as session:
            signal = _load_signal(session, signal_id)
            if signal.mandate_id != mandate.id:
                raise ValueError("signal belongs to a different campaign mandate")
            if _signal_already_ordered(session, signal.id):
                return None
            contract = session.get(ContractVersionRow, signal.contract_version_id)
            if contract is None:
                raise ValueError("signal contract version is missing")
            portfolio_id = _portfolio_id(mandate.id, signal.strategy)
            _ensure_opening_balance(session, mandate, portfolio_id)
            state = _risk_state(session, mandate, signal.strategy, portfolio_id)
            context = RiskLineContext(
                signal_id=signal.id,
                ticker=contract.ticker,
                event_id=contract.event_ticker,
                category=contract.category,
                active_order=_has_active_order(
                    session, mandate.id, signal.strategy, contract.ticker
                ),
            )
        orderbook = await self._market_client.get_orderbook_payload(contract.ticker, depth=None)
        blocks = _blocks(signal, context, orderbook)
        capacity = _capacity(mandate, state, context)
        plan = allocate_blocks(
            mandate_id=mandate.id,
            strategy=signal.strategy,
            blocks=blocks,
            capacity=capacity,
            created_at=signal.created_at,
        )
        risk = evaluate_risk(
            plan,
            contexts={signal.id: context},
            state=state,
            caps=mandate.risk_caps,
            decided_at=signal.created_at,
        )
        intent = _intent(mandate, signal, contract.ticker, plan, risk)
        with self._session_factory.begin() as session:
            repository = TradingDecisionRepository(session)
            repository.save_allocation(plan)
            repository.save_risk_decision(risk)
            if any(violation.code == "drawdown_halt" for violation in risk.violations):
                runtime_repository = TradingRuntimeRepository(session)
                runtime = runtime_repository.get_or_create()
                if not runtime.risk_halted:
                    runtime_repository.latch_risk_halt(
                        expected_version=runtime.version,
                        alert_id=f"alert_{sha256_json({'risk': risk.id})[:32]}",
                        code="drawdown_halt",
                        detail="portfolio drawdown reached the immutable campaign limit",
                        related_type="risk_decision",
                        related_id=risk.id,
                    )
        return CampaignDecision(plan, risk, intent, portfolio_id)


def _load_signal(session: Session, signal_id: str) -> AlphaSignal:
    row = session.get(AlphaSignalRow, signal_id)
    if row is None:
        raise ValueError(f"unknown alpha signal {signal_id!r}")
    return AlphaSignal.model_validate(row.payload)


def _portfolio_id(mandate_id: str, strategy: StrategyId) -> str:
    return f"portfolio_{mandate_id}_{strategy.value}"


def _ensure_opening_balance(
    session: Session, mandate: CampaignMandate, portfolio_id: str
) -> None:
    ledger = TradingLedgerRepository(session)
    projection = ledger.rebuild(portfolio_id)
    if projection.as_of_sequence:
        return
    ledger.append(
        opening_balance_transaction(
            portfolio_id=portfolio_id,
            mandate_id=mandate.id,
            bankroll_microdollars=mandate.bankroll_microdollars,
            occurred_at=mandate.starts_at,
        )
    )


def _risk_state(
    session: Session,
    mandate: CampaignMandate,
    strategy: StrategyId,
    portfolio_id: str,
) -> PortfolioRiskState:
    projection = TradingLedgerRepository(session).rebuild(portfolio_id)
    runtime = TradingRuntimeRepository(session).get_or_create()
    positions = tuple(
        session.execute(
            select(PositionRow, ContractVersionRow)
            .join(ContractVersionRow, ContractVersionRow.id == PositionRow.contract_version_id)
            .where(
                PositionRow.portfolio_id == portfolio_id,
                PositionRow.quantity_units > 0,
            )
        ).all()
    )
    market: dict[str, int] = {}
    event: dict[str, int] = {}
    category: dict[str, int] = {}
    marked_value = 0
    for position, contract in positions:
        exposure = position.cost_microdollars + position.fees_microdollars
        market[contract.ticker] = market.get(contract.ticker, 0) + exposure
        event[contract.event_ticker] = event.get(contract.event_ticker, 0) + exposure
        category[contract.category] = category.get(contract.category, 0) + exposure
        latest_valuation = session.execute(
            select(ValuationRow)
            .where(ValuationRow.position_id == position.id)
            .order_by(ValuationRow.valued_at.desc(), ValuationRow.id.desc())
            .limit(1)
        ).scalar_one_or_none()
        marked_value += (
            latest_valuation.market_value_microdollars
            if latest_valuation is not None
            else 0
        )
    balances = projection.balances_microdollars
    equity = (
        balances.get(LedgerAccount.CASH, 0)
        + balances.get(LedgerAccount.RESERVED_CASH, 0)
        + marked_value
    )
    return PortfolioRiskState(
        version=runtime.version,
        bankroll_microdollars=mandate.bankroll_microdollars,
        available_cash_microdollars=balances.get(LedgerAccount.CASH, 0),
        peak_equity_microdollars=mandate.bankroll_microdollars,
        equity_microdollars=equity,
        total_open_exposure_microdollars=sum(market.values()),
        market_exposure_microdollars=market,
        event_exposure_microdollars=event,
        category_exposure_microdollars=category,
        risk_halted=runtime.risk_halted,
        emergency_stopped=runtime.emergency_stopped
        or runtime.modes.trading_mode is not TradingMode.PAPER,
    )


def _capacity(
    mandate: CampaignMandate,
    state: PortfolioRiskState,
    context: RiskLineContext,
) -> AllocationCapacity:
    bankroll = mandate.bankroll_microdollars
    caps = mandate.risk_caps
    market_cap = bankroll * caps.max_market_exposure_bps // 10_000
    event_cap = bankroll * caps.max_event_exposure_bps // 10_000
    category_cap = bankroll * caps.max_category_exposure_bps // 10_000
    total_cap = bankroll * caps.max_total_open_exposure_bps // 10_000
    return AllocationCapacity(
        available_cash_microdollars=max(0, state.available_cash_microdollars),
        market_limits={
            context.ticker: max(
                0, market_cap - state.market_exposure_microdollars.get(context.ticker, 0)
            )
        },
        event_limits={
            context.event_id: max(
                0, event_cap - state.event_exposure_microdollars.get(context.event_id, 0)
            )
        },
        category_limits={
            context.category: max(
                0, category_cap - state.category_exposure_microdollars.get(context.category, 0)
            )
        },
        total_limit_microdollars=max(0, total_cap - state.total_open_exposure_microdollars),
    )


def _blocks(
    signal: AlphaSignal,
    context: RiskLineContext,
    orderbook: dict[str, JsonValue],
) -> tuple[MarginalBlock, ...]:
    yes_bids, no_bids = exact_orderbook(orderbook)
    opposing = no_bids if signal.side is OutcomeSide.YES else yes_bids
    point = (
        signal.probability_bps
        if signal.side is OutcomeSide.YES
        else 10_000 - signal.probability_bps
    )
    conservative = (
        signal.interval_lower_bps
        if signal.side is OutcomeSide.YES
        else 10_000 - signal.interval_upper_bps
    )
    blocks: list[MarginalBlock] = []
    for bid, quantity in sorted(opposing, reverse=True):
        offer = 10_000 - bid
        if offer > signal.limit_price_units:
            continue
        level_fee = incremental_taker_fees_microdollars(
            ((offer, quantity),),
            fee_multiplier=Decimal(1),
        )[0]
        fee_per_unit = (level_fee + quantity - 1) // quantity
        blocks.append(
            MarginalBlock(
                signal_id=signal.id,
                market_id=context.ticker,
                event_id=context.event_id,
                category=context.category,
                quantity_units=quantity,
                price_units=offer,
                point_probability_bps=point,
                conservative_probability_bps=conservative,
                fee_microdollars_per_unit=fee_per_unit,
            )
        )
    return tuple(blocks)


def _intent(
    mandate: CampaignMandate,
    signal: AlphaSignal,
    ticker: str,
    plan: AllocationPlan,
    risk: RiskDecision,
) -> OrderIntent | None:
    if risk.disposition is RiskDisposition.REJECTED or risk.approved_quantity_units == 0:
        return None
    digest = sha256_json({"mandate": mandate.id, "signal": signal.id})
    draft = OrderIntent.model_construct(
        id=f"intent_{digest[:32]}",
        client_order_id=f"oracle-{digest[:32]}",
        mandate_id=mandate.id,
        strategy=signal.strategy,
        allocation_plan_id=plan.id,
        risk_decision_id=risk.id,
        contract_version_id=signal.contract_version_id,
        ticker=ticker,
        side=signal.side,
        quantity_units=risk.approved_quantity_units,
        limit_price_units=signal.limit_price_units,
        broker=BrokerId.PAPER,
        created_at=risk.decided_at,
        mandate_hash=mandate.mandate_hash,
        intent_hash="0" * 64,
    )
    return OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )


def _signal_already_ordered(session: Session, signal_id: str) -> bool:
    plans = session.execute(select(AllocationPlanRow)).scalars()
    plan_ids = {
        plan.id
        for plan in plans
        if any(
            isinstance(line, Mapping) and line.get("signal_id") == signal_id
            for line in _lines(plan.payload)
        )
    }
    if not plan_ids:
        return False
    return (
        session.scalar(
            select(OrderIntentRow.id).where(OrderIntentRow.allocation_plan_id.in_(plan_ids))
        )
        is not None
    )


def _lines(payload: Mapping[str, object]) -> tuple[object, ...]:
    value = payload.get("lines")
    return tuple(value) if isinstance(value, list) else ()


def _has_active_order(
    session: Session, mandate_id: str, strategy: StrategyId, ticker: str
) -> bool:
    return (
        session.scalar(
            select(OrderIntentRow.id).where(
                OrderIntentRow.mandate_id == mandate_id,
                OrderIntentRow.strategy == strategy.value,
                OrderIntentRow.ticker == ticker,
            )
        )
        is not None
    )
