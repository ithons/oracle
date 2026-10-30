"""Mandate-scoped paper PnL, shared by the trading API and the operator CLI."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.core.units import PRICE_SCALE
from oracle.persistence.models import (
    AllocationPlanRow,
    CampaignMandateEndingRow,
    CampaignMandateRow,
    FillRow,
    ForecastJobRow,
    OrderIntentRow,
    PositionRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
    RiskDecisionRow,
    SettlementVersionRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import (
    PortfolioRiskHalt,
    PortfolioRiskHaltRepository,
    TradingLedgerRepository,
)
from oracle.services.campaign_decisions import MarkSource, latest_equity_mark, position_mark
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import LedgerAccount, StrategyId

UNKNOWN_RESEARCH_QUALITY = "unknown"


@dataclass(frozen=True, slots=True)
class ProviderCost:
    """Gross is billed list cost; net subtracts promotional credits; outstanding is reserved."""

    gross_microdollars: int
    credit_microdollars: int
    outstanding_microdollars: int
    finalized_jobs: int
    unfinalized_jobs: int
    credit_unknown_jobs: int
    # Finalized gross above what the jobs had reserved; already inside gross.
    overrun_microdollars: int = 0
    overrun_jobs: int = 0

    @property
    def net_microdollars(self) -> int:
        return self.gross_microdollars - self.credit_microdollars

    @property
    def provisional(self) -> bool:
        return self.outstanding_microdollars > 0 or self.unfinalized_jobs > 0


@dataclass(frozen=True, slots=True)
class PositionEconomics:
    position_id: str
    strategy: str
    research_quality: str
    settled: bool
    quantity_units: int
    principal_microdollars: int
    fees_microdollars: int
    payout_microdollars: int | None
    market_value_microdollars: int | None
    executable_exit_price_units: int | None
    # How an open position is valued: its executable exit, else its last executable
    # mark, else its cost. Settled positions carry None.
    mark_source: MarkSource | None = None

    @property
    def fallback_marked(self) -> bool:
        return not self.settled and self.mark_source not in (None, MarkSource.EXECUTABLE)

    @property
    def realized_microdollars(self) -> int:
        if self.payout_microdollars is None:
            return 0
        return self.payout_microdollars - self.principal_microdollars - self.fees_microdollars

    @property
    def unrealized_microdollars(self) -> int:
        if self.settled:
            return 0
        value = self.market_value_microdollars or 0
        return value - self.principal_microdollars - self.fees_microdollars


@dataclass(frozen=True, slots=True)
class QualityBreakdown:
    research_quality: str
    open_positions: int
    settled_positions: int
    realized_microdollars: int
    unrealized_microdollars: int
    fees_microdollars: int


RISK_VIOLATION_LABELS = {
    "active_order_exists": "Already ordered on this market",
    "against_recent_move": "Bought against a recent move the forecast never saw",
    "drawdown_halt": "Drawdown halt",
    "emergency_stop": "Emergency stop",
    "empty_allocation": "No executable depth within the limit",
    "entry_price_band": "Price outside the entry band",
    "exposure_reduced": "Reduced to exposure caps",
    "fees_exceed_edge": "Fees exceed edge",
    "missing_risk_context": "Missing risk context",
    "risk_halted": "Portfolio halted",
    "spread_too_wide": "Book one-sided or spread too wide",
}


def strategy_uses_llm(strategy: str) -> bool:
    try:
        return StrategyId(strategy).uses_llm
    except ValueError:
        # An unknown stored name is charged the shared cost rather than silently excused.
        return True


@dataclass(frozen=True, slots=True)
class EquityMark:
    """The latest risk-engine equity observation; its peak is the drawdown high-water mark."""

    marked_at: datetime
    equity_microdollars: int
    peak_equity_microdollars: int
    drawdown_bps: int
    fallback_marked_positions: int


@dataclass(frozen=True, slots=True)
class StrategyPnl:
    mandate_id: str
    strategy: str
    bankroll_microdollars: int
    funded: bool
    cash_microdollars: int
    reserved_microdollars: int
    open_exposure_microdollars: int
    market_value_microdollars: int
    fees_microdollars: int
    settled_fees_microdollars: int
    gross_realized_microdollars: int
    realized_microdollars: int
    unrealized_microdollars: int
    open_positions: int
    settled_positions: int
    valuation_complete: bool
    provider: ProviderCost
    by_quality: tuple[QualityBreakdown, ...] = field(default=())
    equity_mark: EquityMark | None = None
    risk_violations: tuple[tuple[str, int], ...] = ()
    fallback_marked_positions: int = 0
    risk_halt: PortfolioRiskHalt | None = None

    @property
    def equity_microdollars(self) -> int:
        return self.cash_microdollars + self.reserved_microdollars + self.market_value_microdollars

    @property
    def trading_pnl_microdollars(self) -> int:
        return self.equity_microdollars - self.bankroll_microdollars

    @property
    def uses_llm(self) -> bool:
        """Whether this strategy reads the forecast; the mandate's provider cost is shared."""
        return strategy_uses_llm(self.strategy)

    @property
    def all_in_pnl_microdollars(self) -> int:
        """Trading PnL less the whole shared provider cost, charged to every strategy alike."""
        return self.trading_pnl_microdollars - self.provider.net_microdollars

    @property
    def own_cost_all_in_pnl_microdollars(self) -> int:
        """Trading PnL less only the provider cost this strategy causes: none for the baseline."""
        marginal = self.provider.net_microdollars if self.uses_llm else 0
        return self.trading_pnl_microdollars - marginal

    @property
    def conservative_all_in_pnl_microdollars(self) -> int:
        # Worst case: no credit materializes and every open reservation is spent.
        return (
            self.trading_pnl_microdollars
            - self.provider.gross_microdollars
            - self.provider.outstanding_microdollars
        )

    @property
    def reconciles(self) -> bool:
        return self.trading_pnl_microdollars == (
            self.realized_microdollars + self.unrealized_microdollars
        )

    @property
    def peak_equity_microdollars(self) -> int:
        """The high-water mark: the bankroll, every recorded mark, and equity now."""
        recorded = self.equity_mark.peak_equity_microdollars if self.equity_mark else 0
        return max(self.bankroll_microdollars, recorded, self.equity_microdollars)

    @property
    def drawdown_bps(self) -> int:
        """Drawdown of current equity from the high-water mark.

        Equity values positions with the risk engine's rule, so this matches the
        drawdown the halt is measured on and stays current after the last settlement.
        """
        peak = self.peak_equity_microdollars
        loss = max(0, peak - self.equity_microdollars)
        return min(10_000, loss * 10_000 // peak)

    @property
    def risk_halted(self) -> bool:
        return self.risk_halt is not None

    @property
    def terminal(self) -> bool:
        return (
            self.open_positions == 0
            and self.reserved_microdollars == 0
            and not self.provider.provisional
        )


@dataclass(frozen=True, slots=True)
class MandateSummary:
    id: str
    starts_at: datetime
    expires_at: datetime
    ended_at: datetime | None
    bankroll_microdollars: int
    mandate_hash: str
    strategies: tuple[str, ...]

    def active_at(self, moment: datetime) -> bool:
        if self.ended_at is not None and self.ended_at <= moment:
            return False
        return self.starts_at <= moment < self.expires_at


def mandate_for_reporting(
    session: Session,
    *,
    now: datetime,
    mandate_id: str | None = None,
) -> MandateSummary | None:
    """The named mandate, else the active one, else the most recently started one.

    Reports outlive a mandate's authority: positions keep settling after expiry.
    """
    if mandate_id is not None:
        row = session.get(CampaignMandateRow, mandate_id)
        return None if row is None else _summary(session, row)
    rows = tuple(
        session.scalars(
            select(CampaignMandateRow).order_by(
                CampaignMandateRow.starts_at.desc(), CampaignMandateRow.id.desc()
            )
        )
    )
    summaries = tuple(_summary(session, row) for row in rows)
    active = tuple(summary for summary in summaries if summary.active_at(now))
    if len(active) > 1:
        raise ValueError("multiple campaign mandates are active")
    if active:
        return active[0]
    started = tuple(summary for summary in summaries if summary.starts_at <= now)
    return started[0] if started else (summaries[0] if summaries else None)


def mandate_pnl(session: Session, mandate: MandateSummary) -> tuple[StrategyPnl, ...]:
    provider = provider_cost(session, mandate.id)
    positions = position_economics(session, mandate.id)
    return tuple(
        _strategy_pnl(
            session,
            mandate,
            strategy,
            provider,
            tuple(item for item in positions if item.strategy == strategy),
        )
        for strategy in mandate.strategies
    )


def provider_cost(session: Session, mandate_id: str) -> ProviderCost:
    reservation = ProviderBudgetReservationRow
    finalization = ProviderBudgetFinalizationRow
    rows = session.execute(
        select(
            reservation.cost_microdollars,
            finalization.reservation_id,
            finalization.cost_microdollars,
            finalization.credit_microdollars,
        )
        .outerjoin(finalization, finalization.reservation_id == reservation.id)
        .where(reservation.mandate_id == mandate_id)
    ).all()
    gross = credit = outstanding = finalized = unfinalized = unknown = 0
    overrun = overrun_jobs = 0
    for reserved_cost, finalized_id, final_cost, final_credit in rows:
        if finalized_id is None:
            outstanding += int(reserved_cost)
            unfinalized += 1
            continue
        finalized += 1
        gross += int(final_cost)
        if int(final_cost) > int(reserved_cost):
            overrun += int(final_cost) - int(reserved_cost)
            overrun_jobs += 1
        if final_credit is None:
            unknown += 1
        else:
            credit += int(final_credit)
    return ProviderCost(
        gross_microdollars=gross,
        credit_microdollars=credit,
        outstanding_microdollars=outstanding,
        finalized_jobs=finalized,
        unfinalized_jobs=unfinalized,
        credit_unknown_jobs=unknown,
        overrun_microdollars=overrun,
        overrun_jobs=overrun_jobs,
    )


def position_economics(session: Session, mandate_id: str) -> tuple[PositionEconomics, ...]:
    positions = tuple(
        session.scalars(
            select(PositionRow)
            .where(PositionRow.mandate_id == mandate_id)
            .order_by(PositionRow.strategy, PositionRow.id)
        )
    )
    if not positions:
        return ()
    fills = _fill_totals(session, mandate_id)
    payouts = _first_settlement_prices(session, [row.contract_version_id for row in positions])
    valuations = latest_valuations(session, [row.id for row in positions])
    qualities = _job_qualities(session, mandate_id)
    economics: list[PositionEconomics] = []
    for row in positions:
        quantity, principal, fees = fills.get(
            (row.strategy, row.contract_version_id, row.side), (0, 0, 0)
        )
        payout_price = payouts.get(row.contract_version_id)
        settled = payout_price is not None
        valuation = valuations.get(row.id)
        mark = position_mark(session, row) if not settled and row.quantity_units > 0 else None
        economics.append(
            PositionEconomics(
                position_id=row.id,
                strategy=row.strategy,
                research_quality=(
                    row.research_quality
                    or qualities.get(row.contract_version_id)
                    or UNKNOWN_RESEARCH_QUALITY
                ),
                settled=settled,
                quantity_units=quantity,
                principal_microdollars=principal,
                fees_microdollars=fees,
                payout_microdollars=(
                    None if payout_price is None else _side_price(row.side, payout_price) * quantity
                ),
                market_value_microdollars=mark.value_microdollars if mark is not None else None,
                executable_exit_price_units=(
                    valuation.executable_exit_price_units if valuation is not None else None
                ),
                mark_source=mark.source if mark is not None else None,
            )
        )
    return tuple(economics)


def latest_valuations(session: Session, position_ids: list[str]) -> dict[str, ValuationRow]:
    if not position_ids:
        return {}
    rows = session.scalars(
        select(ValuationRow)
        .where(ValuationRow.position_id.in_(position_ids))
        .order_by(ValuationRow.position_id, ValuationRow.valued_at.desc(), ValuationRow.id.desc())
    )
    latest: dict[str, ValuationRow] = {}
    for valuation in rows:
        latest.setdefault(valuation.position_id, valuation)
    return latest


def _strategy_pnl(
    session: Session,
    mandate: MandateSummary,
    strategy: str,
    provider: ProviderCost,
    positions: tuple[PositionEconomics, ...],
) -> StrategyPnl:
    portfolio_id = campaign_portfolio_id(mandate.id, strategy)
    projection = TradingLedgerRepository(session).rebuild(portfolio_id)
    mark = latest_equity_mark(session, portfolio_id)
    balances = projection.balances_microdollars
    funded = projection.as_of_sequence > 0
    # An unfunded portfolio has not drawn its bankroll yet; its cash is the bankroll.
    cash = balances[LedgerAccount.CASH] if funded else mandate.bankroll_microdollars
    open_positions = tuple(item for item in positions if not item.settled and item.quantity_units)
    settled_positions = tuple(item for item in positions if item.settled)
    gross_realized = -balances[LedgerAccount.SETTLEMENT] - balances[LedgerAccount.PNL_CORRECTION]
    settled_fees = sum(item.fees_microdollars for item in settled_positions)
    return StrategyPnl(
        mandate_id=mandate.id,
        strategy=strategy,
        bankroll_microdollars=mandate.bankroll_microdollars,
        funded=funded,
        cash_microdollars=cash,
        reserved_microdollars=balances[LedgerAccount.RESERVED_CASH],
        open_exposure_microdollars=sum(
            item.principal_microdollars + item.fees_microdollars for item in open_positions
        ),
        market_value_microdollars=sum(
            item.market_value_microdollars or 0 for item in open_positions
        ),
        fees_microdollars=balances[LedgerAccount.FEES],
        settled_fees_microdollars=settled_fees,
        gross_realized_microdollars=gross_realized,
        realized_microdollars=gross_realized - settled_fees,
        unrealized_microdollars=sum(item.unrealized_microdollars for item in open_positions),
        open_positions=len(open_positions),
        settled_positions=len(settled_positions),
        valuation_complete=not any(item.fallback_marked for item in open_positions),
        fallback_marked_positions=sum(item.fallback_marked for item in open_positions),
        risk_halt=PortfolioRiskHaltRepository(session).get(portfolio_id),
        provider=provider,
        by_quality=_by_quality(positions),
        equity_mark=(
            None
            if mark is None
            else EquityMark(
                marked_at=mark.marked_at,
                equity_microdollars=mark.equity_microdollars,
                peak_equity_microdollars=mark.peak_equity_microdollars,
                drawdown_bps=mark.drawdown_bps,
                fallback_marked_positions=mark.fallback_marked_positions,
            )
        ),
        risk_violations=risk_violation_counts(session, mandate.id, strategy),
    )


def risk_violation_counts(
    session: Session, mandate_id: str, strategy: str
) -> tuple[tuple[str, int], ...]:
    """How often each risk rule cut or blocked this strategy's allocations."""
    counts: dict[str, int] = {}
    for payload in session.scalars(
        select(RiskDecisionRow.payload)
        .join(AllocationPlanRow, AllocationPlanRow.id == RiskDecisionRow.allocation_plan_id)
        .where(AllocationPlanRow.mandate_id == mandate_id, AllocationPlanRow.strategy == strategy)
    ):
        violations = payload.get("violations") if isinstance(payload, dict) else None
        for violation in violations if isinstance(violations, list) else ():
            code = violation.get("code") if isinstance(violation, dict) else None
            if isinstance(code, str):
                counts[code] = counts.get(code, 0) + 1
    return tuple(sorted(counts.items()))


def _by_quality(positions: tuple[PositionEconomics, ...]) -> tuple[QualityBreakdown, ...]:
    breakdowns: list[QualityBreakdown] = []
    for quality in sorted({item.research_quality for item in positions}):
        group = tuple(item for item in positions if item.research_quality == quality)
        breakdowns.append(
            QualityBreakdown(
                research_quality=quality,
                open_positions=sum(not item.settled and item.quantity_units > 0 for item in group),
                settled_positions=sum(item.settled for item in group),
                realized_microdollars=sum(item.realized_microdollars for item in group),
                unrealized_microdollars=sum(item.unrealized_microdollars for item in group),
                fees_microdollars=sum(item.fees_microdollars for item in group),
            )
        )
    return tuple(breakdowns)


def _summary(session: Session, row: CampaignMandateRow) -> MandateSummary:
    ending = session.get(CampaignMandateEndingRow, row.id)
    raw = row.payload.get("strategies")
    values = raw if isinstance(raw, list) else []
    strategies = tuple(value for value in values if isinstance(value, str))
    return MandateSummary(
        id=row.id,
        starts_at=row.starts_at,
        expires_at=row.expires_at,
        ended_at=ending.ended_at if ending is not None else None,
        bankroll_microdollars=row.bankroll_microdollars,
        mandate_hash=row.mandate_hash,
        strategies=strategies,
    )


_FillKey = tuple[str, str, str]


def _fill_totals(session: Session, mandate_id: str) -> dict[_FillKey, tuple[int, int, int]]:
    rows = session.execute(
        select(
            OrderIntentRow.strategy,
            OrderIntentRow.contract_version_id,
            OrderIntentRow.side,
            func.coalesce(func.sum(FillRow.quantity_units), 0),
            func.coalesce(func.sum(FillRow.principal_microdollars), 0),
            func.coalesce(func.sum(FillRow.fee_microdollars), 0),
        )
        .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
        .where(OrderIntentRow.mandate_id == mandate_id)
        .group_by(
            OrderIntentRow.strategy,
            OrderIntentRow.contract_version_id,
            OrderIntentRow.side,
        )
    ).all()
    return {
        (str(strategy), str(contract), str(side)): (int(quantity), int(principal), int(fees))
        for strategy, contract, side, quantity, principal, fees in rows
    }


def _first_settlement_prices(session: Session, contract_ids: list[str]) -> dict[str, int]:
    rows = session.execute(
        select(
            SettlementVersionRow.contract_version_id, SettlementVersionRow.payout_price_units
        ).where(
            SettlementVersionRow.contract_version_id.in_(contract_ids),
            SettlementVersionRow.version == 1,
        )
    ).all()
    return {str(contract): int(price) for contract, price in rows}


def _job_qualities(session: Session, mandate_id: str) -> dict[str, str]:
    rows = session.execute(
        select(ForecastJobRow.contract_version_id, ForecastJobRow.research_quality).where(
            ForecastJobRow.mandate_id == mandate_id,
            ForecastJobRow.research_quality.is_not(None),
        )
    ).all()
    return {str(contract): str(quality) for contract, quality in rows}


def _side_price(side: str, yes_payout_units: int) -> int:
    return yes_payout_units if side == "yes" else PRICE_SCALE - yes_payout_units
