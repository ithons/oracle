from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import (
    AllocationPlanRow,
    AlphaSignalRow,
    ContractVersionRow,
    DecisionRecentMoveRow,
    ForecastTriageRow,
    MarketRevealRow,
    OrderEventRow,
    OrderIntentRow,
    PortfolioEquityMarkRow,
    PositionRow,
    PositionRuleRiskRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import (
    PortfolioRiskHaltRepository,
    TradingLedgerRepository,
    TradingRuntimeRepository,
    record_trading_alert,
)
from oracle.services.paper_execution import reject_interrupted_intent
from oracle.trading.accounting import opening_balance_transaction
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.paper import exact_orderbook
from oracle.trading.recent_moves import (
    LONGEST_MOVE_HORIZON,
    MOVE_CANDLE_MINUTES,
    RecentMoves,
    measure_recent_moves,
)
from oracle.trading.risk import (
    PortfolioRiskState,
    RiskLineContext,
    evaluate_risk,
)
from oracle.trading.schemas import (
    AlertSeverity,
    AllocationPlan,
    AlphaSignal,
    BrokerId,
    CampaignMandate,
    LedgerAccount,
    OrderEventKind,
    OrderIntent,
    OutcomeSide,
    RiskCaps,
    RiskDecision,
    RiskDisposition,
    StrategyId,
    StrategyRules,
    TradingMode,
    hash_model,
)
from oracle.venue.kalshi.candles import parse_candles
from oracle.venue.kalshi.fees import (
    FeePolicy,
    UnsupportedFeePolicyError,
    fee_policy_from_metadata,
    taker_trade_fee_per_unit_microdollars,
)
from oracle.venue.kalshi.rest import KalshiClientError

logger = logging.getLogger(__name__)


class FeeMetadataClient(Protocol):
    async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]: ...

    async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]: ...


class DecisionMarketClient(FeeMetadataClient, Protocol):
    async def get_orderbook_payload(
        self, ticker: str, *, depth: int | None = None
    ) -> dict[str, JsonValue]: ...

    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]: ...


async def resolve_fee_policy(client: FeeMetadataClient, event_ticker: str) -> FeePolicy:
    """Current fee policy for an event's markets: event override, then series, then general."""
    event = await client.get_event_metadata(event_ticker)
    series_ticker = event.get("series_ticker")
    if not isinstance(series_ticker, str) or not series_ticker:
        return fee_policy_from_metadata(event, None)
    try:
        series = await client.get_series_metadata(series_ticker)
    except KalshiClientError as exc:
        if exc.status_code != 404:
            raise
        logger.warning("Kalshi series %s is missing; using the general fee schedule", series_ticker)
        return fee_policy_from_metadata(event, None)
    return fee_policy_from_metadata(event, series)


@dataclass(frozen=True, slots=True)
class CampaignDecision:
    plan: AllocationPlan
    risk: RiskDecision
    intent: OrderIntent | None
    portfolio_id: str
    # The broker re-applies the band and spread at fill time; the book can move after the decision.
    rules: StrategyRules | None = None
    rule_risk_flags: tuple[str, ...] = ()
    market_cap_bps: int | None = None


def run_rule_risk_flags(session: Session, run_id: str) -> tuple[str, ...]:
    """The triage rule-risk flags of a forecast run; none when the run was not triaged."""
    row = session.get(ForecastTriageRow, run_id)
    return () if row is None else tuple(str(flag) for flag in row.rule_risk_flags)


def effective_risk_caps(mandate: CampaignMandate, *, flagged: bool) -> RiskCaps:
    caps = mandate.risk_caps
    policy = mandate.forecast_policy
    if policy is None or not flagged:
        return caps
    return caps.model_copy(
        update={"max_market_exposure_bps": policy.market_cap_bps(caps, flagged=True)}
    )


def record_position_rule_risk(
    session: Session, decision: CampaignDecision, *, now: datetime
) -> None:
    """Tie a flagged buy's rule risks to the position it opens or adds to."""
    intent = decision.intent
    if intent is None or not decision.rule_risk_flags or decision.market_cap_bps is None:
        return
    if session.get(PositionRuleRiskRow, intent.id) is not None:
        return
    session.add(
        PositionRuleRiskRow(
            order_intent_id=intent.id,
            portfolio_id=decision.portfolio_id,
            contract_version_id=intent.contract_version_id,
            side=intent.side.value,
            rule_risk_flags=list(decision.rule_risk_flags),
            market_cap_bps=decision.market_cap_bps,
            recorded_at=now,
        )
    )


def _forecast_time(session: Session, signal: AlphaSignal) -> datetime:
    """When the blind forecast was locked: the first price reveal of its run."""
    revealed = session.scalar(
        select(MarketRevealRow.revealed_at)
        .where(MarketRevealRow.run_id == signal.run_id, MarketRevealRow.purpose == "forecast")
        .order_by(MarketRevealRow.revealed_at)
        .limit(1)
    )
    return revealed if revealed is not None else signal.created_at


def _yes_quote(orderbook: dict[str, JsonValue]) -> tuple[int | None, int | None]:
    yes_bids, no_bids = exact_orderbook(orderbook)
    best_yes_bid = max((price for price, quantity in yes_bids if quantity > 0), default=None)
    best_no_bid = max((price for price, quantity in no_bids if quantity > 0), default=None)
    return best_yes_bid, (None if best_no_bid is None else 10_000 - best_no_bid)


def _record_recent_moves(
    session: Session,
    *,
    risk: RiskDecision,
    signal: AlphaSignal,
    forecast_at: datetime,
    moves: RecentMoves,
    threshold_units: int,
    blocking_horizon: str | None,
) -> None:
    session.flush()
    if session.get(DecisionRecentMoveRow, risk.id) is not None:
        return
    session.add(
        DecisionRecentMoveRow(
            risk_decision_id=risk.id,
            signal_id=signal.id,
            forecast_at=forecast_at,
            observed_at=moves.observed_at,
            move_1h_units=moves.moves_units.get("1h"),
            move_3h_units=moves.moves_units.get("3h"),
            move_6h_units=moves.moves_units.get("6h"),
            threshold_units=threshold_units,
            blocking_horizon=blocking_horizon,
            blocked=blocking_horizon is not None,
        )
    )


class CampaignDecisionService:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: DecisionMarketClient,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._clock = clock

    async def decide(
        self,
        *,
        mandate: CampaignMandate,
        signal_id: str,
    ) -> CampaignDecision | None:
        with self._session_factory() as session:
            signal = _load_signal(session, signal_id)
        return await self.decide_signal(mandate=mandate, signal=signal)

    async def decide_signal(
        self,
        *,
        mandate: CampaignMandate,
        signal: AlphaSignal,
    ) -> CampaignDecision | None:
        """Allocate, risk-check and size one signal; its contract version must be stored."""
        with self._session_factory.begin() as session:
            if signal.mandate_id != mandate.id:
                raise ValueError("signal belongs to a different campaign mandate")
            ordered = _signal_intent_ids(session, signal.id)
            if ordered:
                # A dispatch that died after reserving leaves its intent at CREATED; the
                # supervisor re-decides the job after a restart, which is where it is released.
                for intent_id in ordered:
                    reject_interrupted_intent(
                        session,
                        order_intent_id=intent_id,
                        portfolio_id=_portfolio_id(mandate.id, signal.strategy),
                        now=self._clock(),
                    )
                return None
            contract = session.get(ContractVersionRow, signal.contract_version_id)
            if contract is None:
                raise ValueError("signal contract version is missing")
            portfolio_id = _portfolio_id(mandate.id, signal.strategy)
            _ensure_opening_balance(session, mandate, portfolio_id)
            state = _risk_state(session, mandate, signal.strategy, portfolio_id, now=self._clock())
            context = RiskLineContext(
                signal_id=signal.id,
                ticker=contract.ticker,
                event_id=contract.event_ticker,
                category=contract.category,
                active_order=_has_active_order(
                    session, mandate.id, signal.strategy, contract.ticker
                ),
            )
            flags = run_rule_risk_flags(session, signal.run_id)
            forecast_at = _forecast_time(session, signal)
        rules = mandate.strategy_rules
        orderbook = await self._market_client.get_orderbook_payload(contract.ticker, depth=None)
        fee_multiplier = await self._taker_fee_multiplier(contract.event_ticker)
        raw_ladder = _ladder(signal, orderbook) if fee_multiplier is not None else ()
        ladder, band_blocked = _banded_ladder(signal, raw_ladder, rules)
        spread_blocked = rules is not None and not rules.spread_allowed(*_yes_quote(orderbook))
        moves = await self._recent_moves(signal, contract.ticker, rules)
        move_horizon = (
            moves.blocking_horizon(
                side=signal.side,
                forecast_at=forecast_at,
                threshold_units=rules.recent_move_threshold_units,
            )
            if moves is not None
            and rules is not None
            and rules.recent_move_threshold_units is not None
            else None
        )
        if spread_blocked or move_horizon is not None:
            ladder = ()
        context = replace(
            context,
            ladder=ladder,
            fee_multiplier=Decimal(1) if fee_multiplier is None else fee_multiplier,
            rule_based=signal.reason is not None,
            entry_band_blocked=band_blocked,
            spread_blocked=spread_blocked,
            recent_move_blocked=move_horizon is not None,
        )
        caps = effective_risk_caps(mandate, flagged=bool(flags))
        blocks = _blocks(signal, context)
        capacity = _capacity(mandate, state, context, caps)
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
            caps=caps,
            decided_at=signal.created_at,
        )
        intent = _intent(mandate, signal, contract.ticker, plan, risk)
        with self._session_factory.begin() as session:
            repository = TradingDecisionRepository(session)
            repository.save_allocation(plan)
            repository.save_risk_decision(risk)
            if moves is not None and rules is not None and rules.recent_move_threshold_units:
                _record_recent_moves(
                    session,
                    risk=risk,
                    signal=signal,
                    forecast_at=forecast_at,
                    moves=moves,
                    threshold_units=rules.recent_move_threshold_units,
                    blocking_horizon=move_horizon,
                )
            if any(violation.code == "drawdown_halt" for violation in risk.violations):
                _latch_portfolio_halt(
                    session,
                    mandate=mandate,
                    strategy=signal.strategy,
                    portfolio_id=portfolio_id,
                    risk=risk,
                    now=self._clock(),
                )
        return CampaignDecision(
            plan,
            risk,
            intent,
            portfolio_id,
            rules,
            rule_risk_flags=flags,
            market_cap_bps=(caps.max_market_exposure_bps),
        )

    async def _recent_moves(
        self, signal: AlphaSignal, ticker: str, rules: StrategyRules | None
    ) -> RecentMoves | None:
        """Measure the recent moves an LLM buy is checked against; the baseline is exempt."""
        if (
            rules is None
            or rules.recent_move_threshold_units is None
            or not signal.strategy.uses_llm
        ):
            return None
        now = self._clock()
        payload = await self._market_client.get_candlesticks_payload(
            ticker,
            start=now - LONGEST_MOVE_HORIZON - timedelta(minutes=MOVE_CANDLE_MINUTES),
            end=now,
            period_minutes=MOVE_CANDLE_MINUTES,
        )
        return measure_recent_moves(parse_candles(payload, ticker), now=now)

    async def _taker_fee_multiplier(self, event_ticker: str) -> Decimal | None:
        try:
            policy = await resolve_fee_policy(self._market_client, event_ticker)
            return policy.taker_multiplier
        except UnsupportedFeePolicyError as exc:
            logger.warning("Campaign signal on %s is not tradeable: %s", event_ticker, exc)
            return None


def _latch_portfolio_halt(
    session: Session,
    *,
    mandate: CampaignMandate,
    strategy: StrategyId,
    portfolio_id: str,
    risk: RiskDecision,
    now: datetime,
) -> None:
    """Halt only this strategy's portfolio; its sibling and paid forecasting continue."""
    detail = (
        f"{strategy.value} portfolio drawdown reached the "
        f"{mandate.risk_caps.max_drawdown_bps / 100:g}% campaign limit"
    )
    _, created = PortfolioRiskHaltRepository(session).halt(
        portfolio_id=portfolio_id,
        mandate_id=mandate.id,
        strategy=strategy.value,
        halted_at=now,
        risk_decision_id=risk.id,
        detail=detail,
    )
    if created:
        record_trading_alert(
            session,
            code="drawdown_halt",
            severity=AlertSeverity.CRITICAL,
            detail=detail,
            related_type="portfolio",
            related_id=portfolio_id,
            dedupe_key=risk.id,
            now=now,
        )


def _load_signal(session: Session, signal_id: str) -> AlphaSignal:
    row = session.get(AlphaSignalRow, signal_id)
    if row is None:
        raise ValueError(f"unknown alpha signal {signal_id!r}")
    return AlphaSignal.model_validate(row.payload)


def _portfolio_id(mandate_id: str, strategy: StrategyId) -> str:
    return f"portfolio_{mandate_id}_{strategy.value}"


def _ensure_opening_balance(session: Session, mandate: CampaignMandate, portfolio_id: str) -> None:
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
    *,
    now: datetime,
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
    fallbacks = 0
    for position, contract in positions:
        exposure = position.cost_microdollars + position.fees_microdollars
        market[contract.ticker] = market.get(contract.ticker, 0) + exposure
        event[contract.event_ticker] = event.get(contract.event_ticker, 0) + exposure
        category[contract.category] = category.get(contract.category, 0) + exposure
        mark = position_mark(session, position)
        marked_value += mark.value_microdollars
        fallbacks += 0 if mark.executable else 1
    balances = projection.balances_microdollars
    equity = (
        balances.get(LedgerAccount.CASH, 0)
        + balances.get(LedgerAccount.RESERVED_CASH, 0)
        + marked_value
    )
    peak = record_equity_mark(
        session,
        portfolio_id=portfolio_id,
        bankroll_microdollars=mandate.bankroll_microdollars,
        equity_microdollars=equity,
        fallback_marked_positions=fallbacks,
        marked_at=now,
    ).peak_equity_microdollars
    return PortfolioRiskState(
        version=runtime.version,
        bankroll_microdollars=mandate.bankroll_microdollars,
        available_cash_microdollars=balances.get(LedgerAccount.CASH, 0),
        peak_equity_microdollars=peak,
        equity_microdollars=equity,
        total_open_exposure_microdollars=sum(market.values()),
        market_exposure_microdollars=market,
        event_exposure_microdollars=event,
        category_exposure_microdollars=category,
        risk_halted=PortfolioRiskHaltRepository(session).get(portfolio_id) is not None,
        emergency_stopped=runtime.emergency_stopped
        or runtime.modes.trading_mode is not TradingMode.PAPER,
        fallback_marked_positions=fallbacks,
    )


class MarkSource(StrEnum):
    EXECUTABLE = "executable"
    LAST_EXECUTABLE = "last_executable"
    COST = "cost"


@dataclass(frozen=True, slots=True)
class PositionMark:
    value_microdollars: int
    source: MarkSource

    @property
    def executable(self) -> bool:
        return self.source is MarkSource.EXECUTABLE


def position_mark(session: Session, position: PositionRow) -> PositionMark:
    """Value one open position; the one rule equity, PnL and drawdown all use.

    The executable exit mark fails closed to 0 when the book is thin, empty, or the market has
    closed awaiting settlement. Counting that as a total loss latched the drawdown halt with no
    realized loss, so such positions keep their last executable mark, or their entry principal
    before any exists, and are reported as fallback-marked.
    """
    latest = session.execute(
        select(ValuationRow)
        .where(ValuationRow.position_id == position.id)
        .order_by(ValuationRow.valued_at.desc(), ValuationRow.id.desc())
        .limit(1)
    ).scalar_one_or_none()
    if latest is not None and latest.executable_exit_price_units is not None:
        return PositionMark(_current_basis_mark(position, latest), MarkSource.EXECUTABLE)
    last_executable = session.execute(
        select(ValuationRow)
        .where(
            ValuationRow.position_id == position.id,
            ValuationRow.executable_exit_price_units.is_not(None),
        )
        .order_by(ValuationRow.valued_at.desc(), ValuationRow.id.desc())
        .limit(1)
    ).scalar_one_or_none()
    if last_executable is not None:
        return PositionMark(
            _current_basis_mark(position, last_executable), MarkSource.LAST_EXECUTABLE
        )
    return PositionMark(position.cost_microdollars, MarkSource.COST)


def _current_basis_mark(position: PositionRow, valuation: ValuationRow) -> int:
    # A mark taken before an add-on values the old quantity only; reading it as the
    # whole position once faked a drawdown. Units added since then count at cost.
    basis_then = valuation.market_value_microdollars - valuation.unrealized_pnl_microdollars
    basis_now = position.cost_microdollars + position.fees_microdollars
    return valuation.market_value_microdollars + (basis_now - basis_then)


# The maker builds a risk state every 60-second tick; a mark per tick was ~20k rows in 2 weeks.
EQUITY_MARK_INTERVAL = timedelta(minutes=15)


def record_equity_mark(
    session: Session,
    *,
    portfolio_id: str,
    bankroll_microdollars: int,
    equity_microdollars: int,
    fallback_marked_positions: int,
    marked_at: datetime,
    min_interval: timedelta = EQUITY_MARK_INTERVAL,
) -> PortfolioEquityMarkRow:
    """Carry the running peak (initially the bankroll), appending only what is new.

    A new peak or fallback count is always appended, so the stored high-water mark is
    never behind the true one. A changed equity alone is appended at most once per
    ``min_interval``, and an unchanged observation never is; the latest row stands in.
    """
    previous = latest_equity_mark(session, portfolio_id)
    peak = max(
        bankroll_microdollars,
        previous.peak_equity_microdollars if previous is not None else 0,
        equity_microdollars,
    )
    if previous is not None and not _equity_mark_due(
        previous,
        peak=peak,
        equity_microdollars=equity_microdollars,
        fallback_marked_positions=fallback_marked_positions,
        marked_at=marked_at,
        min_interval=min_interval,
    ):
        return previous
    sequence = previous.sequence + 1 if previous is not None else 1
    loss = max(0, peak - equity_microdollars)
    row = PortfolioEquityMarkRow(
        id=f"equity_{sha256_json({'portfolio': portfolio_id, 'sequence': sequence})[:32]}",
        portfolio_id=portfolio_id,
        sequence=sequence,
        marked_at=marked_at,
        equity_microdollars=equity_microdollars,
        peak_equity_microdollars=peak,
        drawdown_bps=min(10_000, loss * 10_000 // peak) if peak > 0 else 10_000,
        fallback_marked_positions=fallback_marked_positions,
    )
    session.add(row)
    session.flush()
    return row


def _equity_mark_due(
    previous: PortfolioEquityMarkRow,
    *,
    peak: int,
    equity_microdollars: int,
    fallback_marked_positions: int,
    marked_at: datetime,
    min_interval: timedelta,
) -> bool:
    if (peak, fallback_marked_positions) != (
        previous.peak_equity_microdollars,
        previous.fallback_marked_positions,
    ):
        return True
    changed = equity_microdollars != previous.equity_microdollars
    return changed and marked_at - previous.marked_at >= min_interval


def latest_equity_mark(session: Session, portfolio_id: str) -> PortfolioEquityMarkRow | None:
    """The newest drawdown observation for a portfolio, for status reporting."""
    return session.execute(
        select(PortfolioEquityMarkRow)
        .where(PortfolioEquityMarkRow.portfolio_id == portfolio_id)
        .order_by(PortfolioEquityMarkRow.sequence.desc())
        .limit(1)
    ).scalar_one_or_none()


def _capacity(
    mandate: CampaignMandate,
    state: PortfolioRiskState,
    context: RiskLineContext,
    caps: RiskCaps,
) -> AllocationCapacity:
    bankroll = mandate.bankroll_microdollars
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


def _ladder(
    signal: AlphaSignal,
    orderbook: dict[str, JsonValue],
) -> tuple[tuple[int, int], ...]:
    """Executable offers at or inside the limit, best first, exactly as the paper broker crosses."""
    yes_bids, no_bids = exact_orderbook(orderbook)
    opposing = no_bids if signal.side is OutcomeSide.YES else yes_bids
    return tuple(
        (10_000 - bid, quantity)
        for bid, quantity in sorted(opposing, reverse=True)
        if 10_000 - bid <= signal.limit_price_units
    )


def _banded_ladder(
    signal: AlphaSignal,
    ladder: tuple[tuple[int, int], ...],
    rules: StrategyRules | None,
) -> tuple[tuple[tuple[int, int], ...], bool]:
    """Drop levels no strategy may buy, and say whether the entry band alone left nothing.

    Mandates approved before strategy rules existed keep their unbanded ladder.
    """
    if rules is None:
        return ladder, False
    entry = tuple(level for level in ladder if rules.entry_price_allowed(level[0]))
    blocked = not entry and (
        bool(ladder) or not rules.entry_price_allowed(signal.limit_price_units)
    )
    if signal.strategy is StrategyId.FAVORITE_BASELINE:
        entry = tuple(level for level in entry if rules.favorite_price_allowed(level[0]))
    return entry, blocked


def _intent_limit(signal: AlphaSignal, rules: StrategyRules | None) -> int:
    # A book that moves between decision and fill must not walk the order out of the band.
    if rules is None:
        return signal.limit_price_units
    return min(signal.limit_price_units, rules.max_entry_price_units)


def _blocks(
    signal: AlphaSignal,
    context: RiskLineContext,
) -> tuple[MarginalBlock, ...]:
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
    for offer, quantity in context.ladder:
        # The marginal fee excludes order-level cent rounding, which risk prices exactly on the
        # whole ladder; amortizing it per level made dust levels raise and mis-sized partial takes.
        fee_per_unit = taker_trade_fee_per_unit_microdollars(offer, context.fee_multiplier)
        if not context.rule_based and conservative - offer - fee_per_unit <= 0:
            continue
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
                rule_based=context.rule_based,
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
        limit_price_units=_intent_limit(signal, mandate.strategy_rules),
        broker=BrokerId.PAPER,
        created_at=risk.decided_at,
        mandate_hash=mandate.mandate_hash,
        intent_hash="0" * 64,
    )
    return OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )


def _signal_intent_ids(session: Session, signal_id: str) -> tuple[str, ...]:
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
        return ()
    return tuple(
        session.execute(
            select(OrderIntentRow.id).where(OrderIntentRow.allocation_plan_id.in_(plan_ids))
        ).scalars()
    )


def _lines(payload: Mapping[str, object]) -> tuple[object, ...]:
    value = payload.get("lines")
    return tuple(value) if isinstance(value, list) else ()


_TERMINAL_EVENT_KINDS = frozenset(
    kind.value
    for kind in (OrderEventKind.FILLED, OrderEventKind.CANCELLED, OrderEventKind.REJECTED)
)


def _has_active_order(session: Session, mandate_id: str, strategy: StrategyId, ticker: str) -> bool:
    """Whether an order on this ticker is still working.

    Rejected and IOC-cancelled intents are finished and must not bar re-entry; the exposure caps
    already bound adding to a filled position.
    """
    intent_ids = session.execute(
        select(OrderIntentRow.id).where(
            OrderIntentRow.mandate_id == mandate_id,
            OrderIntentRow.strategy == strategy.value,
            OrderIntentRow.ticker == ticker,
        )
    ).scalars()
    for intent_id in intent_ids:
        latest = session.execute(
            select(OrderEventRow.kind)
            .where(OrderEventRow.order_intent_id == intent_id)
            .order_by(OrderEventRow.sequence.desc())
            .limit(1)
        ).scalar_one_or_none()
        if latest not in _TERMINAL_EVENT_KINDS:
            return True
    return False
