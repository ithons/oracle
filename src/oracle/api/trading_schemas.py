from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, Field

from oracle.core.types import JsonValue, OracleModel


class TradingUnitsPayload(OracleModel):
    money: Literal["microdollar"] = "microdollar"
    money_scale: int = 1_000_000
    price: Literal["0.0001 USD"] = "0.0001 USD"
    quantity: Literal["0.01 contract"] = "0.01 contract"


class TradingStatusPayload(OracleModel):
    version: int = Field(ge=1)
    forecast_mode: str
    trading_mode: Literal["DISABLED", "PAPER", "DEMO", "LIVE"]
    account_environment: str
    campaign_id: str | None
    campaign_active: bool = False
    strategy: str | None
    feed_observed_at: AwareDatetime | None
    feed_age_seconds: str | None
    feed_stale: bool = False
    cash: str | None
    reserved_cash: str
    open_exposure: str
    equity: str | None
    drawdown_bps: str | None
    risk_halted: bool
    # Strategies whose own portfolio drawdown halted them; siblings keep trading.
    halted_strategies: tuple[str, ...] = ()
    emergency_stopped: bool
    open_alerts: int = Field(ge=0)
    units: TradingUnitsPayload = TradingUnitsPayload()


class UniverseDecisionPayload(OracleModel):
    id: str
    ticker: str
    event_ticker: str
    category: str
    close_time: AwareDatetime
    included: bool
    reason_code: str
    reason_detail: str | None
    score: str | None
    decided_at: AwareDatetime
    contract_hash: str


class UniverseSamplePayload(OracleModel):
    ticker: str
    event_ticker: str | None
    category: str | None
    included: bool
    scheduled: bool
    reason_code: str
    reason_detail: str | None
    score: str | None
    horizon_time: AwareDatetime | None


class UniverseFunnelPayload(OracleModel):
    """Aggregate counts of one scan plus a bounded sample; per-market rows are not kept."""

    observed: int = Field(ge=0)
    eligible: int = Field(ge=0)
    scheduled: int = Field(ge=0)
    already_scheduled: int = Field(ge=0)
    budget_exhausted: bool
    market_reasons: dict[str, int]
    event_counts: dict[str, int]
    sample: tuple[UniverseSamplePayload, ...]


class UniversePayload(OracleModel):
    scan_id: str | None
    status: str | None
    started_at: AwareDatetime | None
    completed_at: AwareDatetime | None
    page_count: int = Field(ge=0)
    included_count: int = Field(ge=0)
    excluded_count: int = Field(ge=0)
    decisions: tuple[UniverseDecisionPayload, ...]
    funnel: UniverseFunnelPayload | None = None


class PositionPayload(OracleModel):
    id: str
    portfolio_id: str
    mandate_id: str
    strategy: str
    ticker: str
    event_ticker: str
    category: str
    side: str
    quantity: str
    cost: str
    fees: str
    market_value: str | None
    unrealized_pnl: str | None
    executable_exit_price: str | None
    valued_at: AwareDatetime | None
    version: int = Field(ge=1)
    # executable, last_executable or cost: how market_value was derived.
    mark_source: Literal["executable", "last_executable", "cost"] = "executable"


class PortfolioPayload(OracleModel):
    positions: tuple[PositionPayload, ...]
    units: TradingUnitsPayload = TradingUnitsPayload()


class FillPayload(OracleModel):
    id: str
    quantity: str
    price: str
    principal: str
    fee: str
    filled_at: AwareDatetime


class OrderPayload(OracleModel):
    id: str
    client_order_id: str
    mandate_id: str
    strategy: str
    ticker: str
    side: str
    quantity: str
    limit_price: str
    broker: str
    created_at: AwareDatetime
    latest_state: str
    latest_state_at: AwareDatetime
    fills: tuple[FillPayload, ...]


class OrderListPayload(OracleModel):
    orders: tuple[OrderPayload, ...]
    units: TradingUnitsPayload = TradingUnitsPayload()


class ResearchQualityPerformancePayload(OracleModel):
    research_quality: str
    open_positions: int = Field(ge=0)
    settled_positions: int = Field(ge=0)
    realized_pnl: str
    unrealized_pnl: str
    fees: str


class RiskViolationCountPayload(OracleModel):
    code: str
    label: str
    count: int = Field(ge=1)


class EquityMarkPayload(OracleModel):
    """The latest stored mark and the live drawdown; marks append only on change, so can be old."""

    strategy: str
    marked_at: AwareDatetime
    equity: str
    peak_equity: str
    drawdown_bps: int = Field(ge=0, le=10_000)
    fallback_marked_positions: int = Field(ge=0)
    current_equity: str
    current_peak_equity: str
    current_drawdown_bps: int = Field(ge=0, le=10_000)


class MakerPerformancePayload(OracleModel):
    """Mentions maker readout; fills are a paper upper bound from strictly-through prints."""

    fill_model: str
    posted_orders: int = Field(ge=0)
    rejected_posts: int = Field(ge=0)
    resting_orders: int = Field(ge=0)
    cancelled_orders: int = Field(ge=0)
    orders_with_fills: int = Field(ge=0)
    fills: int = Field(ge=0)
    filled_events: int = Field(ge=0)
    posted_contracts: str
    filled_contracts: str
    order_fill_rate_bps: int | None = Field(default=None, ge=0, le=10_000)
    contract_fill_rate_bps: int | None = Field(default=None, ge=0, le=10_000)
    maker_fees: str
    average_fill_yes_price: str | None = None
    settled_contracts: str
    settled_events: int = Field(ge=0)
    fill_conditional_yes_rate: str | None = None
    settled_average_fill_yes_price: str | None = None
    kill_rule_armed: bool
    kill_rule_tripped: bool


class StrategyPerformancePayload(OracleModel):
    mandate_id: str
    strategy: str
    starting_bankroll: str
    cash: str
    reserved_cash: str
    open_exposure: str
    equity: str
    gross_realized_pnl: str
    realized_pnl: str
    unrealized_pnl: str
    fees: str
    provider_cost_finalized: str
    provider_cost_credit: str = "0.000000"
    provider_cost_net: str = "0.000000"
    provider_cost_outstanding: str
    provider_cost_status: Literal["finalized", "provisional"]
    provider_cost_overrun: str = "0.000000"
    provider_overrun_jobs: int = Field(default=0, ge=0)
    trading_pnl: str
    all_in_pnl: str
    conservative_all_in_pnl: str
    trading_roi: str
    all_in_roi: str
    conservative_all_in_roi: str
    # Provider cost is one bill shared by every strategy of the mandate; the all-in fields
    # charge all of it to each. Own-cost fields charge only what the strategy causes.
    provider_cost_shared: Literal[True] = True
    uses_llm: bool
    own_cost_all_in_pnl: str
    own_cost_all_in_roi: str
    valuation_complete: bool
    reconciliation_status: Literal["complete", "partial"]
    terminal: bool
    open_positions: int = Field(ge=0)
    settled_positions: int = Field(ge=0)
    drawdown_bps: int = Field(default=0, ge=0, le=10_000)
    peak_equity: str | None = None
    equity_marked_at: AwareDatetime | None = None
    fallback_marked_positions: int = Field(default=0, ge=0)
    risk_halted: bool = False
    risk_halted_at: AwareDatetime | None = None
    by_research_quality: tuple[ResearchQualityPerformancePayload, ...] = ()
    risk_violations: tuple[RiskViolationCountPayload, ...] = ()
    maker: MakerPerformancePayload | None = None


class TradingPerformancePayload(OracleModel):
    campaign_id: str | None
    campaign_active: bool = False
    mandate_expires_at: AwareDatetime | None = None
    mandate_ended_at: AwareDatetime | None = None
    generated_at: AwareDatetime
    strategies: tuple[StrategyPerformancePayload, ...]
    units: TradingUnitsPayload = TradingUnitsPayload()


class TradingEventPayload(OracleModel):
    sequence: int = Field(ge=1)
    topic: str
    resource_type: str
    resource_id: str
    resource_version: int = Field(ge=1)
    payload: dict[str, JsonValue]
    created_at: AwareDatetime
    event_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class TradingEventListPayload(OracleModel):
    events: tuple[TradingEventPayload, ...]
    next_cursor: str


class TradingAlertPayload(OracleModel):
    id: str
    code: str
    severity: str
    status: str
    created_at: AwareDatetime
    detail: str
    related_type: str | None
    related_id: str | None
    version: int = Field(ge=1)


class ReconciliationPayload(OracleModel):
    broker: str
    status: str
    started_at: AwareDatetime
    completed_at: AwareDatetime | None
    checked_through: AwareDatetime | None


class MandatePinPayload(OracleModel):
    """Whether live config still matches the mandate's pinned fingerprint."""

    status: Literal["unchecked", "match", "mismatch", "error"]
    blocking: bool
    checked_at: AwareDatetime | None
    detail: str | None


class TradingSystemPayload(OracleModel):
    runtime_version: int = Field(ge=1)
    runtime_updated_at: AwareDatetime
    campaign_id: str | None
    mandate_hash: str | None
    mandate_starts_at: AwareDatetime | None
    mandate_expires_at: AwareDatetime | None
    mandate_active: bool = False
    mandate_ended_at: AwareDatetime | None = None
    mandate_pin: MandatePinPayload | None = None
    supervisor_last_tick_at: AwareDatetime | None = None
    equity_marks: tuple[EquityMarkPayload, ...] = ()
    latest_scan_at: AwareDatetime | None
    latest_contract_at: AwareDatetime | None
    latest_valuation_at: AwareDatetime | None
    forecast_jobs: dict[str, int]
    reconciliations: tuple[ReconciliationPayload, ...]
    alerts: tuple[TradingAlertPayload, ...]


class EmergencyStopRequest(OracleModel):
    expected_version: int = Field(ge=1)
    idempotency_key: str = Field(min_length=8, max_length=128)
