from __future__ import annotations

import re
from datetime import datetime
from enum import StrEnum
from fractions import Fraction
from typing import Annotated, ClassVar

from pydantic import Field, model_validator

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, OracleModel
from oracle.core.units import (
    Microdollars,
    NonNegativeMicrodollars,
    NonNegativeQuantityUnits,
    PositiveMicrodollars,
    PriceUnits,
    QuantityUnits,
    principal_microdollars,
)
from oracle.forecasting.profile import ForecastProfile

BasisPoints = Annotated[int, Field(ge=0, le=10_000)]
PositiveVersion = Annotated[int, Field(ge=1)]


class ForecastMode(StrEnum):
    DETERMINISTIC = "deterministic"
    REPLAY = "replay"
    PROVIDER_BACKED = "provider_backed"


class TradingMode(StrEnum):
    DISABLED = "disabled"
    PAPER = "paper"
    DEMO = "demo"
    LIVE = "live"


class AccountEnvironment(StrEnum):
    NONE = "none"
    KALSHI_DEMO = "kalshi_demo"
    KALSHI_PRODUCTION = "kalshi_production"


class StrategyId(StrEnum):
    BLIND_AGGREGATE = "blind_aggregate"
    PRICE_AWARE_AGGREGATE = "price_aware_aggregate"
    MARKET_BLEND = "market_blend"
    FAVORITE_BASELINE = "favorite_baseline"
    MENTIONS_MAKER = "mentions_maker"

    @property
    def uses_llm(self) -> bool:
        """Whether the strategy consumes the paid forecast; rule strategies read only books."""
        return self not in {StrategyId.FAVORITE_BASELINE, StrategyId.MENTIONS_MAKER}

    @property
    def trades_forecasts(self) -> bool:
        """Whether the strategy trades once per finished forecast; the maker quotes on its own."""
        return self is not StrategyId.MENTIONS_MAKER


# The default campaign: every strategy that trades a forecast. The maker is opt-in.
ALL_STRATEGIES = tuple(strategy for strategy in StrategyId if strategy.trades_forecasts)


class SignalReason(StrEnum):
    """Why a rule-based signal exists when it claims no probability edge."""

    FAVORITE_BAND = "favorite_band"


class ResearchQualityFloor(StrEnum):
    """Lowest research quality whose forecasts may become campaign signals."""

    PASS = "pass"
    DEGRADED = "degraded"


class OutcomeSide(StrEnum):
    YES = "yes"
    NO = "no"


class BrokerId(StrEnum):
    PAPER = "paper"
    KALSHI_DEMO = "kalshi_demo"
    KALSHI_LIVE = "kalshi_live"


class RiskDisposition(StrEnum):
    APPROVED = "approved"
    REDUCED = "reduced"
    REJECTED = "rejected"


class OrderEventKind(StrEnum):
    CREATED = "created"
    SUBMITTED = "submitted"
    SUBMISSION_UNKNOWN = "submission_unknown"
    ACKNOWLEDGED = "acknowledged"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class SettlementResult(StrEnum):
    YES = "yes"
    NO = "no"
    VOID = "void"
    SCALAR = "scalar"


class ReconciliationStatus(StrEnum):
    SUCCEEDED = "succeeded"
    MISMATCH = "mismatch"
    FAILED = "failed"


class AlertSeverity(StrEnum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class AlertStatus(StrEnum):
    OPEN = "open"
    ACKNOWLEDGED = "acknowledged"
    RESOLVED = "resolved"


class LedgerAccount(StrEnum):
    CAPITAL = "capital"
    CASH = "cash"
    RESERVED_CASH = "reserved_cash"
    POSITION_COST = "position_cost"
    FEES = "fees"
    SETTLEMENT = "settlement"
    PNL_CORRECTION = "pnl_correction"


class OperatingModes(OracleModel):
    forecast_mode: ForecastMode
    trading_mode: TradingMode
    account_environment: AccountEnvironment

    @model_validator(mode="after")
    def compatible_account(self) -> OperatingModes:
        expected = {
            TradingMode.DISABLED: AccountEnvironment.NONE,
            TradingMode.PAPER: AccountEnvironment.NONE,
            TradingMode.DEMO: AccountEnvironment.KALSHI_DEMO,
            TradingMode.LIVE: AccountEnvironment.KALSHI_PRODUCTION,
        }[self.trading_mode]
        if self.account_environment is not expected:
            raise ValueError("trading mode and account environment are incompatible")
        return self


class RiskCaps(OracleModel):
    max_market_exposure_bps: BasisPoints = 500
    max_event_exposure_bps: BasisPoints = 1_000
    max_category_exposure_bps: BasisPoints = 2_000
    max_total_open_exposure_bps: BasisPoints = 5_000
    max_drawdown_bps: BasisPoints = 1_000

    @model_validator(mode="after")
    def ordered(self) -> RiskCaps:
        caps = (
            self.max_market_exposure_bps,
            self.max_event_exposure_bps,
            self.max_category_exposure_bps,
            self.max_total_open_exposure_bps,
        )
        if caps != tuple(sorted(caps)):
            raise ValueError("exposure caps must be ordered market, event, category, total")
        if self.max_drawdown_bps == 0:
            raise ValueError("drawdown cap must be positive")
        return self


class UniverseRules(OracleModel):
    min_close_seconds: int = Field(default=7_200, ge=1)
    max_close_seconds: int = Field(default=604_800, ge=1)
    max_daily_forecasts: int = Field(default=8, ge=1)
    allow_mve: bool = False
    include_categories: tuple[str, ...] = ()
    exclude_categories: tuple[str, ...] = ()
    include_series: tuple[str, ...] = ()
    exclude_series: tuple[str, ...] = ()
    # KXMVE* series are Kalshi's multivariate combo collections.
    exclude_series_prefixes: tuple[str, ...] = ("KXMVE",)
    max_expanded_events: int = Field(default=1_500, ge=1)

    @model_validator(mode="after")
    def ordered(self) -> UniverseRules:
        if self.min_close_seconds >= self.max_close_seconds:
            raise ValueError("minimum close horizon must precede maximum close horizon")
        for included, excluded, label in (
            (self.include_categories, self.exclude_categories, "category"),
            (self.include_series, self.exclude_series, "series"),
        ):
            overlap = {value.casefold() for value in included} & {
                value.casefold() for value in excluded
            }
            if overlap:
                raise ValueError(f"{label} is both included and excluded: {sorted(overlap)}")
        return self


DEFAULT_MAX_ENTRY_SPREAD_UNITS = 1_000
DEFAULT_RECENT_MOVE_THRESHOLD_UNITS = 1_000
DEFAULT_FAVORITE_MARKETS_PER_DAY = 10


class StrategyRules(OracleModel):
    """Strategy parameters a mandate binds; prices are 1e-4 USD units."""

    # Rules approved before these checks existed hash without the keys and skip the check.
    HASH_OMITTED_WHEN_NONE: ClassVar[frozenset[str]] = frozenset(
        {"max_entry_spread_units", "recent_move_threshold_units", "favorite_markets_per_day"}
    )

    # Published LLM forecasters do best at about 1/3 LLM, 2/3 market in log-odds.
    blend_llm_weight_numerator: int = Field(default=1, ge=0, le=10_000)
    blend_llm_weight_denominator: int = Field(default=3, ge=1, le=10_000)
    # 4,644 settled markets: favorites asking 85 to 95 cents came closest to fair.
    favorite_min_price_units: PriceUnits = 8_500
    favorite_max_price_units: PriceUnits = 9_500
    # Taker buys under 30 cents lost 10 to 79% of stake to the favorite-longshot bias, and at
    # 99 cents plus the fee one contract costs a dollar, so it can never win.
    min_entry_price_units: PriceUnits = 3_000
    max_entry_price_units: PriceUnits = 9_500
    # Every taker entry needs a two-sided book with a YES spread at most this wide; asks of
    # 98 cents over a 1 cent bid won only 52% of the time.
    max_entry_spread_units: PriceUnits | None = None
    # LLM buys against a move at least this large that the forecast never saw are refused:
    # blind fades of 10 cent moves over 1 to 6 hours lost 18 to 25% per trade.
    recent_move_threshold_units: PriceUnits | None = None
    # The selector's mid range excludes the favorite band, so the baseline also buys this many
    # markets a UTC day straight from each scan, outside the forecast slots and at no provider
    # cost. None (rules approved before it existed) trades only forecast markets.
    favorite_markets_per_day: int | None = Field(default=None, ge=1, le=96)

    @model_validator(mode="after")
    def ordered(self) -> StrategyRules:
        if self.blend_llm_weight_numerator > self.blend_llm_weight_denominator:
            raise ValueError("blend LLM weight must be within [0, 1]")
        weight = self.blend_llm_weight
        # One weight, one encoding: 2/6 and 1/3 must not mint different approval tokens.
        if (weight.numerator, weight.denominator) != (
            self.blend_llm_weight_numerator,
            self.blend_llm_weight_denominator,
        ):
            raise ValueError("blend LLM weight must be a reduced fraction")
        if not 0 < self.min_entry_price_units <= self.max_entry_price_units < 10_000:
            raise ValueError("entry price band must satisfy 0 < min <= max < 1")
        if not self.favorite_min_price_units <= self.favorite_max_price_units:
            raise ValueError("favorite price band minimum exceeds its maximum")
        if not (
            self.min_entry_price_units
            <= self.favorite_min_price_units
            <= self.favorite_max_price_units
            <= self.max_entry_price_units
        ):
            raise ValueError("favorite price band must lie inside the entry price band")
        if self.max_entry_spread_units is not None and self.max_entry_spread_units <= 0:
            raise ValueError("maximum entry spread must be positive")
        if self.recent_move_threshold_units is not None and self.recent_move_threshold_units <= 0:
            raise ValueError("recent move threshold must be positive")
        return self

    @classmethod
    def current(cls, **overrides: int | None) -> StrategyRules:
        """The rules a new mandate gets: every check on, at its default."""
        values: dict[str, int | None] = {
            "max_entry_spread_units": DEFAULT_MAX_ENTRY_SPREAD_UNITS,
            "recent_move_threshold_units": DEFAULT_RECENT_MOVE_THRESHOLD_UNITS,
            "favorite_markets_per_day": DEFAULT_FAVORITE_MARKETS_PER_DAY,
            **overrides,
        }
        return cls.model_validate(values)

    @property
    def blend_llm_weight(self) -> Fraction:
        return Fraction(self.blend_llm_weight_numerator, self.blend_llm_weight_denominator)

    def entry_price_allowed(self, price_units: int) -> bool:
        return self.min_entry_price_units <= price_units <= self.max_entry_price_units

    def favorite_price_allowed(self, price_units: int) -> bool:
        return self.favorite_min_price_units <= price_units <= self.favorite_max_price_units

    def spread_allowed(self, yes_bid_units: int | None, yes_ask_units: int | None) -> bool:
        """A two-sided YES book no wider than the cap; always true when no cap is bound."""
        if self.max_entry_spread_units is None:
            return True
        return two_sided_spread_allowed(yes_bid_units, yes_ask_units, self.max_entry_spread_units)


def two_sided_spread_allowed(
    yes_bid_units: int | None, yes_ask_units: int | None, max_spread_units: int
) -> bool:
    if yes_bid_units is None or yes_ask_units is None:
        return False
    if not 0 < yes_bid_units <= yes_ask_units < 10_000:
        return False
    return yes_ask_units - yes_bid_units <= max_spread_units


class SelectorRules(OracleModel):
    """Inputs of the scan-time expected-PnL-per-forecast-dollar score (trading/selection.py)."""

    # Selectors approved before category exclusion existed hash without the key.
    HASH_OMITTED_WHEN_NONE: ClassVar[frozenset[str]] = frozenset({"exclude_categories"})

    min_yes_mid_units: PriceUnits = 1_500
    max_yes_mid_units: PriceUnits = 8_500
    # Prior SD of (blind forecast - market) and the share of it that is real edge; to be
    # replaced by the fitted values once markouts and settlements accumulate.
    disagreement_sd_units: PriceUnits = 1_000
    real_edge_share_bps: BasisPoints = 1_500
    preferred_horizon_seconds: int = Field(default=259_200, ge=0)
    short_horizon_edge_bps: BasisPoints = 5_000
    # Mentions belong to the maker strategy; 15-minute crypto/FX and first-half markets
    # resolve before any research can matter.
    exclude_series_patterns: tuple[str, ...] = (
        "MENTION",
        r"15M(TEST)?$",
        r"1H(BTTS|SPREAD|TOTAL|SCORE|TEAMTOTAL|FT|WINNER)?$",
    )
    # Categories the LLM path never forecasts. Live research on sports markets failed the
    # quality gate on most runs, and sportsbook-priced games leave no research edge.
    exclude_categories: tuple[str, ...] | None = None

    @classmethod
    def current(cls) -> SelectorRules:
        """The selector a new mandate gets."""
        return cls(exclude_categories=DEFAULT_SELECTOR_EXCLUDED_CATEGORIES)

    def category_excluded(self, category: str | None) -> bool:
        if not category or not self.exclude_categories:
            return False
        return category.casefold() in {name.casefold() for name in self.exclude_categories}

    @model_validator(mode="after")
    def ordered(self) -> SelectorRules:
        if not 0 < self.min_yes_mid_units < self.max_yes_mid_units < 10_000:
            raise ValueError("selector price range must satisfy 0 < min < max < 1")
        for pattern in self.exclude_series_patterns:
            re.compile(pattern)
        return self


DEFAULT_SELECTOR_EXCLUDED_CATEGORIES: tuple[str, ...] = ("Sports",)

# A triage reject frees its forecast slot; this many triages per forecast slot bound the churn.
DEFAULT_TRIAGES_PER_FORECAST = 3


class ForecastPolicy(OracleModel):
    """Forecast-spend parameters a mandate binds: profile, triage, selection, exploration."""

    # Policies approved before the triage cap existed hash without the key.
    HASH_OMITTED_WHEN_NONE: ClassVar[frozenset[str]] = frozenset({"max_daily_triage_calls"})

    profile: ForecastProfile = Field(default_factory=ForecastProfile)
    # Share of each day's forecast slots drawn uniformly from eligible markets.
    exploration_share_bps: BasisPoints = 2_000
    # Triage rule-risk flags scale the per-market cap: 5% x 20% = 1% of bankroll.
    rule_risk_cap_multiplier_bps: BasisPoints = 2_000
    selector: SelectorRules = Field(default_factory=SelectorRules.current)
    # Triage stages (one call and its re-ask) dispatched per UTC day, rejected or not.
    max_daily_triage_calls: int | None = Field(default=None, ge=1)

    def daily_triage_cap(self, daily_forecasts: int) -> int:
        if self.max_daily_triage_calls is not None:
            return self.max_daily_triage_calls
        return DEFAULT_TRIAGES_PER_FORECAST * daily_forecasts

    def market_cap_bps(self, caps: RiskCaps, *, flagged: bool) -> int:
        if not flagged:
            return caps.max_market_exposure_bps
        return caps.max_market_exposure_bps * self.rule_risk_cap_multiplier_bps // 10_000


class MakerRules(OracleModel):
    """Mentions maker parameters a mandate binds; prices are 1e-4 USD units."""

    # Recorded mention markets resolved YES about 4c below their pre-event mid in every bucket.
    fair_shrink_units: int = Field(default=400, ge=0, le=5_000)
    min_edge_units: int = Field(default=100, ge=1, le=5_000)
    cancel_lead_minutes: int = Field(default=10, ge=1, le=1_440)
    # Quote only events starting within this horizon; farther ones are not polled.
    max_lead_hours: int = Field(default=72, ge=1, le=720)
    # Mid band; the calibration gap is thin at the extremes.
    min_yes_mid_units: int = Field(default=1_000, ge=100, le=9_900)
    max_yes_mid_units: int = Field(default=9_000, ge=100, le=9_900)
    max_order_quantity_units: int = Field(default=1_000, ge=100, le=1_000_000)
    # Words of one event are correlated, so one event is capped below the mandate event cap.
    max_event_exposure_bps: BasisPoints = 300
    # Each quoted market costs a book and a tape request per poll: 25 markets at two
    # requests a second is about 25 seconds of a 60-second poll.
    max_quoted_markets: int = Field(default=25, ge=1, le=500)
    poll_interval_seconds: int = Field(default=60, ge=10, le=900)
    kill_min_contracts: int = Field(default=300, ge=1)
    kill_min_events: int = Field(default=30, ge=1)
    kill_margin_units: int = Field(default=100, ge=0, le=5_000)

    @model_validator(mode="after")
    def ordered(self) -> MakerRules:
        if not self.min_yes_mid_units < self.max_yes_mid_units:
            raise ValueError("maker mid band minimum must precede its maximum")
        if self.max_event_exposure_bps == 0:
            raise ValueError("maker event exposure cap must be positive")
        return self


class ProviderLimits(OracleModel):
    max_forecasts: int = Field(ge=0)
    max_gemini_calls: int = Field(ge=0)
    max_provider_attempts: int = Field(ge=0)
    max_firecrawl_searches: int = Field(ge=0)
    max_firecrawl_scrapes: int = Field(ge=0)
    max_firecrawl_credits: int = Field(ge=0)
    max_input_tokens: int = Field(ge=0)
    max_output_tokens: int = Field(ge=0)
    max_cost_microdollars: NonNegativeMicrodollars
    max_daily_forecasts: int = Field(ge=0)
    max_daily_gemini_calls: int = Field(ge=0)
    max_daily_provider_attempts: int = Field(ge=0)
    max_daily_firecrawl_searches: int = Field(ge=0)
    max_daily_firecrawl_scrapes: int = Field(ge=0)
    max_daily_firecrawl_credits: int = Field(ge=0)
    max_daily_input_tokens: int = Field(ge=0)
    max_daily_output_tokens: int = Field(ge=0)
    max_daily_cost_microdollars: NonNegativeMicrodollars


class CampaignMandate(OracleModel):
    # Mandates approved before strategy rules existed hash without the key.
    HASH_OMITTED_WHEN_NONE: ClassVar[frozenset[str]] = frozenset(
        {"strategy_rules", "forecast_policy", "maker_rules", "trading_config_pin"}
    )

    id: str = Field(min_length=1, max_length=64)
    version: PositiveVersion
    created_at: datetime
    starts_at: datetime
    expires_at: datetime
    bankroll_microdollars: PositiveMicrodollars
    strategies: tuple[StrategyId, ...]
    provider_limits: ProviderLimits
    risk_caps: RiskCaps = RiskCaps()
    universe_rules: UniverseRules = UniverseRules()
    min_research_quality: ResearchQualityFloor = ResearchQualityFloor.PASS
    strategy_rules: StrategyRules | None = None
    forecast_policy: ForecastPolicy | None = None
    maker_rules: MakerRules | None = None
    forecast_config_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    # The credential-free pin every trading path compares; None on mandates approved before it.
    trading_config_pin: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    rate_card_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    mandate_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_mandate(self) -> CampaignMandate:
        _require_aware(self.created_at, self.starts_at, self.expires_at)
        if not self.created_at <= self.starts_at < self.expires_at:
            raise ValueError("mandate timestamps are not ordered")
        if not self.strategies or len(set(self.strategies)) != len(self.strategies):
            raise ValueError("mandate strategies must be nonempty and unique")
        legacy = {StrategyId.BLIND_AGGREGATE, StrategyId.PRICE_AWARE_AGGREGATE}
        if self.strategy_rules is None and not set(self.strategies) <= legacy:
            raise ValueError("blend and baseline strategies require mandate strategy rules")
        # One encoding per campaign: maker rules exist exactly when the maker trades.
        if (self.maker_rules is not None) is not (StrategyId.MENTIONS_MAKER in self.strategies):
            raise ValueError("maker rules are required by, and only by, the mentions maker")
        _require_hash(self, "mandate_hash")
        return self

    @property
    def forecast_strategies(self) -> tuple[StrategyId, ...]:
        return tuple(strategy for strategy in self.strategies if strategy.trades_forecasts)

    @property
    def calls_providers(self) -> bool:
        """Whether the mandate pays for forecasts; only an LLM strategy reads one."""
        return any(strategy.uses_llm for strategy in self.strategies)

    @property
    def trading_pin(self) -> tuple[str, bool]:
        """The pin trading paths compare, and whether it includes Vertex credentials.

        A mandate that pays for no forecast was always pinned without credentials. A paid
        mandate approved before the trading pin existed can only be compared like dispatch.
        """
        if self.trading_config_pin is not None:
            return self.trading_config_pin, False
        return self.forecast_config_hash, self.calls_providers


class ContractVersion(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    ticker: str = Field(min_length=1, max_length=128)
    event_ticker: str = Field(min_length=1, max_length=128)
    category: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1)
    rules: str = Field(min_length=1)
    close_time: datetime
    settlement_terms: str = Field(min_length=1)
    observed_at: datetime
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    supersedes_id: str | None = Field(default=None, max_length=128)

    @model_validator(mode="after")
    def valid_contract(self) -> ContractVersion:
        _require_aware(self.close_time, self.observed_at)
        if self.content_hash != contract_content_hash(self):
            raise ValueError("content_hash does not match material contract terms")
        return self


class UniverseDecision(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    scan_id: str = Field(min_length=1, max_length=128)
    contract_version_id: str = Field(min_length=1, max_length=128)
    included: bool
    reason_code: str = Field(min_length=1, max_length=64)
    reason_detail: str | None = None
    score_bps: BasisPoints | None = None
    decided_at: datetime

    @model_validator(mode="after")
    def valid_decision(self) -> UniverseDecision:
        _require_aware(self.decided_at)
        if not self.included and not self.reason_detail:
            raise ValueError("excluded markets require a reason detail")
        return self


class AlphaSignal(OracleModel):
    # Signals stored before rule-based strategies existed hash without the key.
    HASH_OMITTED_WHEN_NONE: ClassVar[frozenset[str]] = frozenset({"reason"})

    id: str = Field(min_length=1, max_length=128)
    mandate_id: str
    run_id: str
    strategy: StrategyId
    contract_version_id: str
    quote_reference: str
    probability_bps: BasisPoints
    interval_lower_bps: BasisPoints
    interval_upper_bps: BasisPoints
    side: OutcomeSide
    limit_price_units: PriceUnits
    fee_microdollars: NonNegativeMicrodollars
    point_edge_bps: int = Field(ge=-10_000, le=10_000)
    conservative_edge_bps: int = Field(ge=-10_000, le=10_000)
    reason: SignalReason | None = None
    created_at: datetime
    signal_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_signal(self) -> AlphaSignal:
        _require_aware(self.created_at)
        if not self.interval_lower_bps <= self.probability_bps <= self.interval_upper_bps:
            raise ValueError("signal probability must lie within its interval")
        if (self.reason is not None) is not (self.strategy is StrategyId.FAVORITE_BASELINE):
            raise ValueError("exactly the rule-based strategy carries a signal reason")
        _require_hash(self, "signal_hash")
        return self


class AllocationLine(OracleModel):
    signal_id: str
    quantity_units: QuantityUnits
    expected_profit_microdollars: Microdollars
    conservative_profit_microdollars: Microdollars
    worst_case_loss_microdollars: PositiveMicrodollars


class AllocationPlan(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    mandate_id: str
    strategy: StrategyId
    created_at: datetime
    lines: tuple[AllocationLine, ...]
    expected_profit_microdollars: Microdollars
    conservative_profit_microdollars: Microdollars
    reserved_microdollars: NonNegativeMicrodollars
    plan_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_plan(self) -> AllocationPlan:
        _require_aware(self.created_at)
        if len({line.signal_id for line in self.lines}) != len(self.lines):
            raise ValueError("allocation plan contains duplicate signals")
        if sum(line.expected_profit_microdollars for line in self.lines) != (
            self.expected_profit_microdollars
        ):
            raise ValueError("allocation point profit total is inconsistent")
        if sum(line.conservative_profit_microdollars for line in self.lines) != (
            self.conservative_profit_microdollars
        ):
            raise ValueError("allocation conservative profit total is inconsistent")
        _require_hash(self, "plan_hash")
        return self


class RiskViolation(OracleModel):
    code: str = Field(min_length=1, max_length=64)
    limit_microdollars: NonNegativeMicrodollars | None = None
    observed_microdollars: NonNegativeMicrodollars | None = None
    detail: str = Field(min_length=1)


class RiskDecision(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    allocation_plan_id: str
    disposition: RiskDisposition
    approved_quantity_units: NonNegativeQuantityUnits
    approved_reservation_microdollars: NonNegativeMicrodollars
    violations: tuple[RiskViolation, ...] = ()
    decided_at: datetime
    risk_state_version: PositiveVersion
    decision_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_risk_decision(self) -> RiskDecision:
        _require_aware(self.decided_at)
        approved = self.approved_quantity_units > 0
        if self.disposition is RiskDisposition.REJECTED and (
            approved or self.approved_reservation_microdollars or not self.violations
        ):
            raise ValueError("rejected risk decisions require zero approval and violations")
        if self.disposition is RiskDisposition.APPROVED and (not approved or self.violations):
            raise ValueError("approved risk decisions require quantity and no violations")
        if self.disposition is RiskDisposition.REDUCED and (not approved or not self.violations):
            raise ValueError("reduced risk decisions require quantity and violations")
        _require_hash(self, "decision_hash")
        return self


class OrderIntent(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    client_order_id: str = Field(min_length=1, max_length=128)
    mandate_id: str
    strategy: StrategyId
    allocation_plan_id: str
    risk_decision_id: str
    contract_version_id: str
    ticker: str
    side: OutcomeSide
    quantity_units: QuantityUnits
    limit_price_units: PriceUnits
    broker: BrokerId
    created_at: datetime
    mandate_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    intent_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_intent(self) -> OrderIntent:
        _require_aware(self.created_at)
        _require_hash(self, "intent_hash")
        return self


class OrderEvent(OracleModel):
    order_intent_id: str
    sequence: PositiveVersion
    kind: OrderEventKind
    occurred_at: datetime
    broker_order_id: str | None = None
    quantity_units: QuantityUnits | None = None
    price_units: PriceUnits | None = None
    detail: str | None = None
    previous_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    event_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_event(self) -> OrderEvent:
        _require_aware(self.occurred_at)
        if self.kind in {OrderEventKind.PARTIALLY_FILLED, OrderEventKind.FILLED} and (
            self.quantity_units is None or self.price_units is None
        ):
            raise ValueError("fill events require quantity and price")
        _require_hash(self, "event_hash")
        return self


class Fill(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    order_intent_id: str = Field(min_length=1, max_length=128)
    order_event_sequence: PositiveVersion
    broker_fill_id: str | None = Field(default=None, max_length=128)
    quantity_units: QuantityUnits
    price_units: PriceUnits
    principal_microdollars: NonNegativeMicrodollars
    fee_microdollars: NonNegativeMicrodollars
    filled_at: datetime

    @model_validator(mode="after")
    def exact_principal(self) -> Fill:
        _require_aware(self.filled_at)
        if self.principal_microdollars != principal_microdollars(
            self.price_units,
            self.quantity_units,
        ):
            raise ValueError("fill principal does not equal exact price times quantity")
        return self


class LedgerPosting(OracleModel):
    account: LedgerAccount
    amount_microdollars: Microdollars
    reference_type: str = Field(min_length=1, max_length=64)
    reference_id: str = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def nonzero(self) -> LedgerPosting:
        if self.amount_microdollars == 0:
            raise ValueError("ledger postings must be nonzero")
        return self


class LedgerTransaction(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    portfolio_id: str = Field(min_length=1, max_length=128)
    sequence: PositiveVersion
    occurred_at: datetime
    postings: tuple[LedgerPosting, ...] = Field(min_length=2)
    previous_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    transaction_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def balanced_and_hashed(self) -> LedgerTransaction:
        _require_aware(self.occurred_at)
        if sum(posting.amount_microdollars for posting in self.postings) != 0:
            raise ValueError("ledger transaction is not balanced")
        identities = {
            (
                posting.account,
                posting.reference_type,
                posting.reference_id,
                posting.amount_microdollars,
            )
            for posting in self.postings
        }
        if len(identities) != len(self.postings):
            raise ValueError("ledger transaction contains duplicate postings")
        _require_hash(self, "transaction_hash")
        return self


class Position(OracleModel):
    id: str
    portfolio_id: str
    mandate_id: str
    strategy: StrategyId
    contract_version_id: str
    side: OutcomeSide
    quantity_units: NonNegativeQuantityUnits
    cost_microdollars: NonNegativeMicrodollars
    fees_microdollars: NonNegativeMicrodollars
    as_of_ledger_sequence: NonNegativeQuantityUnits
    version: PositiveVersion


class Valuation(OracleModel):
    id: str
    position_id: str
    valued_at: datetime
    executable_exit_price_units: PriceUnits | None = None
    exit_fee_microdollars: NonNegativeMicrodollars = 0
    market_value_microdollars: NonNegativeMicrodollars
    unrealized_pnl_microdollars: Microdollars
    source_snapshot_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_valuation(self) -> Valuation:
        _require_aware(self.valued_at)
        if self.executable_exit_price_units is None and self.market_value_microdollars != 0:
            raise ValueError("missing executable exit requires a zero fail-closed value")
        return self


class SettlementVersion(OracleModel):
    id: str
    contract_version_id: str
    version: PositiveVersion
    result: SettlementResult
    payout_price_units: PriceUnits
    settled_at: datetime
    observed_at: datetime
    supersedes_id: str | None = None
    source_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_settlement(self) -> SettlementVersion:
        _require_aware(self.settled_at, self.observed_at)
        if self.observed_at < self.settled_at:
            raise ValueError("settlement cannot be observed before it occurs")
        return self


class ReconciliationRun(OracleModel):
    id: str
    broker: BrokerId
    started_at: datetime
    completed_at: datetime | None = None
    status: ReconciliationStatus
    checked_through: datetime | None = None
    mismatch_codes: tuple[str, ...] = ()
    detail: str | None = None

    @model_validator(mode="after")
    def valid_reconciliation(self) -> ReconciliationRun:
        _require_aware(self.started_at)
        if self.completed_at is None:
            raise ValueError("persisted reconciliation runs must be terminal")
        _require_aware(self.completed_at)
        if self.completed_at < self.started_at:
            raise ValueError("reconciliation completion predates its start")
        if self.status is ReconciliationStatus.MISMATCH and not self.mismatch_codes:
            raise ValueError("mismatch reconciliation requires mismatch codes")
        return self


class TradingAlert(OracleModel):
    id: str
    code: str
    severity: AlertSeverity
    status: AlertStatus
    created_at: datetime
    detail: str
    related_type: str | None = None
    related_id: str | None = None
    acknowledged_at: datetime | None = None
    resolved_at: datetime | None = None
    version: PositiveVersion

    @model_validator(mode="after")
    def valid_alert(self) -> TradingAlert:
        timestamps = tuple(
            value
            for value in (self.created_at, self.acknowledged_at, self.resolved_at)
            if value is not None
        )
        _require_aware(*timestamps)
        if self.status is AlertStatus.OPEN and (
            self.acknowledged_at is not None or self.resolved_at is not None
        ):
            raise ValueError("open alert cannot have terminal timestamps")
        if self.status is AlertStatus.ACKNOWLEDGED and self.acknowledged_at is None:
            raise ValueError("acknowledged alert requires acknowledgement time")
        if self.status is AlertStatus.RESOLVED and self.resolved_at is None:
            raise ValueError("resolved alert requires resolution time")
        return self


def hash_model(model: OracleModel, hash_field: str) -> str:
    payload = model.model_dump(mode="json")
    payload.pop(hash_field)
    _omit_unset(model, payload)
    return sha256_json(payload)


def _omit_unset(model: OracleModel, payload: dict[str, JsonValue]) -> None:
    """Drop declared None fields at every depth, so legacy stored records keep their hash."""
    for name in getattr(type(model), "HASH_OMITTED_WHEN_NONE", frozenset()):
        if payload.get(name, False) is None:
            del payload[name]
    for name in type(model).model_fields:
        child = getattr(model, name, None)
        nested = payload.get(name)
        if isinstance(child, OracleModel) and isinstance(nested, dict):
            _omit_unset(child, nested)


def contract_content_hash(contract: ContractVersion) -> str:
    return sha256_json(
        {
            "ticker": contract.ticker,
            "event_ticker": contract.event_ticker,
            "category": contract.category,
            "title": contract.title,
            "rules": contract.rules,
            "close_time": contract.close_time.isoformat(),
            "settlement_terms": contract.settlement_terms,
        }
    )


def _require_hash(model: OracleModel, hash_field: str) -> None:
    if getattr(model, hash_field) != hash_model(model, hash_field):
        raise ValueError(f"{hash_field} does not match immutable record contents")


def _require_aware(*values: datetime) -> None:
    if any(value.tzinfo is None or value.utcoffset() is None for value in values):
        raise ValueError("trading timestamps must include a UTC offset")


def json_metadata() -> dict[str, JsonValue]:
    return {
        "price": {"unit": "0.0001 USD", "scale": 10_000},
        "quantity": {"unit": "0.01 contract", "scale": 100},
        "accounting": {"unit": "microdollar", "scale": 1_000_000},
    }
