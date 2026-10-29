from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, model_validator

from oracle.core.types import (
    JsonValue,
    NonNegativeFloat,
    OracleModel,
    PositiveFloat,
    Probability,
    RecommendationAction,
)
from oracle.venue.kalshi.fees import CURRENT_KALSHI_FEE_SCHEDULE, KalshiMemberType
from oracle.venue.kalshi.schemas import MarketStatus


class EdgeAuditRejectionReason(StrEnum):
    DATA_QUALITY_BLOCKED = "DATA_QUALITY_BLOCKED"
    NO_BELIEF_EDGE = "NO_BELIEF_EDGE"
    UNCERTAINTY_BLOCKED = "UNCERTAINTY_BLOCKED"
    SPREAD_FEE_BLOCKED = "SPREAD_FEE_BLOCKED"
    MISSING_EXECUTABLE_PRICE = "MISSING_EXECUTABLE_PRICE"
    MARKET_PULL_COLLAPSED_EDGE = "MARKET_PULL_COLLAPSED_EDGE"
    MARKET_NOT_ACTIVE = "MARKET_NOT_ACTIVE"
    STALE_QUOTE = "STALE_QUOTE"
    INSUFFICIENT_QUANTITY = "INSUFFICIENT_QUANTITY"


class RecommendationSide(StrEnum):
    YES = "YES"
    NO = "NO"


class ShadowPolicyId(StrEnum):
    CURRENT_CONSERVATIVE = "current_conservative"
    POINT_EDGE_ONLY = "point_edge_only"
    HALF_INTERVAL = "half_interval"
    RAW_BLIND_ONLY = "raw_blind_only"


class MarketReveal(OracleModel):
    market_ticker: str
    revealed_at: datetime
    quoted_at: datetime | None = None
    market_status: MarketStatus | None = None
    yes_bid: Probability | None = None
    yes_ask: Probability | None = None
    no_bid: Probability | None = None
    no_ask: Probability | None = None
    yes_bid_quantity: NonNegativeFloat | None = None
    yes_ask_quantity: NonNegativeFloat | None = None
    no_bid_quantity: NonNegativeFloat | None = None
    no_ask_quantity: NonNegativeFloat | None = None
    spread: NonNegativeFloat | None = None
    depth: NonNegativeFloat | None = None
    # Unknown unless a caller sets it: the fee depends on side, price and size,
    # so recommend() quotes it from the fee schedule. None keeps the
    # market-aware prompt from reading an unset field as a zero fee.
    fee_per_contract: NonNegativeFloat | None = None
    fee_multiplier: NonNegativeFloat = 1.0
    fee_schedule_id: str = CURRENT_KALSHI_FEE_SCHEDULE.schedule_id
    staleness_seconds: NonNegativeFloat = 0.0
    diagnostics: dict[str, JsonValue] = Field(default_factory=dict)


class RecommendationConfig(OracleModel):
    min_edge: Probability = 0.02
    uncertainty_buffer: Probability = 0.01
    order_quantity: PositiveFloat = 1.0
    max_quote_age_seconds: PositiveFloat = 60.0
    kalshi_member_type: KalshiMemberType = KalshiMemberType.NON_DIRECT


class SideEdgeAudit(OracleModel):
    side: RecommendationSide
    executable_price: Probability | None
    probability: Probability
    conservative_probability: Probability
    midpoint_price: Probability | None = None
    expected_edge: float | None
    conservative_edge: float | None
    break_even_probability: float | None
    actionable_probability: float | None
    available_quantity: NonNegativeFloat | None = None
    required_quantity: PositiveFloat
    trade_fee: NonNegativeFloat | None = None
    rounding_fee: NonNegativeFloat | None = None
    order_fee: NonNegativeFloat | None = None
    fee_per_contract: NonNegativeFloat | None = None
    market_active: bool = False
    quote_fresh: bool = False
    missing_executable_price: bool = False
    spread_fee_blocked: bool = False
    uncertainty_blocked: bool = False
    liquidity_blocked: bool = False
    point_edge_clears: bool = False
    conservative_edge_clears: bool = False


class ShadowPolicyResult(OracleModel):
    policy_id: ShadowPolicyId
    action: RecommendationAction
    side: RecommendationSide | None = None
    executable_price: Probability | None = None
    expected_edge: float | None = None
    conservative_edge: float | None = None
    primary_rejection_reason: EdgeAuditRejectionReason | None = None
    available: bool = True
    note: str | None = None


class TradeCandidate(OracleModel):
    action: RecommendationAction
    side: RecommendationSide
    executable_price: Probability
    probability: Probability
    conservative_probability: Probability
    point_edge: float
    conservative_edge: float
    conservative_shortfall: float
    uncertainty_gap: float
    break_even_probability: float
    actionable_probability: float
    uncertainty_rejected_counterfactual: bool = Field(
        default=True,
        validation_alias="paper_trade",
    )
    note: str


class EdgeAudit(OracleModel):
    primary_rejection_reason: EdgeAuditRejectionReason | None
    primary_blocked_side: RecommendationSide | None
    yes: SideEdgeAudit
    no: SideEdgeAudit
    shadow_policies: tuple[ShadowPolicyResult, ...]
    trade_candidate: TradeCandidate | None = None


class Recommendation(OracleModel):
    action: RecommendationAction
    executable_price: Probability | None
    expected_edge: float
    conservative_edge: float
    consensus_level: Probability
    liquidity_note: str | None = None
    diagnostics: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def no_edge_has_no_price(self) -> Recommendation:
        if self.action is RecommendationAction.NO_EDGE and self.executable_price is not None:
            raise ValueError("NO EDGE recommendations must not include an executable price")
        return self
