from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, model_validator

from oracle.core.types import (
    JsonValue,
    NonNegativeFloat,
    OracleModel,
    Probability,
    RecommendationAction,
)


class EdgeAuditRejectionReason(StrEnum):
    NO_BELIEF_EDGE = "NO_BELIEF_EDGE"
    UNCERTAINTY_BLOCKED = "UNCERTAINTY_BLOCKED"
    SPREAD_FEE_BLOCKED = "SPREAD_FEE_BLOCKED"
    LIQUIDITY_BLOCKED = "LIQUIDITY_BLOCKED"
    MISSING_EXECUTABLE_PRICE = "MISSING_EXECUTABLE_PRICE"
    MARKET_PULL_COLLAPSED_EDGE = "MARKET_PULL_COLLAPSED_EDGE"


class RecommendationSide(StrEnum):
    YES = "YES"
    NO = "NO"


class ShadowPolicyId(StrEnum):
    CURRENT_CONSERVATIVE = "current_conservative"
    POINT_EDGE_ONLY = "point_edge_only"
    HALF_INTERVAL = "half_interval"
    RAW_BLIND_ONLY = "raw_blind_only"
    NO_DEPTH_ALLOWED = "no_depth_allowed"


class MarketReveal(OracleModel):
    market_ticker: str
    revealed_at: datetime
    yes_bid: Probability | None = None
    yes_ask: Probability | None = None
    no_bid: Probability | None = None
    no_ask: Probability | None = None
    spread: NonNegativeFloat | None = None
    depth: NonNegativeFloat | None = None
    fee_per_contract: NonNegativeFloat = 0.0
    staleness_seconds: NonNegativeFloat = 0.0
    diagnostics: dict[str, JsonValue] = Field(default_factory=dict)


class RecommendationConfig(OracleModel):
    min_edge: Probability = 0.02
    uncertainty_buffer: Probability = 0.01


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
    paper_trade: bool = True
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
    confidence: Probability
    liquidity_note: str | None = None
    diagnostics: dict[str, JsonValue] = Field(default_factory=dict)

    @model_validator(mode="after")
    def no_edge_has_no_price(self) -> Recommendation:
        if self.action is RecommendationAction.NO_EDGE and self.executable_price is not None:
            raise ValueError("NO EDGE recommendations must not include an executable price")
        return self
