from __future__ import annotations

from datetime import datetime

from pydantic import Field, model_validator

from oracle.core.types import (
    JsonValue,
    NonNegativeFloat,
    OracleModel,
    Probability,
    RecommendationAction,
)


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
