from __future__ import annotations

from datetime import datetime

from pydantic import Field

from oracle.core.types import JsonValue, NonNegativeFloat, OracleModel, Probability, VisibilityPhase


class SiblingMarket(OracleModel):
    ticker: str
    title: str
    close_time: datetime | None = None


class PriceSnapshot(OracleModel):
    yes_bid: Probability | None = None
    yes_ask: Probability | None = None
    no_bid: Probability | None = None
    no_ask: Probability | None = None
    last_price: Probability | None = None
    volume: NonNegativeFloat | None = None
    open_interest: NonNegativeFloat | None = None
    liquidity: NonNegativeFloat | None = None
    raw_orderbook_hash: str | None = None


class KalshiMarket(OracleModel):
    ticker: str
    event_ticker: str | None = None
    title: str
    subtitle: str | None = None
    category: str | None = None
    rules_primary: str | None = None
    rules_secondary: str | None = None
    settlement_sources: tuple[str, ...] = ()
    close_time: datetime | None = None
    expected_expiration_time: datetime | None = None
    latest_expiration_time: datetime | None = None
    sibling_markets: tuple[SiblingMarket, ...] = ()
    price_snapshot: PriceSnapshot | None = None
    raw: dict[str, JsonValue] = Field(default_factory=dict)


class ForecastQuestion(OracleModel):
    market_ticker: str
    event_ticker: str | None = None
    title: str
    proposition: str
    resolution_criteria: str
    settlement_sources: tuple[str, ...]
    close_time: datetime | None = None
    expected_expiration_time: datetime | None = None
    category: str | None = None
    domain_tags: tuple[str, ...] = ()
    sibling_markets: tuple[SiblingMarket, ...] = ()
    ambiguity_notes: tuple[str, ...] = ()
    visibility: VisibilityPhase = VisibilityPhase.BLIND
