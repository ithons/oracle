from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field

from oracle.core.types import JsonValue, NonNegativeFloat, OracleModel, Probability, VisibilityPhase


class SiblingMarket(OracleModel):
    ticker: str
    title: str
    close_time: datetime | None = None


class MarketStatus(StrEnum):
    INITIALIZED = "initialized"
    INACTIVE = "inactive"
    ACTIVE = "active"
    CLOSED = "closed"
    DETERMINED = "determined"
    DISPUTED = "disputed"
    AMENDED = "amended"
    FINALIZED = "finalized"


class OrderbookLevel(OracleModel):
    price: Probability
    quantity: NonNegativeFloat


class OrderbookSnapshot(OracleModel):
    yes_bids: tuple[OrderbookLevel, ...] = ()
    no_bids: tuple[OrderbookLevel, ...] = ()


class PriceSnapshot(OracleModel):
    yes_bid: Probability | None = None
    yes_ask: Probability | None = None
    no_bid: Probability | None = None
    no_ask: Probability | None = None
    yes_bid_size: NonNegativeFloat | None = None
    yes_ask_size: NonNegativeFloat | None = None
    no_bid_size: NonNegativeFloat | None = None
    no_ask_size: NonNegativeFloat | None = None
    last_price: Probability | None = None
    volume: NonNegativeFloat | None = None
    open_interest: NonNegativeFloat | None = None
    # Retained for old snapshots only. Kalshi deprecated this field and it is not depth.
    liquidity: NonNegativeFloat | None = None
    raw_orderbook_hash: str | None = None


class KalshiMarket(OracleModel):
    ticker: str
    event_ticker: str | None = None
    series_ticker: str | None = None
    title: str
    subtitle: str | None = None
    yes_sub_title: str | None = None
    no_sub_title: str | None = None
    category: str | None = None
    rules_primary: str | None = None
    rules_secondary: str | None = None
    settlement_sources: tuple[str, ...] = ()
    close_time: datetime | None = None
    expected_expiration_time: datetime | None = None
    latest_expiration_time: datetime | None = None
    occurrence_datetime: datetime | None = None
    updated_time: datetime | None = None
    mve_collection_ticker: str | None = None
    mve_selected_legs: tuple[dict[str, JsonValue], ...] = ()
    is_provisional: bool = False
    market_type: str | None = None
    price_level_structure: str | None = None
    notional_value: NonNegativeFloat | None = None
    can_close_early: bool = False
    early_close_condition: str | None = None
    volume_24h: NonNegativeFloat | None = None
    status: MarketStatus | None = None
    result: str | None = None
    settlement_ts: datetime | None = None
    settlement_value: NonNegativeFloat | None = None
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
