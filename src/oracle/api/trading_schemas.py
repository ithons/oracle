from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, Field

from oracle.core.types import OracleModel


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
    strategy: str | None
    feed_observed_at: AwareDatetime | None
    feed_age_seconds: str | None
    cash: str | None
    reserved_cash: str
    open_exposure: str
    equity: str | None
    drawdown_bps: str
    risk_halted: bool
    emergency_stopped: bool
    open_alerts: int = Field(ge=0)
    units: TradingUnitsPayload = TradingUnitsPayload()


class EmergencyStopRequest(OracleModel):
    expected_version: int = Field(ge=1)
    idempotency_key: str = Field(min_length=8, max_length=128)
