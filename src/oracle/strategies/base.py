"""The strategy output contract: direct order proposals and cancels of own resting orders."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from oracle.trading.schemas import OutcomeSide


class TimeInForce(StrEnum):
    IOC = "ioc"
    GTC = "gtc"
    GTD = "gtd"


@dataclass(frozen=True, slots=True)
class Leg:
    """A buy of one outcome side; selling YES is buying NO at the complement."""

    ticker: str
    side: OutcomeSide
    quantity_units: int
    limit_price_units: int

    def __post_init__(self) -> None:
        if self.quantity_units <= 0:
            raise ValueError("a leg needs a positive quantity")
        if not 0 < self.limit_price_units < 10_000:
            raise ValueError("a leg limit must lie strictly between 0 and 1")


@dataclass(frozen=True, slots=True)
class OrderProposal:
    legs: tuple[Leg, ...]
    time_in_force: TimeInForce
    post_only: bool
    expires_at: datetime | None
    rationale: str

    def __post_init__(self) -> None:
        if len(self.legs) != 1:
            raise ValueError("only single-leg proposals are supported")
        if self.post_only and self.time_in_force is TimeInForce.IOC:
            raise ValueError("an IOC order cannot be post-only")


@dataclass(frozen=True, slots=True)
class CancelRequest:
    client_order_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class StrategyOutput:
    proposals: tuple[OrderProposal, ...] = ()
    cancels: tuple[CancelRequest, ...] = ()
