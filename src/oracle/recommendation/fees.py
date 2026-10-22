from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from enum import StrEnum


class FeeRole(StrEnum):
    TAKER = "taker"
    MAKER = "maker"


class KalshiMemberType(StrEnum):
    NON_DIRECT = "non_direct"
    DIRECT = "direct"


@dataclass(frozen=True)
class FeeQuote:
    schedule_id: str
    role: FeeRole
    member_type: KalshiMemberType
    trade_fee: Decimal
    rounding_fee: Decimal
    order_fee: Decimal
    fee_per_contract: Decimal


@dataclass(frozen=True)
class KalshiFeeSchedule:
    schedule_id: str
    effective_date: date
    taker_coefficient: Decimal
    maker_coefficient: Decimal
    trade_fee_quantum: Decimal
    direct_balance_quantum: Decimal
    non_direct_balance_quantum: Decimal

    def quote(
        self,
        *,
        price: Decimal,
        quantity: Decimal,
        fee_multiplier: Decimal = Decimal(1),
        role: FeeRole = FeeRole.TAKER,
        member_type: KalshiMemberType = KalshiMemberType.NON_DIRECT,
    ) -> FeeQuote:
        _validate_inputs(price=price, quantity=quantity, fee_multiplier=fee_multiplier)
        coefficient = (
            self.taker_coefficient if role is FeeRole.TAKER else self.maker_coefficient
        )
        raw_fee = coefficient * quantity * price * (Decimal(1) - price) * fee_multiplier
        trade_fee = raw_fee.quantize(self.trade_fee_quantum, rounding=ROUND_CEILING)
        balance_quantum = (
            self.direct_balance_quantum
            if member_type is KalshiMemberType.DIRECT
            else self.non_direct_balance_quantum
        )
        # Fill fragmentation is unknowable before placement, so quote one equivalent fill.
        revenue = -(price * quantity)
        balance_change = revenue - trade_fee
        rounded_balance_change = balance_change.quantize(
            balance_quantum,
            rounding=ROUND_FLOOR,
        )
        rounding_fee = balance_change - rounded_balance_change
        order_fee = trade_fee + rounding_fee
        return FeeQuote(
            schedule_id=self.schedule_id,
            role=role,
            member_type=member_type,
            trade_fee=trade_fee,
            rounding_fee=rounding_fee,
            order_fee=order_fee,
            fee_per_contract=order_fee / quantity,
        )


KALSHI_FEE_SCHEDULE_2026_02_05 = KalshiFeeSchedule(
    schedule_id="kalshi_2026_02_05",
    effective_date=date(2026, 2, 5),
    taker_coefficient=Decimal("0.07"),
    maker_coefficient=Decimal("0.0175"),
    # docs.kalshi.com/getting_started/fee_rounding: the model fee is rounded up to $0.000001.
    trade_fee_quantum=Decimal("0.000001"),
    direct_balance_quantum=Decimal("0.0001"),
    non_direct_balance_quantum=Decimal("0.01"),
)

CURRENT_KALSHI_FEE_SCHEDULE = KALSHI_FEE_SCHEDULE_2026_02_05


def _validate_inputs(
    *,
    price: Decimal,
    quantity: Decimal,
    fee_multiplier: Decimal,
) -> None:
    if not price.is_finite() or not Decimal(0) <= price <= Decimal(1):
        raise ValueError("price must be finite and between zero and one")
    if not quantity.is_finite() or quantity <= 0:
        raise ValueError("quantity must be finite and positive")
    if not fee_multiplier.is_finite() or fee_multiplier < 0:
        raise ValueError("fee_multiplier must be finite and non-negative")
