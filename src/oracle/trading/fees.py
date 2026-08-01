from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_CEILING, Decimal

from oracle.recommendation.fees import CURRENT_KALSHI_FEE_SCHEDULE

_PRICE_SCALE = Decimal(10_000)
_QUANTITY_SCALE = Decimal(100)
_MICRODOLLAR_SCALE = Decimal(1_000_000)
_REBATE_THRESHOLD_MICRODOLLARS = 10_000


@dataclass(frozen=True, slots=True)
class OrderFeeStep:
    trade_fee_microdollars: int
    rounding_fee_microdollars: int
    rebate_microdollars: int
    accumulator_before_microdollars: int
    accumulator_after_microdollars: int
    net_fee_microdollars: int


def taker_fee_steps(
    fills: tuple[tuple[int, int], ...],
    *,
    fee_multiplier: Decimal = Decimal(1),
    balance_quantum_microdollars: int = 10_000,
    purchase: bool = True,
) -> tuple[OrderFeeStep, ...]:
    if fee_multiplier < 0 or not fee_multiplier.is_finite():
        raise ValueError("fee multiplier must be finite and non-negative")
    trade_fees = tuple(
        _trade_fee_microdollars(price, quantity, fee_multiplier)
        for price, quantity in fills
    )
    principals = tuple(_principal(price, quantity) for price, quantity in fills)
    return accumulate_order_rounding(
        principals,
        trade_fees,
        balance_quantum_microdollars=balance_quantum_microdollars,
        purchase=purchase,
    )


def incremental_taker_fees_microdollars(
    fills: tuple[tuple[int, int], ...],
    *,
    fee_multiplier: Decimal = Decimal(1),
    balance_quantum_microdollars: int = 10_000,
    purchase: bool = True,
) -> tuple[int, ...]:
    return tuple(
        step.net_fee_microdollars
        for step in taker_fee_steps(
            fills,
            fee_multiplier=fee_multiplier,
            balance_quantum_microdollars=balance_quantum_microdollars,
            purchase=purchase,
        )
    )


def accumulate_order_rounding(
    principal_microdollars: tuple[int, ...],
    trade_fee_microdollars: tuple[int, ...],
    *,
    balance_quantum_microdollars: int = 10_000,
    purchase: bool = True,
) -> tuple[OrderFeeStep, ...]:
    if len(principal_microdollars) != len(trade_fee_microdollars):
        raise ValueError("principal and fee sequences must have equal length")
    if balance_quantum_microdollars <= 0:
        raise ValueError("balance quantum must be positive")
    accumulator = 0
    steps: list[OrderFeeStep] = []
    for principal, trade_fee in zip(
        principal_microdollars,
        trade_fee_microdollars,
        strict=True,
    ):
        if principal < 0 or trade_fee < 0:
            raise ValueError("principal and trade fee must be non-negative")
        balance_change = -principal - trade_fee if purchase else principal - trade_fee
        rounded_change = (
            balance_change // balance_quantum_microdollars
        ) * balance_quantum_microdollars
        rounding_fee = balance_change - rounded_change
        before = accumulator
        pre_rebate = before + rounding_fee
        rebate = (
            _REBATE_THRESHOLD_MICRODOLLARS
            if pre_rebate > _REBATE_THRESHOLD_MICRODOLLARS
            else 0
        )
        accumulator = pre_rebate - rebate
        net_fee = trade_fee + rounding_fee - rebate
        if net_fee < 0:
            raise ValueError("order fee accumulator produced a negative fill fee")
        steps.append(
            OrderFeeStep(
                trade_fee_microdollars=trade_fee,
                rounding_fee_microdollars=rounding_fee,
                rebate_microdollars=rebate,
                accumulator_before_microdollars=before,
                accumulator_after_microdollars=accumulator,
                net_fee_microdollars=net_fee,
            )
        )
    return tuple(steps)


def _trade_fee_microdollars(
    price_units: int,
    quantity_units: int,
    fee_multiplier: Decimal,
) -> int:
    if not 0 <= price_units <= 10_000 or quantity_units <= 0:
        raise ValueError("fee fill uses invalid fixed-point units")
    price = Decimal(price_units) / _PRICE_SCALE
    quantity = Decimal(quantity_units) / _QUANTITY_SCALE
    raw = (
        CURRENT_KALSHI_FEE_SCHEDULE.taker_coefficient
        * quantity
        * price
        * (Decimal(1) - price)
        * fee_multiplier
    )
    trade_fee = raw.quantize(
        CURRENT_KALSHI_FEE_SCHEDULE.trade_fee_quantum,
        rounding=ROUND_CEILING,
    )
    return _microdollars(trade_fee)


def _principal(price_units: int, quantity_units: int) -> int:
    if not 0 <= price_units <= 10_000 or quantity_units <= 0:
        raise ValueError("fee fill uses invalid fixed-point units")
    return price_units * quantity_units


def _microdollars(value: Decimal) -> int:
    scaled = value * _MICRODOLLAR_SCALE
    if scaled != scaled.to_integral_value():
        raise ValueError("fee cannot be represented in integer microdollars")
    return int(scaled)
