from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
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
        coefficient = self.taker_coefficient if role is FeeRole.TAKER else self.maker_coefficient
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


_PRICE_SCALE = Decimal(10_000)
_QUANTITY_SCALE = Decimal(100)
_MICRODOLLAR_SCALE = Decimal(1_000_000)
NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS = 10_000


class FeeType(StrEnum):
    """Kalshi series fee structures (FeeType in docs.kalshi.com/openapi.yaml)."""

    QUADRATIC = "quadratic"
    QUADRATIC_WITH_MAKER_FEES = "quadratic_with_maker_fees"
    QUADRATIC_WITH_COMBO_MAKER_FEES = "quadratic_with_combo_maker_fees"
    FLAT = "flat"


class UnsupportedFeePolicyError(ValueError):
    pass


# Kalshi's Series.fee_type doc: maker fees are the taker formula scaled by 0.25, or by 0.5 for
# the combo variant; plain quadratic series charge no maker fee.
_MAKER_SCALE = {
    FeeType.QUADRATIC: Decimal(0),
    FeeType.QUADRATIC_WITH_MAKER_FEES: Decimal("0.25"),
    FeeType.QUADRATIC_WITH_COMBO_MAKER_FEES: Decimal("0.5"),
}


@dataclass(frozen=True, slots=True)
class FeePolicy:
    fee_type: FeeType
    multiplier: Decimal
    source: str

    def __post_init__(self) -> None:
        if not self.multiplier.is_finite() or self.multiplier < 0:
            raise UnsupportedFeePolicyError("fee multiplier must be finite and non-negative")

    @property
    def taker_multiplier(self) -> Decimal:
        """Multiplier on the general taker table; flat fees use a table Oracle does not model."""
        if self.fee_type is FeeType.FLAT:
            raise UnsupportedFeePolicyError(f"flat Kalshi fees are not modeled ({self.source})")
        return self.multiplier

    @property
    def maker_multiplier(self) -> Decimal:
        if self.fee_type is FeeType.FLAT:
            raise UnsupportedFeePolicyError(f"flat Kalshi fees are not modeled ({self.source})")
        return self.multiplier * _MAKER_SCALE[self.fee_type]

    def describe(self) -> str:
        return f"fee_type={self.fee_type.value} fee_multiplier={self.multiplier} {self.source}"


GENERAL_FEE_POLICY = FeePolicy(FeeType.QUADRATIC, Decimal(1), "general_schedule")


def fee_policy_from_metadata(
    event: Mapping[str, object],
    series: Mapping[str, object] | None,
) -> FeePolicy:
    """Resolve the fee policy for an event's markets.

    An event override takes precedence over its series; a cleared override is null.
    """
    override_type = event.get("fee_type_override")
    override_multiplier = event.get("fee_multiplier_override")
    event_ticker = event.get("event_ticker")
    if override_type is not None or override_multiplier is not None:
        base = _series_policy(series) if series is not None else GENERAL_FEE_POLICY
        return FeePolicy(
            fee_type=(_fee_type(override_type) if override_type is not None else base.fee_type),
            multiplier=(
                _multiplier(override_multiplier)
                if override_multiplier is not None
                else base.multiplier
            ),
            source=f"event:{event_ticker}",
        )
    if series is None:
        return GENERAL_FEE_POLICY
    return _series_policy(series)


def _series_policy(series: Mapping[str, object]) -> FeePolicy:
    raw_type = series.get("fee_type")
    raw_multiplier = series.get("fee_multiplier")
    return FeePolicy(
        fee_type=_fee_type(raw_type) if raw_type is not None else FeeType.QUADRATIC,
        multiplier=_multiplier(raw_multiplier) if raw_multiplier is not None else Decimal(1),
        source=f"series:{series.get('ticker')}",
    )


def _fee_type(value: object) -> FeeType:
    try:
        return FeeType(str(value))
    except ValueError as exc:
        raise UnsupportedFeePolicyError(f"unknown Kalshi fee_type {value!r}") from exc


def _multiplier(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise UnsupportedFeePolicyError(f"Kalshi fee multiplier is not numeric: {value!r}")
    try:
        multiplier = Decimal(str(value))
    except InvalidOperation as exc:
        raise UnsupportedFeePolicyError(f"Kalshi fee multiplier is not numeric: {value!r}") from exc
    if not multiplier.is_finite() or multiplier < 0:
        raise UnsupportedFeePolicyError("Kalshi fee multiplier must be finite and non-negative")
    return multiplier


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
    balance_quantum_microdollars: int = NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS,
    purchase: bool = True,
) -> tuple[OrderFeeStep, ...]:
    if fee_multiplier < 0 or not fee_multiplier.is_finite():
        raise ValueError("fee multiplier must be finite and non-negative")
    trade_fees = tuple(
        _trade_fee_microdollars(price, quantity, fee_multiplier) for price, quantity in fills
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
    balance_quantum_microdollars: int = NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS,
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


def taker_order_cost_microdollars(
    fills: tuple[tuple[int, int], ...],
    *,
    fee_multiplier: Decimal = Decimal(1),
) -> int:
    """Principal plus net fees of a purchase that crosses `fills` in order, as one order."""
    fees = incremental_taker_fees_microdollars(fills, fee_multiplier=fee_multiplier)
    return sum(_principal(price, quantity) for price, quantity in fills) + sum(fees)


def taker_trade_fee_microdollars(
    price_units: int,
    quantity_units: int,
    fee_multiplier: Decimal,
) -> int:
    """Model fee of one fill rounded up to $0.000001, before any balance rounding."""
    return _trade_fee_microdollars(price_units, quantity_units, fee_multiplier)


def taker_trade_fee_per_unit_microdollars(price_units: int, fee_multiplier: Decimal) -> int:
    """Model fee for one 0.01-contract unit, rounded up, without balance rounding.

    Balance rounding is an order-level cent alignment, not a per-contract cost, so quoting it
    on a single contract overstates the marginal fee of any sized order.
    """
    if not 0 <= price_units <= 10_000:
        raise ValueError("fee price uses invalid fixed-point units")
    price = Decimal(price_units) / _PRICE_SCALE
    raw = (
        CURRENT_KALSHI_FEE_SCHEDULE.taker_coefficient
        * price
        * (Decimal(1) - price)
        * fee_multiplier
        * _MICRODOLLAR_SCALE
        / _QUANTITY_SCALE
    )
    return int(raw.to_integral_value(rounding=ROUND_CEILING))


def accumulate_order_rounding(
    principal_microdollars: tuple[int, ...],
    trade_fee_microdollars: tuple[int, ...],
    *,
    balance_quantum_microdollars: int = NON_DIRECT_BALANCE_QUANTUM_MICRODOLLARS,
    purchase: bool = True,
) -> tuple[OrderFeeStep, ...]:
    """Apply Kalshi's per-order rounding accumulator (docs.kalshi.com fee_rounding).

    Accumulated rounding is rebated in whole balance quanta, capped so a fill's net fee never
    goes negative; whatever the cap withholds stays in the accumulator for later fills.
    """
    if len(principal_microdollars) != len(trade_fee_microdollars):
        raise ValueError("principal and fee sequences must have equal length")
    if balance_quantum_microdollars <= 0:
        raise ValueError("balance quantum must be positive")
    quantum = balance_quantum_microdollars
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
        rounding_fee = balance_change - (balance_change // quantum) * quantum
        before = accumulator
        pre_rebate = before + rounding_fee
        gross_fee = trade_fee + rounding_fee
        rebate = min(pre_rebate // quantum, gross_fee // quantum) * quantum
        accumulator = pre_rebate - rebate
        steps.append(
            OrderFeeStep(
                trade_fee_microdollars=trade_fee,
                rounding_fee_microdollars=rounding_fee,
                rebate_microdollars=rebate,
                accumulator_before_microdollars=before,
                accumulator_after_microdollars=accumulator,
                net_fee_microdollars=gross_fee - rebate,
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
