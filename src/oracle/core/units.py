from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Annotated

from pydantic import Field

SQLITE_INT64_MAX = 9_223_372_036_854_775_807
PRICE_SCALE = 10_000
QUANTITY_SCALE = 100
MICRODOLLAR_SCALE = 1_000_000
MAX_CONTRACT_QUANTITY_UNITS = SQLITE_INT64_MAX // PRICE_SCALE

PriceUnits = Annotated[int, Field(ge=0, le=PRICE_SCALE)]
QuantityUnits = Annotated[int, Field(ge=1, le=MAX_CONTRACT_QUANTITY_UNITS)]
NonNegativeQuantityUnits = Annotated[
    int,
    Field(ge=0, le=MAX_CONTRACT_QUANTITY_UNITS),
]
Microdollars = Annotated[
    int,
    Field(ge=-SQLITE_INT64_MAX, le=SQLITE_INT64_MAX),
]
NonNegativeMicrodollars = Annotated[int, Field(ge=0, le=SQLITE_INT64_MAX)]
PositiveMicrodollars = Annotated[int, Field(ge=1, le=SQLITE_INT64_MAX)]


def principal_microdollars(price: PriceUnits, quantity: QuantityUnits) -> int:
    value = price * quantity
    if value > SQLITE_INT64_MAX:
        raise OverflowError("contract principal exceeds SQLite integer range")
    return value


def price_to_decimal_string(value: PriceUnits) -> str:
    return _format_units(value, PRICE_SCALE, 4)


def quantity_to_decimal_string(value: NonNegativeQuantityUnits) -> str:
    return _format_units(value, QUANTITY_SCALE, 2)


def microdollars_to_decimal_string(value: Microdollars) -> str:
    return _format_units(value, MICRODOLLAR_SCALE, 6)


def parse_price_units(value: str) -> int:
    return _parse_units(value, PRICE_SCALE, 4, minimum=0, maximum=PRICE_SCALE)


def parse_quantity_units(value: str) -> int:
    return _parse_units(
        value,
        QUANTITY_SCALE,
        2,
        minimum=0,
        maximum=MAX_CONTRACT_QUANTITY_UNITS,
    )


def parse_microdollars(value: str) -> int:
    return _parse_units(
        value,
        MICRODOLLAR_SCALE,
        6,
        minimum=-SQLITE_INT64_MAX,
        maximum=SQLITE_INT64_MAX,
    )


def _format_units(value: int, scale: int, places: int) -> str:
    sign = "-" if value < 0 else ""
    magnitude = abs(value)
    whole, fraction = divmod(magnitude, scale)
    return f"{sign}{whole}.{fraction:0{places}d}"


def _parse_units(
    value: str,
    scale: int,
    places: int,
    *,
    minimum: int,
    maximum: int,
) -> int:
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError("fixed-point value must be a trimmed decimal string")
    if "e" in value.lower():
        raise ValueError("fixed-point value cannot use exponent notation")
    fraction = value.lstrip("-").partition(".")[2]
    if len(fraction) > places:
        raise ValueError(f"fixed-point value supports at most {places} decimal places")
    try:
        decimal = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("fixed-point value is not a decimal number") from exc
    if not decimal.is_finite():
        raise ValueError("fixed-point value must be finite")
    scaled = decimal * scale
    if scaled != scaled.to_integral_value():
        raise ValueError("fixed-point value cannot be represented exactly")
    units = int(scaled)
    if not minimum <= units <= maximum:
        raise ValueError("fixed-point value is outside the supported range")
    return units
