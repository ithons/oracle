from __future__ import annotations

from decimal import Decimal

import pytest

from oracle.recommendation.fees import (
    CURRENT_KALSHI_FEE_SCHEDULE,
    FeeRole,
    KalshiMemberType,
)


def test_current_taker_fee_uses_requested_quantity_and_cent_ceiling() -> None:
    quote = CURRENT_KALSHI_FEE_SCHEDULE.quote(
        price=Decimal("0.50"),
        quantity=Decimal("100"),
    )

    assert quote.schedule_id == "kalshi_2026_02_05"
    assert quote.role is FeeRole.TAKER
    assert quote.trade_fee == Decimal("1.7500")
    assert quote.rounding_fee == Decimal("0.0000")
    assert quote.order_fee == Decimal("1.75")
    assert quote.fee_per_contract == Decimal("0.0175")


def test_current_fee_applies_series_multiplier_before_rounding() -> None:
    quote = CURRENT_KALSHI_FEE_SCHEDULE.quote(
        price=Decimal("0.40"),
        quantity=Decimal("5"),
        fee_multiplier=Decimal("0.5"),
    )

    assert quote.order_fee == Decimal("0.05")
    assert quote.fee_per_contract == Decimal("0.01")


def test_subpenny_fee_models_current_balance_rounding() -> None:
    non_direct = CURRENT_KALSHI_FEE_SCHEDULE.quote(
        price=Decimal("0.055"),
        quantity=Decimal("3"),
    )
    direct = CURRENT_KALSHI_FEE_SCHEDULE.quote(
        price=Decimal("0.055"),
        quantity=Decimal("3"),
        member_type=KalshiMemberType.DIRECT,
    )

    assert non_direct.trade_fee == Decimal("0.0110")
    assert non_direct.rounding_fee == Decimal("0.0040")
    assert non_direct.order_fee == Decimal("0.0150")
    assert direct.rounding_fee == Decimal("0.0000")
    assert direct.order_fee == Decimal("0.0110")


def test_fee_schedule_rejects_invalid_quantity() -> None:
    with pytest.raises(ValueError, match="quantity"):
        CURRENT_KALSHI_FEE_SCHEDULE.quote(
            price=Decimal("0.50"),
            quantity=Decimal("0"),
        )
