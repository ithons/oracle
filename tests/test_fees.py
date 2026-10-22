from __future__ import annotations

from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from oracle.recommendation.fees import (
    CURRENT_KALSHI_FEE_SCHEDULE,
    FeeRole,
    KalshiMemberType,
)
from oracle.trading.fees import (
    GENERAL_FEE_POLICY,
    FeeType,
    UnsupportedFeePolicyError,
    accumulate_order_rounding,
    fee_policy_from_metadata,
    incremental_taker_fees_microdollars,
    taker_fee_steps,
    taker_trade_fee_microdollars,
    taker_trade_fee_per_unit_microdollars,
)
from tests.support.kalshi_fixtures import load_fixture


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

    assert non_direct.trade_fee == Decimal("0.010915")
    assert non_direct.rounding_fee == Decimal("0.004085")
    assert non_direct.order_fee == Decimal("0.015")
    assert direct.rounding_fee == Decimal("0.000085")
    assert direct.order_fee == Decimal("0.011")


def test_trade_fee_rounds_up_to_six_decimals_as_in_kalshi_worked_example() -> None:
    # docs.kalshi.com/getting_started/fee_rounding: model fee $0.00363825 on -$0.055 revenue.
    quote = CURRENT_KALSHI_FEE_SCHEDULE.quote(price=Decimal("0.055"), quantity=Decimal("1"))

    assert quote.trade_fee == Decimal("0.003639")
    assert quote.rounding_fee == Decimal("0.001361")
    assert quote.order_fee == Decimal("0.005")


def test_fee_schedule_rejects_invalid_quantity() -> None:
    with pytest.raises(ValueError, match="quantity"):
        CURRENT_KALSHI_FEE_SCHEDULE.quote(
            price=Decimal("0.50"),
            quantity=Decimal("0"),
        )


def test_paper_fee_steps_match_the_kalshi_worked_example() -> None:
    (step,) = taker_fee_steps(((550, 100),))

    assert step.trade_fee_microdollars == 3_639
    assert step.rounding_fee_microdollars == 1_361
    assert step.net_fee_microdollars == 5_000


def test_accumulator_rebates_whole_quanta_like_the_kalshi_table() -> None:
    # Three fills each add $0.004 of rounding; the third carries enough fee for the rebate.
    steps = accumulate_order_rounding((6_000, 6_000, 6_000), (0, 0, 10_000))

    pre_rebate = [
        step.accumulator_before_microdollars + step.rounding_fee_microdollars for step in steps
    ]
    assert pre_rebate == [4_000, 8_000, 12_000]
    assert [step.rebate_microdollars for step in steps] == [0, 0, 10_000]
    assert steps[-1].accumulator_after_microdollars == 2_000


def test_rebate_is_capped_at_the_fill_fee_and_carried_forward() -> None:
    # The second fill reaches a full cent of accumulated rounding but only owes $0.005.
    steps = accumulate_order_rounding((5_000, 5_000, 1), (0, 0, 10_000))

    assert steps[1].rebate_microdollars == 0
    assert steps[1].accumulator_after_microdollars == 10_000
    assert steps[2].rebate_microdollars == 10_000
    assert all(step.net_fee_microdollars >= 0 for step in steps)


def test_direct_members_rebate_in_hundredth_cent_quanta() -> None:
    steps = accumulate_order_rounding(
        (50, 50, 50), (0, 0, 200), balance_quantum_microdollars=100
    )

    assert [step.rebate_microdollars for step in steps] == [0, 0, 100]
    assert steps[-1].accumulator_after_microdollars == 50


@given(
    st.lists(
        st.tuples(st.integers(min_value=1, max_value=9_999), st.integers(1, 5_000)),
        min_size=1,
        max_size=6,
    ),
    st.booleans(),
)
def test_fragmented_fractional_fills_never_produce_negative_fees(
    fills: list[tuple[int, int]],
    purchase: bool,
) -> None:
    steps = taker_fee_steps(tuple(fills), purchase=purchase)

    assert all(step.net_fee_microdollars >= 0 for step in steps)
    assert all(step.rebate_microdollars % 10_000 == 0 for step in steps)
    trade = sum(step.trade_fee_microdollars for step in steps)
    total = sum(step.net_fee_microdollars for step in steps)
    assert total == trade + steps[-1].accumulator_after_microdollars


def test_per_contract_gate_fee_excludes_single_fill_cent_rounding() -> None:
    # A lone one-contract fill at $0.455 pays $0.025 after cent alignment; sized orders
    # converge to the $0.017359 model fee per contract.
    assert incremental_taker_fees_microdollars(((4_550, 100),)) == (25_000,)
    assert taker_trade_fee_microdollars(4_550, 100, Decimal(1)) == 17_359


def test_per_unit_trade_fee_is_the_rounded_up_model_fee() -> None:
    assert taker_trade_fee_per_unit_microdollars(5_000, Decimal(1)) == 175
    assert taker_trade_fee_per_unit_microdollars(5_000, Decimal("0.5")) == 88
    assert taker_trade_fee_per_unit_microdollars(5_000, Decimal(0)) == 0


def test_fee_policy_reads_recorded_series_and_event_overrides() -> None:
    series = load_fixture("series_nba_game.json")["series"]
    event = load_fixture("event_nba_game_plain.json")["event"]
    assert isinstance(series, dict) and isinstance(event, dict)

    policy = fee_policy_from_metadata(event, series)
    assert policy.fee_type is FeeType.QUADRATIC_WITH_MAKER_FEES
    assert policy.taker_multiplier == Decimal(1)
    assert policy.maker_multiplier == Decimal("0.25")
    assert policy.source == "series:KXNBAGAME"

    overridden = fee_policy_from_metadata(
        {**event, "fee_type_override": "quadratic", "fee_multiplier_override": 0.5},
        series,
    )
    assert overridden.fee_type is FeeType.QUADRATIC
    assert overridden.taker_multiplier == Decimal("0.5")
    assert overridden.maker_multiplier == 0
    assert overridden.source == "event:KXNBAGAME-26OCT22CLEPHI"
    assert fee_policy_from_metadata(event, None) == GENERAL_FEE_POLICY


def test_flat_and_unknown_fee_types_fail_closed() -> None:
    series = load_fixture("series_nba_game.json")["series"]
    assert isinstance(series, dict)

    flat = fee_policy_from_metadata({}, {**series, "fee_type": "flat"})
    with pytest.raises(UnsupportedFeePolicyError, match="flat"):
        _ = flat.taker_multiplier
    with pytest.raises(UnsupportedFeePolicyError, match="unknown"):
        fee_policy_from_metadata({}, {**series, "fee_type": "tiered"})
