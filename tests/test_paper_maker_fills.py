"""The paper maker fill model over recorded prints, and maker fees with order rounding."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from oracle.execution.paper_maker import MakerOrderView, maker_fills, trades_through
from oracle.marketdata.tape import TradePrint, parse_trades_page
from oracle.trading.schemas import OutcomeSide
from oracle.venue.kalshi.fees import FeePolicy, FeeType, fee_policy_from_metadata, taker_fee_steps
from tests.support.mention_fixtures import load, ticker


def _prints(suffix: str, start: str, end: str) -> tuple[TradePrint, ...]:
    prints, _ = parse_trades_page(load(f"trades_mention_{suffix}_history.json"))
    low = datetime.fromisoformat(start)
    high = datetime.fromisoformat(end)
    return tuple(
        sorted(
            (item for item in prints if low <= item.created_time < high),
            key=lambda item: (item.created_time, item.trade_id),
        )
    )


def _order(
    suffix: str,
    no_price: int,
    *,
    remaining: int = 1_000,
    posted: datetime = datetime(2026, 10, 29, 23, 39, tzinfo=UTC),
    until: datetime | None = None,
    side: OutcomeSide = OutcomeSide.NO,
) -> MakerOrderView:
    return MakerOrderView(
        ticker=ticker(suffix),
        side=side,
        limit_price_units=no_price,
        remaining_units=remaining,
        fillable_after=posted + timedelta(seconds=60),
        fillable_until=until,
    )


AMER = _prints("amer", "2026-10-29T23:40:00+00:00", "2026-10-29T23:48:00+00:00")


def test_a_print_at_our_own_price_never_fills() -> None:
    # A NO bid at .71 is a YES ask at .29; the 23:40:59 YES print at .29 is AT the quote.
    at_price = next(item for item in AMER if item.yes_price_units == 2_900)
    assert at_price.taker_outcome_side is OutcomeSide.YES
    assert not trades_through(_order("amer", 7_100), at_price)
    # One tick lower, the same print is strictly through.
    assert trades_through(_order("amer", 7_200), at_price)


def test_only_prints_strictly_through_fill_and_each_fills_its_own_size() -> None:
    fills = maker_fills(_order("amer", 7_100), AMER)
    # The 23:47:23 prints at .30 (0.65, then 29.00 by trade id) are through .29; the .28
    # prints are below it, and the 23:47:40 prints at .31 and .32 come after we are full.
    assert [(fill.trade.yes_price_units, fill.quantity_units) for fill in fills] == [
        (3_000, 65),
        (3_000, 935),
    ]
    assert all(fill.trade.created_time.minute == 47 for fill in fills)


def test_partial_fills_stop_at_the_resting_quantity() -> None:
    fills = maker_fills(_order("amer", 7_100, remaining=300), AMER)
    assert [fill.quantity_units for fill in fills] == [65, 235]


def test_no_fill_before_the_post_time_plus_one_poll() -> None:
    prints = _prints("2028", "2026-10-29T23:40:00+00:00", "2026-10-29T23:41:00+00:00")
    assert {item.created_time for item in prints} == {
        datetime(2026, 10, 29, 23, 40, 4, 34461, tzinfo=UTC)
    }
    early = maker_fills(
        _order("2028", 5_000, posted=datetime(2026, 10, 29, 23, 39, tzinfo=UTC)), prints
    )
    assert sum(fill.quantity_units for fill in early) == 1_000
    # Posted at 23:39:05, the order is fillable only after 23:40:05: the 23:40:04 prints miss.
    late = _order("2028", 5_000, posted=datetime(2026, 10, 29, 23, 39, 5, tzinfo=UTC))
    assert maker_fills(late, prints) == ()


def test_prints_at_or_after_the_pre_event_cutoff_never_fill() -> None:
    iran = _prints("iran", "2026-10-29T23:40:00+00:00", "2026-10-29T23:50:00+00:00")
    open_order = _order("iran", 1_600)
    assert [fill.quantity_units for fill in maker_fills(open_order, iran)] == [200, 200]
    cut = _order("iran", 1_600, until=datetime(2026, 10, 29, 23, 48, 52, 773152, tzinfo=UTC))
    assert maker_fills(cut, iran) == ()


def test_no_taker_prints_never_fill_a_no_bid_but_fill_a_yes_bid_through_them() -> None:
    iran = _prints("iran", "2026-10-29T23:41:48+00:00", "2026-10-29T23:41:49+00:00")
    assert {item.taker_outcome_side for item in iran} == {OutcomeSide.NO}
    assert maker_fills(_order("iran", 9_000), iran) == ()
    # A YES bid at .84 sits above the .83 and .82 YES bids those NO takers hit.
    yes_bid = _order("iran", 8_400, side=OutcomeSide.YES)
    assert [fill.quantity_units for fill in maker_fills(yes_bid, iran)] == [168, 373]


def test_block_trades_and_consumed_prints_never_fill() -> None:
    blocked = tuple(replace(item, is_block_trade=True) for item in AMER)
    assert maker_fills(_order("amer", 7_100), blocked) == ()
    used = frozenset(item.trade_id for item in AMER if item.count_units == 65)
    fills = maker_fills(_order("amer", 7_100), AMER, consumed=used)
    assert [fill.quantity_units for fill in fills] == [1_000]


def test_recorded_mention_series_charge_makers_nothing() -> None:
    series = load("series_vance_mention.json")["series"]
    assert isinstance(series, dict)
    policy = fee_policy_from_metadata({"event_ticker": "KXVANCEMENTION-26OCT29"}, series)
    assert policy.fee_type is FeeType.QUADRATIC
    assert policy.maker_multiplier == 0
    assert FeePolicy(FeeType.QUADRATIC_WITH_MAKER_FEES, Decimal(1), "x").maker_multiplier == (
        Decimal("0.25")
    )


def test_zero_maker_fee_still_pays_order_rounding_on_fractional_fills() -> None:
    # 0.65 x .71 = $0.4615 rounds to $0.47 (0.85c); 9.35 x .71 = $6.6385 rounds to $6.64
    # (0.15c). With no fee to rebate against, the accumulated cent stays withheld.
    steps = taker_fee_steps(((7_100, 65), (7_100, 935)), fee_multiplier=Decimal(0))
    assert [step.net_fee_microdollars for step in steps] == [8_500, 1_500]
    assert steps[-1].accumulator_after_microdollars == 10_000


def test_maker_fee_uses_the_accumulator_across_partial_fills() -> None:
    # quadratic_with_maker_fees: 0.25 x the taker table. Fill one, 2.42 at .50:
    # .07 x 2.42 x .25 x .25 = $0.0105875 -> $0.010588, balance -$1.220588 rounds to -$1.23
    # (rounding $0.009412): net $0.02. Fill two, 7.58: $0.033163, rounding $0.006837, the
    # accumulator reaches $0.016249 and rebates one cent: net $0.03. Together $0.05, the
    # same as one $10 fill ($0.04375 plus $0.00625 rounding).
    maker = FeePolicy(FeeType.QUADRATIC_WITH_MAKER_FEES, Decimal(1), "x").maker_multiplier
    split = taker_fee_steps(((5_000, 242), (5_000, 758)), fee_multiplier=maker)
    assert [step.trade_fee_microdollars for step in split] == [10_588, 33_163]
    assert [step.rebate_microdollars for step in split] == [0, 10_000]
    assert [step.net_fee_microdollars for step in split] == [20_000, 30_000]
    (whole,) = taker_fee_steps(((5_000, 1_000),), fee_multiplier=maker)
    assert whole.net_fee_microdollars == 50_000
