from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

from sqlalchemy import select

from oracle.core.types import JsonValue
from oracle.persistence.models import (
    DecisionRecentMoveRow,
    ForecastTriageRow,
    PositionRuleRiskRow,
)
from oracle.services.campaign_decisions import (
    CampaignDecisionService,
    effective_risk_caps,
    record_position_rule_risk,
)
from oracle.services.campaign_reporting import RISK_VIOLATION_LABELS
from oracle.trading.recent_moves import measure_recent_moves
from oracle.trading.schemas import (
    CampaignMandate,
    ForecastPolicy,
    OutcomeSide,
    RiskDisposition,
    SignalReason,
    StrategyId,
    StrategyRules,
    hash_model,
)
from oracle.venue.kalshi.candles import MidSource, candle_mid, mid_at, parse_candles
from tests.support.kalshi_fixtures import RecordedKalshi, load_fixture
from tests.test_campaign_trading_math import _harness
from tests.test_campaign_universe import _mandate

_HOURLY = "KXHIGHNY-26OCT30-T69"
# The last hourly candle of the recorded response closed at this instant.
_HOURLY_END = datetime.fromtimestamp(1_793_314_800, tz=UTC)


def _hourly() -> dict[str, JsonValue]:
    return load_fixture("candlesticks_batch_hourly.json")


def _rules_mandate(
    rules: StrategyRules, *, policy: ForecastPolicy | None = None
) -> CampaignMandate:
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    draft = legacy.model_copy(
        update={"strategy_rules": rules, "forecast_policy": policy, "mandate_hash": "0" * 64}
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def test_recorded_candles_parse_to_quote_mids_and_last_trades() -> None:
    candles = parse_candles(_hourly(), _HOURLY)

    assert len(candles) == 6
    assert (candles[0].yes_bid_units, candles[0].yes_ask_units) == (6_000, 6_100)
    assert candles[0].last_trade_units == 6_200
    assert mid_at(candles, _HOURLY_END).units == 6_550
    assert mid_at(candles, candles[0].end - timedelta(seconds=1)).source is MidSource.MISSING
    # A quiet minute carries only the previous trade.
    minute = parse_candles(load_fixture("candlesticks_batch_minute.json"), _HOURLY)
    assert minute[0].last_trade_units == 6_600
    assert parse_candles(_hourly(), "KX-OTHER") == ()


def test_a_wide_recorded_spread_falls_back_to_the_last_trade() -> None:
    payload = load_fixture("candlesticks_batch_wide_spread.json")
    (candle, *_) = parse_candles(payload, "KXBILLBOARDRUNNERUPSONG-26SEP05-BOS")

    # Bid 0.55 and ask 0.85 are 30 cents apart; the last trade printed at 0.35.
    assert candle_mid(candle).units == 3_500
    assert candle_mid(candle).source is MidSource.LAST_TRADE
    assert candle_mid(candle, max_spread_units=3_000).units == 7_000


def test_recent_moves_and_the_blocking_horizon_by_hand() -> None:
    moves = measure_recent_moves(parse_candles(_hourly(), _HOURLY), now=_HOURLY_END)

    # Mids 6550 now, 6550 one hour back, 6450 three hours back; six hours predates the data.
    assert moves.moves_units == {"1h": 0, "3h": 100, "6h": None}
    early = _HOURLY_END - timedelta(hours=4)
    late = _HOURLY_END - timedelta(hours=2)
    # Buying NO fades the 1-cent rise; buying YES rides it.
    assert moves.blocking_horizon(side=OutcomeSide.NO, forecast_at=early, threshold_units=100) == (
        "3h"
    )
    assert moves.blocking_horizon(side=OutcomeSide.YES, forecast_at=early, threshold_units=100) is (
        None
    )
    # A forecast made after the move began saw it.
    assert moves.blocking_horizon(side=OutcomeSide.NO, forecast_at=late, threshold_units=100) is (
        None
    )
    assert moves.blocking_horizon(side=OutcomeSide.NO, forecast_at=early, threshold_units=101) is (
        None
    )


async def test_an_llm_buy_against_a_recent_move_is_rejected_and_recorded() -> None:
    recorded = RecordedKalshi()
    recorded.candles = _hourly()
    mandate = _rules_mandate(StrategyRules(recent_move_threshold_units=100))
    harness = await _harness(recorded, mandate=mandate)
    service = CampaignDecisionService(
        session_factory=harness.factory, market_client=harness.client, clock=lambda: _HOURLY_END
    )
    against = harness.add_signal(
        "signal-fade", limit=5_900, lower=2_500, probability=3_000, side=OutcomeSide.NO
    )
    along = harness.add_signal("signal-ride", limit=4_200, lower=5_500, probability=6_000)

    faded = await service.decide(mandate=mandate, signal_id=against)
    ridden = await service.decide(mandate=mandate, signal_id=along)

    assert faded is not None and ridden is not None
    assert faded.risk.disposition is RiskDisposition.REJECTED
    assert [violation.code for violation in faded.risk.violations] == ["against_recent_move"]
    assert faded.intent is None
    assert ridden.intent is not None
    with harness.factory() as session:
        rows = {row.signal_id: row for row in session.scalars(select(DecisionRecentMoveRow))}
    assert rows[against].blocked and rows[against].blocking_horizon == "3h"
    assert (rows[against].move_1h_units, rows[against].move_3h_units) == (0, 100)
    assert rows[against].move_6h_units is None
    assert not rows[along].blocked
    assert "against_recent_move" in RISK_VIOLATION_LABELS


async def test_the_baseline_is_never_checked_for_recent_moves() -> None:
    recorded = RecordedKalshi()
    recorded.candles = _hourly()
    rules = StrategyRules(
        recent_move_threshold_units=100,
        favorite_min_price_units=5_000,
        favorite_max_price_units=9_500,
    )
    mandate = _rules_mandate(rules)
    harness = await _harness(recorded, mandate=mandate)
    service = CampaignDecisionService(
        session_factory=harness.factory, market_client=harness.client, clock=lambda: _HOURLY_END
    )
    signal = harness.add_signal(
        "signal-favorite",
        limit=5_900,
        lower=4_100,
        probability=4_100,
        side=OutcomeSide.NO,
        strategy=StrategyId.FAVORITE_BASELINE,
        reason=SignalReason.FAVORITE_BAND,
    )

    decision = await service.decide(mandate=mandate, signal_id=signal)

    assert decision is not None
    assert "against_recent_move" not in {violation.code for violation in decision.risk.violations}
    assert not any("candlesticks" in request.url.path for request in recorded.requests)


def _wide_book() -> dict[str, JsonValue]:
    # YES bid 0.20 under a 0.42 ask: a 22-cent spread.
    return cast(
        dict[str, JsonValue],
        {
            "orderbook_fp": {
                "yes_dollars": [["0.2000", "100.00"]],
                "no_dollars": [["0.5800", "100.00"]],
            }
        },
    )


async def test_a_wide_book_is_refused_for_every_taker_strategy() -> None:
    recorded = RecordedKalshi()
    recorded.orderbook = _wide_book()
    rules = StrategyRules(max_entry_spread_units=1_000, favorite_min_price_units=4_000)
    mandate = _rules_mandate(rules)
    harness = await _harness(recorded, mandate=mandate)
    llm = harness.add_signal("signal-llm", limit=4_200, lower=5_500, probability=6_000)
    favorite = harness.add_signal(
        "signal-favorite",
        limit=4_200,
        lower=4_200,
        probability=4_200,
        strategy=StrategyId.FAVORITE_BASELINE,
        reason=SignalReason.FAVORITE_BAND,
    )

    for signal_id in (llm, favorite):
        decision = await harness.decisions().decide(mandate=mandate, signal_id=signal_id)
        assert decision is not None
        assert [violation.code for violation in decision.risk.violations] == ["spread_too_wide"]
        assert decision.intent is None


async def test_a_book_that_widens_after_the_decision_never_fills() -> None:
    recorded = RecordedKalshi()
    mandate = _rules_mandate(StrategyRules(max_entry_spread_units=1_000))
    harness = await _harness(recorded, mandate=mandate)
    signal_id = harness.add_signal("signal-tight", limit=4_200, lower=5_500, probability=6_000)
    decision = await harness.decisions().decide(mandate=mandate, signal_id=signal_id)
    assert decision is not None and decision.intent is not None

    recorded.orderbook = _wide_book()
    execution = await harness.executor().execute(decision)

    assert execution is not None
    assert execution.fills == ()
    assert execution.cancelled_quantity_units == decision.intent.quantity_units


async def test_rule_risk_flags_cut_the_market_cap_and_mark_the_position() -> None:
    recorded = RecordedKalshi()
    mandate = _rules_mandate(StrategyRules(), policy=ForecastPolicy())
    harness = await _harness(recorded, mandate=mandate)
    with harness.factory.begin() as session:
        session.add(
            ForecastTriageRow(
                run_id="run-nba",
                worth_forecasting=True,
                rule_risk_flags=["death_or_incapacity_carve_out"],
                llm_call_sequence=None,
                payload={},
                created_at=_HOURLY_END,
            )
        )
    signal_id = harness.add_signal("signal-flagged", limit=4_200, lower=5_500, probability=6_000)

    decision = await harness.decisions().decide(mandate=mandate, signal_id=signal_id)
    assert decision is not None and decision.intent is not None
    await harness.executor().execute(decision)
    with harness.factory.begin() as session:
        record_position_rule_risk(session, decision, now=_HOURLY_END)

    assert effective_risk_caps(mandate, flagged=True).max_market_exposure_bps == 100
    assert decision.market_cap_bps == 100
    # 1% of the $1,000 bankroll instead of 5%.
    assert 0 < decision.risk.approved_reservation_microdollars <= 10_000_000
    with harness.factory() as session:
        marked = session.get(PositionRuleRiskRow, decision.intent.id)
    assert marked is not None
    assert marked.rule_risk_flags == ["death_or_incapacity_carve_out"]
    assert (marked.portfolio_id, marked.side) == (decision.portfolio_id, "yes")
