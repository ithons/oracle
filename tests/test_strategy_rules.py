from __future__ import annotations

from datetime import UTC, datetime, timedelta
from fractions import Fraction

import pytest

from oracle.services.campaign_decisions import _banded_ladder, _blocks, _intent_limit
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.risk import PortfolioRiskState, RiskLineContext, evaluate_risk
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    AlphaSignal,
    CampaignMandate,
    OutcomeSide,
    RiskCaps,
    RiskDisposition,
    SignalReason,
    StrategyId,
    StrategyRules,
    UniverseRules,
    hash_model,
)
from oracle.trading.signals import (
    BlendedBelief,
    SignalEdgePolicy,
    blend_with_market,
    market_midpoint,
    materialize_favorite_signal,
    materialize_signal,
)
from oracle.trading.universe import UniverseReason, assess_market, buyable_sides
from oracle.venue.kalshi.rest import parse_kalshi_market
from tests.test_campaign_universe import _NOW, _mandate, _market

_RULES = StrategyRules()
_POLICY = SignalEdgePolicy(min_edge_bps=200, uncertainty_buffer_bps=100)


def test_blend_matches_hand_computed_log_odds_pool() -> None:
    # logit(0.7) = ln(7/3) = 0.8472979, logit(0.4) = ln(2/3) = -0.4054651
    # z = 0.8472979 / 3 - 2 * 0.4054651 / 3 = 0.0121225; sigmoid(z) = 0.5030306
    # lower: logit(0.65) = 0.6190392, z - (0.8472979 - 0.6190392) / 3 = -0.0639637 -> 0.4840145
    # upper: logit(0.75) = 1.0986123, z + (1.0986123 - 0.8472979) / 3 = 0.0958940 -> 0.5239552
    blended = blend_with_market(
        BlendedBelief(0.70, 0.65, 0.75), market_probability=0.40, llm_weight=Fraction(1, 3)
    )

    assert blended.probability == pytest.approx(0.5030306, abs=1e-7)
    assert blended.interval_lower == pytest.approx(0.4840145, abs=1e-7)
    assert blended.interval_upper == pytest.approx(0.5239552, abs=1e-7)


def test_blend_weight_endpoints_and_clamps() -> None:
    belief = BlendedBelief(0.70, 0.65, 0.75)
    market = blend_with_market(belief, market_probability=0.40, llm_weight=Fraction(0))
    blind = blend_with_market(belief, market_probability=0.40, llm_weight=Fraction(1))
    extreme = blend_with_market(
        BlendedBelief(1.0, 0.0, 1.0), market_probability=1.0, llm_weight=Fraction(1, 3)
    )

    assert (market.interval_lower, market.probability, market.interval_upper) == pytest.approx(
        (0.40, 0.40, 0.40)
    )
    assert (blind.interval_lower, blind.probability, blind.interval_upper) == pytest.approx(
        (0.65, 0.70, 0.75)
    )
    assert extreme.probability == pytest.approx(0.999)
    assert 0.001 <= extreme.interval_lower <= extreme.probability <= extreme.interval_upper
    with pytest.raises(ValueError, match="within"):
        blend_with_market(belief, market_probability=0.4, llm_weight=Fraction(4, 3))


def test_market_midpoint_needs_a_two_sided_quote() -> None:
    assert market_midpoint(0.41, 0.42) == pytest.approx(0.415)
    assert market_midpoint(None, 0.42) is None
    assert market_midpoint(0.43, 0.42) is None


def test_blended_signal_goes_through_the_normal_edge_gate() -> None:
    blended = blend_with_market(
        BlendedBelief(0.70, 0.65, 0.75), market_probability=0.40, llm_weight=Fraction(1, 3)
    )

    signal = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.MARKET_BLEND,
        contract_version_id="contract-1",
        quote_reference="book-1",
        aggregation=blended,
        yes_price_units=4_000,
        no_price_units=6_100,
        yes_fee_microdollars=0,
        no_fee_microdollars=0,
        created_at=_NOW,
        policy=_POLICY,
    )
    # The blind aggregate alone would buy YES at 0.40 with a 25-point conservative edge.
    assert signal is not None
    assert (signal.side, signal.probability_bps, signal.interval_lower_bps) == (
        OutcomeSide.YES,
        5_030,
        4_840,
    )
    assert signal.conservative_edge_bps == 4_840 - 4_000 - 100
    assert signal.reason is None


@pytest.mark.parametrize(
    ("yes_ask", "no_ask", "expected"),
    [
        (8_500, 1_600, OutcomeSide.YES),
        (9_500, 600, OutcomeSide.YES),
        (1_600, 8_500, OutcomeSide.NO),
        (8_499, 1_600, None),
        (9_501, 600, None),
        (9_000, 9_000, None),
        (5_000, 5_100, None),
    ],
)
def test_favorite_band_edges(yes_ask: int, no_ask: int, expected: OutcomeSide | None) -> None:
    signal = _favorite(yes_ask, no_ask)

    if expected is None:
        assert signal is None
        return
    assert signal is not None
    assert signal.side is expected
    assert signal.reason is SignalReason.FAVORITE_BAND
    price = yes_ask if expected is OutcomeSide.YES else no_ask
    assert signal.limit_price_units == price
    # The YES-probability recorded is the ask, side-adjusted: no claimed edge.
    yes_probability = price if expected is OutcomeSide.YES else 10_000 - price
    assert signal.probability_bps == signal.interval_lower_bps == yes_probability
    assert signal.interval_upper_bps == yes_probability
    assert signal.point_edge_bps == signal.conservative_edge_bps == -100


def test_only_the_baseline_signal_may_carry_a_reason() -> None:
    signal = _favorite(8_500, 1_600)
    assert signal is not None
    payload = signal.model_dump()
    payload["strategy"] = StrategyId.BLIND_AGGREGATE
    with pytest.raises(ValueError, match="rule-based strategy"):
        AlphaSignal.model_validate(payload)


def test_legacy_payloads_without_new_keys_keep_their_hashes() -> None:
    legacy_mandate = _mandate(max_daily_forecasts=1, max_forecasts=1).model_dump(mode="json")
    legacy_mandate.pop("strategy_rules")
    assert CampaignMandate.model_validate(legacy_mandate).strategy_rules is None

    signal = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="book-1",
        aggregation=BlendedBelief(0.70, 0.65, 0.75),
        yes_price_units=4_000,
        no_price_units=6_100,
        yes_fee_microdollars=0,
        no_fee_microdollars=0,
        created_at=_NOW,
        policy=_POLICY,
    )
    assert signal is not None
    legacy_signal = signal.model_dump(mode="json")
    legacy_signal.pop("reason")
    assert AlphaSignal.model_validate(legacy_signal) == signal


def test_new_strategies_require_bound_rules() -> None:
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    draft = legacy.model_copy(update={"strategies": ALL_STRATEGIES})
    with pytest.raises(ValueError, match="require mandate strategy rules"):
        CampaignMandate.model_validate(
            {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
        )
    bound = draft.model_copy(update={"strategy_rules": _RULES})
    mandate = CampaignMandate.model_validate(
        {**bound.model_dump(), "mandate_hash": hash_model(bound, "mandate_hash")}
    )
    assert mandate.mandate_hash != legacy.mandate_hash


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"min_entry_price_units": 0}, "entry price band"),
        ({"min_entry_price_units": 9_950}, "entry price band"),
        ({"favorite_min_price_units": 9_800}, "minimum exceeds"),
        ({"favorite_max_price_units": 9_950}, "inside the entry"),
        ({"blend_llm_weight_numerator": 2, "blend_llm_weight_denominator": 6}, "reduced"),
        ({"blend_llm_weight_numerator": 4}, "within"),
    ],
)
def test_strategy_rules_reject_inconsistent_bands(changes: dict[str, int], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        StrategyRules(**changes)


@pytest.mark.parametrize(
    ("level", "allowed"), [(2_999, False), (3_000, True), (9_500, True), (9_501, False)]
)
def test_entry_band_boundaries_on_the_decision_ladder(level: int, allowed: bool) -> None:
    signal = _edge_signal(limit=level)

    ladder, blocked = _banded_ladder(signal, ((level, 100),), _RULES)

    assert ladder == (((level, 100),) if allowed else ())
    assert blocked is not allowed


def test_entry_band_keeps_in_band_levels_and_clamps_the_intent_limit() -> None:
    signal = _edge_signal(limit=9_950)

    ladder, blocked = _banded_ladder(signal, ((9_400, 50), (9_950, 50)), _RULES)

    assert (ladder, blocked) == (((9_400, 50),), False)
    assert _intent_limit(signal, _RULES) == 9_500
    assert _intent_limit(signal, None) == 9_950
    assert _banded_ladder(signal, ((9_950, 50),), None) == (((9_950, 50),), False)


def test_an_out_of_band_limit_is_blocked_even_on_an_empty_book() -> None:
    assert _banded_ladder(_edge_signal(limit=500), (), _RULES) == ((), True)
    assert _banded_ladder(_edge_signal(limit=4_000), (), _RULES) == ((), False)


def test_risk_labels_an_entry_band_rejection_distinctly() -> None:
    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        blocks=(),
        capacity=_capacity(),
        created_at=_NOW,
    )
    banded = evaluate_risk(
        plan,
        contexts={"signal-1": _context(entry_band_blocked=True)},
        state=_state(),
        caps=RiskCaps(),
        decided_at=_NOW,
    )
    empty = evaluate_risk(
        plan,
        contexts={"signal-1": _context()},
        state=_state(),
        caps=RiskCaps(),
        decided_at=_NOW,
    )

    assert [violation.code for violation in banded.violations] == ["entry_price_band"]
    assert [violation.code for violation in empty.violations] == ["empty_allocation"]


def test_favorite_ladder_drops_levels_outside_its_own_band() -> None:
    signal = _favorite(8_500, 1_600)
    assert signal is not None

    ladder, blocked = _banded_ladder(signal, ((8_400, 10), (8_500, 10)), _RULES)

    assert (ladder, blocked) == (((8_500, 10),), False)


def test_rule_based_lines_pass_without_an_edge_and_edge_lines_do_not() -> None:
    signal = _favorite(8_500, 1_600)
    assert signal is not None
    with pytest.raises(ValueError, match="positive conservative profit"):
        _block(rule_based=False)
    rule_block = _block(rule_based=True)
    assert rule_block.conservative_profit_per_unit < 0
    book = ((8_500, 200),)
    assert _blocks(signal, _context(ladder=book, signal_id=signal.id)) == ()
    rule_context = _context(ladder=book, rule_based=True, signal_id=signal.id)
    rule_blocks = _blocks(signal, rule_context)
    assert [block.quantity_units for block in rule_blocks] == [200]

    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.FAVORITE_BASELINE,
        blocks=rule_blocks,
        capacity=_capacity(),
        created_at=_NOW,
    )
    approved = evaluate_risk(
        plan,
        contexts={signal.id: rule_context},
        state=_state(),
        caps=RiskCaps(),
        decided_at=_NOW,
    )
    edge_gated = evaluate_risk(
        plan,
        contexts={signal.id: _context(ladder=book, signal_id=signal.id)},
        state=_state(),
        caps=RiskCaps(),
        decided_at=_NOW,
    )

    assert approved.disposition is RiskDisposition.APPROVED
    assert approved.approved_quantity_units == 200
    assert [violation.code for violation in edge_gated.violations] == ["fees_exceed_edge"]


def test_rule_based_sizing_still_obeys_the_market_cap() -> None:
    blocks = (_block(rule_based=True, quantity=1_000_000),)
    capacity = _capacity(market=50_000_000)

    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.FAVORITE_BASELINE,
        blocks=blocks,
        capacity=capacity,
        created_at=_NOW,
    )

    assert plan.reserved_microdollars <= 50_000_000
    assert plan.lines[0].quantity_units == 50_000_000 // blocks[0].capital_per_unit


def test_universe_ranks_mid_priced_markets_first_then_liquidity_then_nearer() -> None:
    def score(ticker: str, *, ask: str, bid: str, volume: int, days: float) -> int:
        payload = _market(ticker, category="Economics", volume=volume)
        close = (_NOW + timedelta(days=days)).isoformat()
        payload.update(
            yes_ask_dollars=ask,
            yes_bid_dollars=bid,
            close_time=close,
            expected_expiration_time=close,
        )
        assessment = assess_market(
            parse_kalshi_market(payload), now=_NOW, rules=UniverseRules(), entry_rules=_RULES
        )
        assert assessment.included and assessment.score_bps is not None
        return assessment.score_bps

    longshot_liquid = score("KX-LONG", ask="0.0600", bid="0.0500", volume=1_500, days=1)
    mid_thin = score("KX-MID-THIN", ask="0.5000", bid="0.4900", volume=10, days=6)
    mid_liquid = score("KX-MID-LIQUID", ask="0.5000", bid="0.4900", volume=900, days=6)
    mid_liquid_sooner = score("KX-MID-SOON", ask="0.5000", bid="0.4900", volume=900, days=2)
    edge_of_band = score("KX-EDGE", ask="0.9000", bid="0.8900", volume=10, days=6)

    assert mid_liquid_sooner > mid_liquid > mid_thin > longshot_liquid
    assert edge_of_band > longshot_liquid


def test_universe_skips_markets_with_no_side_inside_the_entry_band() -> None:
    wide = _market("KX-WIDE", category="Economics", volume=100)
    wide.update(yes_ask_dollars="0.9950", yes_bid_dollars="0.0050")
    unquoted = _market("KX-BARE", category="Economics", volume=100)
    unquoted.pop("yes_ask_dollars")
    unquoted.pop("yes_bid_dollars")
    longshot = _market("KX-LONGSHOT", category="Economics", volume=100)
    longshot.update(yes_ask_dollars="0.0600", yes_bid_dollars="0.0500")

    for payload in (wide, unquoted):
        market = parse_kalshi_market(payload)
        assert buyable_sides(market, _RULES) == ()
        excluded = assess_market(market, now=_NOW, rules=UniverseRules(), entry_rules=_RULES)
        assert excluded.reason is UniverseReason.OUTSIDE_ENTRY_BAND
        # Mandates approved before strategy rules keep the unbanded universe.
        assert assess_market(market, now=_NOW, rules=UniverseRules()).included
    # The NO side of a 6-cent YES asks 0.95, the top of the band.
    assert buyable_sides(parse_kalshi_market(longshot), _RULES) == ("no",)


def _favorite(yes_ask: int, no_ask: int) -> AlphaSignal | None:
    return materialize_favorite_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        contract_version_id="contract-1",
        quote_reference="book-1",
        yes_price_units=yes_ask,
        no_price_units=no_ask,
        yes_fee_microdollars=10_000,
        no_fee_microdollars=10_000,
        created_at=datetime(2026, 7, 31, 12, tzinfo=UTC),
        rules=_RULES,
    )


def _edge_signal(*, limit: int) -> AlphaSignal:
    draft = AlphaSignal.model_construct(
        id="signal-1",
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="q" * 64,
        probability_bps=10_000,
        interval_lower_bps=10_000,
        interval_upper_bps=10_000,
        side=OutcomeSide.YES,
        limit_price_units=limit,
        fee_microdollars=0,
        point_edge_bps=10_000 - limit,
        conservative_edge_bps=10_000 - limit,
        created_at=_NOW,
        signal_hash="0" * 64,
    )
    return AlphaSignal.model_validate(
        {**draft.model_dump(), "signal_hash": hash_model(draft, "signal_hash")}
    )


def _block(*, rule_based: bool, quantity: int = 200) -> MarginalBlock:
    return MarginalBlock(
        signal_id="signal-1",
        market_id="KX-1",
        event_id="EVENT-1",
        category="Economics",
        quantity_units=quantity,
        price_units=8_500,
        point_probability_bps=8_500,
        conservative_probability_bps=8_500,
        fee_microdollars_per_unit=90,
        rule_based=rule_based,
    )


def _context(
    *,
    ladder: tuple[tuple[int, int], ...] = (),
    rule_based: bool = False,
    entry_band_blocked: bool = False,
    signal_id: str = "signal-1",
) -> RiskLineContext:
    return RiskLineContext(
        signal_id=signal_id,
        ticker="KX-1",
        event_id="EVENT-1",
        category="Economics",
        ladder=ladder,
        rule_based=rule_based,
        entry_band_blocked=entry_band_blocked,
    )


def _capacity(*, market: int = 50_000_000) -> AllocationCapacity:
    return AllocationCapacity(
        available_cash_microdollars=1_000_000_000,
        market_limits={"KX-1": market},
        event_limits={"EVENT-1": 100_000_000},
        category_limits={"Economics": 200_000_000},
        total_limit_microdollars=500_000_000,
    )


def _state() -> PortfolioRiskState:
    return PortfolioRiskState(
        version=1,
        bankroll_microdollars=1_000_000_000,
        available_cash_microdollars=1_000_000_000,
        peak_equity_microdollars=1_000_000_000,
        equity_microdollars=1_000_000_000,
        total_open_exposure_microdollars=0,
        market_exposure_microdollars={},
        event_exposure_microdollars={},
        category_exposure_microdollars={},
    )
