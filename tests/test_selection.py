from __future__ import annotations

import math
from datetime import timedelta

import pytest

from oracle.core.types import JsonValue
from oracle.services.universe import (
    SelectionMode,
    exploration_seed,
    select_with_exploration,
)
from oracle.trading.schemas import SelectorRules, StrategyRules, UniverseRules
from oracle.trading.selection import (
    Quote,
    SelectionContext,
    expected_pnl_per_forecast_dollar,
    score_bps,
)
from oracle.trading.universe import (
    RankedCandidate,
    UniverseAssessment,
    UniverseReason,
    assess_market,
    build_contract_version,
    favorite_assessment,
)
from oracle.venue.kalshi.rest import parse_kalshi_market
from tests.test_campaign_universe import _NOW, _market

# $50 per-market cap and the default profile's $0.530475 expected forecast cost.
_CONTEXT = SelectionContext(
    selector=SelectorRules(),
    market_cap_microdollars=50_000_000,
    forecast_cost_microdollars=530_475,
)
_RULES = StrategyRules.current()


def _assess(payload: dict[str, JsonValue]) -> UniverseAssessment:
    return assess_market(
        parse_kalshi_market(payload),
        now=_NOW,
        rules=UniverseRules(),
        entry_rules=_RULES,
        selection=_CONTEXT,
    )


def _quoted(
    ticker: str,
    *,
    bid: str = "0.4900",
    ask: str = "0.5000",
    size: str = "1000.00",
    days: float = 5,
    series: str | None = None,
) -> dict[str, JsonValue]:
    payload = _market(ticker, category="Economics", volume=10)
    close = (_NOW + timedelta(days=days)).isoformat()
    payload.update(
        yes_bid_dollars=bid,
        yes_ask_dollars=ask,
        yes_bid_size_fp=size,
        yes_ask_size_fp=size,
        close_time=close,
        expected_expiration_time=close,
    )
    if series is not None:
        payload["series_ticker"] = series
    return payload


def test_expected_pnl_matches_the_normal_tail_by_hand() -> None:
    quote = Quote(yes_bid_units=4_900, yes_ask_units=5_000, yes_bid_size=1_000, yes_ask_size=1_000)

    ratio = expected_pnl_per_forecast_dollar(quote, seconds_to_horizon=5 * 86_400, context=_CONTEXT)

    # s = 1000 x 0.15 = 150 units. YES at 0.50: c = 50 + fee 175 (0.07 x .5 x .5) = 225.
    sigma = 150.0

    def tail(cost: float) -> float:
        z = cost / sigma
        return sigma * math.exp(-z * z / 2) / math.sqrt(2 * math.pi) - cost * 0.5 * math.erfc(
            z / math.sqrt(2)
        )

    # NO asks 0.51: fee 0.07 x .51 x .49 = 0.0174930 -> 175 units (ceil).
    yes = tail(225) * min(1_000, 50 / 0.50)
    no = tail(225) * min(1_000, 50 / 0.51)
    assert ratio == pytest.approx((yes + no) / 10_000 / 0.530475)
    assert score_bps(ratio) == round(ratio * 1_000)


def test_ranking_rewards_depth_tight_spreads_and_longer_horizons() -> None:
    deep_tight_long = _assess(_quoted("KX-BEST")).score_bps
    shallow = _assess(_quoted("KX-SHALLOW", size="20.00")).score_bps
    wide = _assess(_quoted("KX-WIDE", bid="0.4400", ask="0.5000")).score_bps
    short = _assess(_quoted("KX-SHORT", days=1)).score_bps

    assert deep_tight_long is not None and shallow is not None
    assert wide is not None and short is not None
    assert deep_tight_long > shallow > wide
    assert deep_tight_long > short


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        (_quoted("KX-LOW", bid="0.1000", ask="0.1100"), UniverseReason.OUTSIDE_SELECTOR_PRICE),
        (_quoted("KX-HIGH", bid="0.8800", ask="0.8900"), UniverseReason.OUTSIDE_SELECTOR_PRICE),
        (_quoted("KX-SPREAD", bid="0.3500", ask="0.4600"), UniverseReason.SPREAD_TOO_WIDE),
        (_quoted("KX-MENTION", series="KXTRUMPMENTION"), UniverseReason.EXCLUDED_SERIES),
        (_quoted("KX-CRYPTO", series="KXBTC15M"), UniverseReason.EXCLUDED_SERIES),
        (_quoted("KX-HALF", series="KXEPL1HSPREAD"), UniverseReason.EXCLUDED_SERIES),
    ],
)
def test_selector_cuts_happen_before_scoring(
    payload: dict[str, JsonValue], reason: UniverseReason
) -> None:
    assessment = _assess(payload)

    assert not assessment.included
    assert assessment.reason is reason


def test_head_to_head_and_daily_series_are_not_mistaken_for_in_game_markets() -> None:
    for series in ("KXF1H2H", "KXBTCD", "KXEPLGAME"):
        assert _assess(_quoted(f"KX-{series}", series=series)).included


def _candidates(count: int) -> tuple[RankedCandidate, ...]:
    candidates = []
    for index in range(count):
        market = parse_kalshi_market(_quoted(f"KX-{index:02d}"))
        assessment = UniverseAssessment(True, UniverseReason.INCLUDED, "eligible", 9_000 - index)
        candidates.append(
            RankedCandidate(market, build_contract_version(market, observed_at=_NOW), assessment)
        )
    return tuple(candidates)


def test_exploration_draws_its_share_deterministically_from_the_seed() -> None:
    candidates = _candidates(30)
    seed = exploration_seed("campaign-1", "scan-1")

    first = select_with_exploration(
        candidates, limit=10, taken_events=frozenset(), share_bps=2_000, seed=seed
    )
    again = select_with_exploration(
        candidates, limit=10, taken_events=frozenset(), share_bps=2_000, seed=seed
    )
    other = select_with_exploration(
        candidates,
        limit=10,
        taken_events=frozenset(),
        share_bps=2_000,
        seed=exploration_seed("campaign-1", "scan-2"),
    )

    assert first == again
    assert [slot.mode for slot in first].count(SelectionMode.EXPLORATION) == 2
    # Spread through the order so a budget cut keeps the share: slots 2 and 7 of 10.
    assert [
        index for index, slot in enumerate(first) if slot.mode is SelectionMode.EXPLORATION
    ] == [
        2,
        7,
    ]
    ranked = [slot.candidate.market.ticker for slot in first if slot.mode is SelectionMode.RANKED]
    explored = {slot.candidate.market.ticker for slot in first} - set(ranked)
    expected_ranked = [
        candidate.market.ticker
        for candidate in candidates
        if candidate.market.ticker not in explored
    ][:8]
    assert ranked == expected_ranked
    assert {slot.candidate.market.ticker for slot in other} != {
        slot.candidate.market.ticker for slot in first
    }
    assert len({slot.candidate.market.ticker for slot in first}) == 10


def test_zero_share_is_the_ranked_selector() -> None:
    candidates = _candidates(5)
    slots = select_with_exploration(
        candidates, limit=3, taken_events=frozenset(), share_bps=0, seed="seed"
    )

    assert [slot.mode for slot in slots] == [SelectionMode.RANKED] * 3
    assert [slot.candidate for slot in slots] == list(candidates[:3])


def test_new_selectors_keep_sports_off_the_llm_path_but_not_off_the_baseline() -> None:
    # Live research on sports markets failed the quality gate on most runs of the first race.
    current = SelectionContext(
        selector=SelectorRules.current(),
        market_cap_microdollars=50_000_000,
        forecast_cost_microdollars=530_475,
    )
    game = _quoted("KX-GAME")
    game["category"] = "Sports"
    favorite_game = _quoted("KX-FAVORITE-GAME", bid="0.8900", ask="0.9000")
    favorite_game["category"] = "Sports"

    llm = assess_market(
        parse_kalshi_market(game),
        now=_NOW,
        rules=UniverseRules(),
        entry_rules=_RULES,
        selection=current,
    )
    legacy = _assess(game)
    baseline = favorite_assessment(
        parse_kalshi_market(favorite_game),
        now=_NOW,
        rules=UniverseRules(),
        entry_rules=_RULES,
        selection=current,
    )

    assert not llm.included
    assert llm.reason is UniverseReason.EXCLUDED_CATEGORY
    assert legacy.included
    assert baseline is not None


def test_a_policy_stored_without_category_exclusion_keeps_its_hash_payload() -> None:
    from oracle.trading.schemas import ForecastPolicy, _omit_unset

    stored = ForecastPolicy(selector=SelectorRules()).model_dump(mode="json")
    stored_selector = stored["selector"]
    assert isinstance(stored_selector, dict)
    del stored_selector["exclude_categories"]
    legacy = ForecastPolicy.model_validate(stored)
    rehashed = legacy.model_dump(mode="json")
    _omit_unset(legacy, rehashed)

    assert legacy.selector.exclude_categories is None
    assert rehashed["selector"] == stored_selector
    assert ForecastPolicy().selector.exclude_categories == ("Sports",)
