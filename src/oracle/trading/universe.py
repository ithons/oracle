from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import cast

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.trading.schemas import ContractVersion, StrategyRules, UniverseRules
from oracle.trading.selection import (
    SelectionContext,
    expected_pnl_per_forecast_dollar,
    market_quote,
    score_bps,
    series_excluded,
)
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus


class UniverseReason(StrEnum):
    INCLUDED = "included"
    INACTIVE = "inactive"
    CLOSE_HORIZON = "close_horizon"
    IN_PLAY = "in_play"
    MULTIVARIATE = "multivariate"
    PROVISIONAL = "provisional"
    UNSUPPORTED_PAYOUT = "unsupported_payout"
    MISSING_EVENT = "missing_event"
    MISSING_CATEGORY = "missing_category"
    MISSING_RULES = "missing_rules"
    MISSING_SETTLEMENT_SOURCE = "missing_settlement_source"
    AMBIGUOUS_EARLY_CLOSE = "ambiguous_early_close"
    EXCLUDED_CATEGORY = "excluded_category"
    EXCLUDED_SERIES = "excluded_series"
    OUTSIDE_ENTRY_BAND = "outside_entry_band"
    SPREAD_TOO_WIDE = "spread_too_wide"
    OUTSIDE_SELECTOR_PRICE = "outside_selector_price"
    INVALID_PAYLOAD = "invalid_payload"


# Kalshi's favorite-longshot bias concentrates taker losses at the extremes, so markets whose
# YES ask sits inside this band (1e-4 USD units) rank ahead of every other market.
PREFERRED_YES_ASK_MIN_UNITS = 1_000
PREFERRED_YES_ASK_MAX_UNITS = 9_000


@dataclass(frozen=True, slots=True)
class UniverseAssessment:
    included: bool
    reason: UniverseReason
    detail: str
    score_bps: int | None


@dataclass(frozen=True, slots=True)
class RankedCandidate:
    market: KalshiMarket
    contract: ContractVersion
    assessment: UniverseAssessment


def horizon_time(market: KalshiMarket) -> datetime | None:
    """Earliest moment the outcome can be known or trading can stop.

    Sports markets close days after the game; the game itself is the
    occurrence or expected expiration, which is what forecasts must beat.
    """
    times = tuple(
        value
        for value in (
            market.close_time,
            market.expected_expiration_time,
            market.occurrence_datetime,
        )
        if value is not None
    )
    return min(times) if times else None


# Kalshi game series set occurrence and expected expiration to the scheduled start plus three
# hours (NBA, NFL, MLB, NHL, NCAAF, EPL, ATP in the October 2026 listings), so the event itself
# begins about this long before its horizon.
EVENT_DURATION_ALLOWANCE = timedelta(hours=3)


def trade_cutoff(market: KalshiMarket) -> datetime | None:
    """Latest moment a pre-event forecast may still be dispatched or traded.

    When the event horizon precedes close_time, close is a post-event backstop and the
    horizon marks the expected end of a live event, so the cutoff backs off to its start.
    """
    horizon = horizon_time(market)
    if horizon is None:
        return None
    if market.close_time is not None and horizon < market.close_time:
        return horizon - EVENT_DURATION_ALLOWANCE
    return horizon


def trading_window_closed(
    *,
    cutoff: datetime | None,
    close_time: datetime | None,
    now: datetime,
    lead: timedelta = timedelta(0),
) -> bool:
    """Whether a stored job or order is past its trade cutoff (or close) less a lead."""
    _require_aware(now)
    bounds = tuple(value for value in (cutoff, close_time) if value is not None)
    return not bounds or min(bounds) <= now + lead


def rule_exclusion(
    *,
    category: str | None,
    series_ticker: str | None,
    rules: UniverseRules,
) -> UniverseAssessment | None:
    folded = category.casefold() if category else None
    if rules.include_categories and folded not in _folded(rules.include_categories):
        return _excluded(UniverseReason.EXCLUDED_CATEGORY, "category is not included")
    if folded is not None and folded in _folded(rules.exclude_categories):
        return _excluded(UniverseReason.EXCLUDED_CATEGORY, "category is excluded")
    series = series_ticker.upper() if series_ticker else None
    if rules.include_series and series not in _upper(rules.include_series):
        return _excluded(UniverseReason.EXCLUDED_SERIES, "series is not included")
    if series is not None and (
        series in _upper(rules.exclude_series)
        or series.startswith(_upper(rules.exclude_series_prefixes))
    ):
        return _excluded(UniverseReason.EXCLUDED_SERIES, "series is excluded")
    return None


def assess_market(
    market: KalshiMarket,
    *,
    now: datetime,
    rules: UniverseRules,
    entry_rules: StrategyRules | None = None,
    selection: SelectionContext | None = None,
) -> UniverseAssessment:
    """Eligibility and rank; ``entry_rules`` drops markets no strategy may buy either side of.

    With a ``selection`` context the rank is expected PnL per forecast dollar
    (trading/selection.py); mandates approved before it keep the legacy score.
    Prices are read here only to choose what to forecast, before any blind phase exists.
    """
    _require_aware(now)
    if market.status is not MarketStatus.ACTIVE:
        return _excluded(UniverseReason.INACTIVE, "market is not active")
    horizon = horizon_time(market)
    cutoff = trade_cutoff(market)
    if horizon is None or cutoff is None:
        return _excluded(UniverseReason.CLOSE_HORIZON, "market has no close time")
    if cutoff <= now:
        return _excluded(UniverseReason.IN_PLAY, "event has started or its result is due")
    seconds = (horizon - now).total_seconds()
    if (cutoff - now).total_seconds() < rules.min_close_seconds:
        return _excluded(UniverseReason.CLOSE_HORIZON, "market resolves before mandate window")
    if seconds > rules.max_close_seconds:
        return _excluded(UniverseReason.CLOSE_HORIZON, "market resolves after mandate window")
    multivariate = market.mve_collection_ticker is not None or bool(market.mve_selected_legs)
    if multivariate and not rules.allow_mve:
        return _excluded(UniverseReason.MULTIVARIATE, "multivariate contracts are excluded")
    if market.is_provisional:
        return _excluded(UniverseReason.PROVISIONAL, "provisional contracts are excluded")
    if market.market_type != "binary" or market.notional_value != 1.0:
        return _excluded(
            UniverseReason.UNSUPPORTED_PAYOUT,
            "contract does not use the supported binary one-dollar payout",
        )
    excluded = rule_exclusion(
        category=market.category,
        series_ticker=market.series_ticker,
        rules=rules,
    )
    if excluded is not None:
        return excluded
    if entry_rules is not None and not buyable_sides(market, entry_rules):
        return _excluded(
            UniverseReason.OUTSIDE_ENTRY_BAND,
            "neither side has an ask inside the entry price band",
        )
    if entry_rules is not None and not entry_rules.spread_allowed(*_yes_quote_units(market)):
        return _excluded(
            UniverseReason.SPREAD_TOO_WIDE,
            "the YES book is one-sided or wider than the entry spread cap",
        )
    if selection is not None:
        excluded = _selector_exclusion(market, selection)
        if excluded is not None:
            return excluded
    return _metadata_assessment(
        market, seconds=seconds, max_seconds=rules.max_close_seconds, selection=selection
    )


def favorite_assessment(
    market: KalshiMarket,
    *,
    now: datetime,
    rules: UniverseRules,
    entry_rules: StrategyRules,
    selection: SelectionContext | None = None,
) -> UniverseAssessment | None:
    """The rank of a market the favorite baseline may buy straight from a scan, or None.

    Every eligibility rule a forecast market passes applies except the selector's mid range,
    which exists to find forecast edge and excludes the favorite band by design. Series the
    selector reserves for another strategy stay excluded, and exactly one side must ask
    inside the favorite band. The rank is the legacy liquidity and horizon score.
    """
    if selection is not None and series_excluded(market.series_ticker, selection.selector):
        return None
    assessment = assess_market(market, now=now, rules=rules, entry_rules=entry_rules)
    if not assessment.included:
        return None
    favorites = tuple(
        ask
        for ask in ask_units(market)
        if ask is not None and entry_rules.favorite_price_allowed(ask)
    )
    return assessment if len(favorites) == 1 else None


def _selector_exclusion(
    market: KalshiMarket, selection: SelectionContext
) -> UniverseAssessment | None:
    selector = selection.selector
    if series_excluded(market.series_ticker, selector):
        return _excluded(
            UniverseReason.EXCLUDED_SERIES,
            "series is owned by another strategy or resolves before research can matter",
        )
    if selector.category_excluded(market.category):
        return _excluded(
            UniverseReason.EXCLUDED_CATEGORY,
            "category is not forecast by the LLM path",
        )
    quote = market_quote(market)
    if quote is None or not (
        selector.min_yes_mid_units <= quote.mid_units <= selector.max_yes_mid_units
    ):
        return _excluded(
            UniverseReason.OUTSIDE_SELECTOR_PRICE,
            "the YES midpoint lies outside the selector price range",
        )
    return None


def _metadata_assessment(
    market: KalshiMarket,
    *,
    seconds: float,
    max_seconds: int,
    selection: SelectionContext | None = None,
) -> UniverseAssessment:
    if not market.event_ticker:
        return _excluded(UniverseReason.MISSING_EVENT, "contract has no event grouping")
    if not market.category:
        return _excluded(UniverseReason.MISSING_CATEGORY, "contract has no category")
    if not market.rules_primary:
        return _excluded(UniverseReason.MISSING_RULES, "contract has no primary rules")
    if not market.settlement_sources:
        return _excluded(
            UniverseReason.MISSING_SETTLEMENT_SOURCE,
            "contract has no settlement source",
        )
    if market.can_close_early and not market.early_close_condition:
        return _excluded(
            UniverseReason.AMBIGUOUS_EARLY_CLOSE,
            "early close is allowed without a stated condition",
        )
    quote = market_quote(market) if selection is not None else None
    if selection is not None and quote is not None:
        score = score_bps(
            expected_pnl_per_forecast_dollar(quote, seconds_to_horizon=seconds, context=selection)
        )
    else:
        score = _forecastability_score(market, seconds=seconds, max_seconds=max_seconds)
    return UniverseAssessment(True, UniverseReason.INCLUDED, "eligible binary contract", score)


def buyable_sides(market: KalshiMarket, rules: StrategyRules) -> tuple[str, ...]:
    """Sides whose current ask lies inside the entry band; a missing ask is never buyable."""
    yes_ask, no_ask = _ask_units(market)
    return tuple(
        side
        for side, ask in (("yes", yes_ask), ("no", no_ask))
        if ask is not None and rules.entry_price_allowed(ask)
    )


def _yes_quote_units(market: KalshiMarket) -> tuple[int | None, int | None]:
    snapshot = market.price_snapshot
    if snapshot is None:
        return None, None
    return (
        None if snapshot.yes_bid is None else round(snapshot.yes_bid * 10_000),
        None if snapshot.yes_ask is None else round(snapshot.yes_ask * 10_000),
    )


def ask_units(market: KalshiMarket) -> tuple[int | None, int | None]:
    """The YES and NO asks of a scanned market in price units."""
    return _ask_units(market)


def _ask_units(market: KalshiMarket) -> tuple[int | None, int | None]:
    snapshot = market.price_snapshot
    if snapshot is None:
        return None, None
    yes_ask = snapshot.yes_ask
    # A NO ask is the complement of the best YES bid when the snapshot omits it.
    no_ask = snapshot.no_ask
    if no_ask is None and snapshot.yes_bid is not None:
        no_ask = 1.0 - snapshot.yes_bid
    return (
        None if yes_ask is None else round(yes_ask * 10_000),
        None if no_ask is None else round(no_ask * 10_000),
    )


def build_contract_version(market: KalshiMarket, *, observed_at: datetime) -> ContractVersion:
    _require_aware(observed_at)
    if not all(
        (
            market.event_ticker,
            market.category,
            market.rules_primary,
            market.close_time,
            market.settlement_sources,
        )
    ):
        raise ValueError("eligible contract metadata is incomplete")
    semantic: dict[str, JsonValue] = {
        "ticker": market.ticker,
        "event_ticker": cast(str, market.event_ticker),
        "category": cast(str, market.category),
        "title": market.title,
        "rules": "\n\n".join(
            value for value in (market.rules_primary, market.rules_secondary) if value
        ),
        "close_time": cast(datetime, market.close_time).isoformat(),
        "settlement_terms": "\n".join(market.settlement_sources),
    }
    content_hash = sha256_json(semantic)
    return ContractVersion(
        id=f"contract_{sha256_json({'ticker': market.ticker, 'hash': content_hash})[:32]}",
        observed_at=observed_at,
        content_hash=content_hash,
        supersedes_id=None,
        **semantic,
    )


def select_diverse_candidates(
    candidates: tuple[RankedCandidate, ...],
    *,
    limit: int,
    taken_events: frozenset[str] = frozenset(),
    one_per_event: bool = True,
) -> tuple[RankedCandidate, ...]:
    """Pick the top candidates, spreading slots across events first and categories second.

    Markets of one event (the two sides of a game, a bracket ladder) are near-duplicate bets,
    so by default an event yields at most one market and events in taken_events none.
    """
    if limit < 0:
        raise ValueError("candidate limit must be nonnegative")
    eligible = sorted(
        (
            candidate
            for candidate in candidates
            if candidate.assessment.included
            and not (one_per_event and candidate.market.event_ticker in taken_events)
        ),
        key=lambda candidate: (
            -(candidate.assessment.score_bps or 0),
            candidate.market.ticker,
        ),
    )
    selected: list[RankedCandidate] = []
    seen_events: set[str] = set(taken_events)
    seen_categories: set[str] = set()
    tiers = (
        ((True, True), (True, False))
        if one_per_event
        else (
            (True, True),
            (True, False),
            (False, True),
            (False, False),
        )
    )
    for prefer_new_event, prefer_new_category in tiers:
        for candidate in eligible:
            if len(selected) == limit:
                return tuple(selected)
            if candidate in selected:
                continue
            event = candidate.market.event_ticker
            new_event = event is None or event not in seen_events
            new_category = candidate.market.category not in seen_categories
            if new_event is not prefer_new_event or new_category is not prefer_new_category:
                continue
            selected.append(candidate)
            if event is not None:
                seen_events.add(event)
            if candidate.market.category is not None:
                seen_categories.add(candidate.market.category)
    return tuple(selected)


PRICE_TIER_SCORE = 5_000


def _forecastability_score(market: KalshiMarket, *, seconds: float, max_seconds: int) -> int:
    """Rank: a mid-priced YES ask first, then liquidity, then nearer resolution.

    The price tier outweighs every other term combined (at most 4,999), so the order is
    lexicographic in the tier.
    """
    snapshot = market.price_snapshot
    yes_ask, _ = _ask_units(market)
    preferred = (
        yes_ask is not None
        and PREFERRED_YES_ASK_MIN_UNITS <= yes_ask <= PREFERRED_YES_ASK_MAX_UNITS
    )
    price_score = PRICE_TIER_SCORE if preferred else 0
    spread = (
        snapshot.yes_ask - snapshot.yes_bid
        if snapshot is not None and snapshot.yes_ask is not None and snapshot.yes_bid is not None
        else 1.0
    )
    spread_score = max(0, min(1_500, round((1.0 - spread) * 1_500)))
    volume = snapshot.volume if snapshot is not None and snapshot.volume is not None else 0.0
    liquidity_score = max(0, min(1_500, round(volume)))
    time_score = max(0, min(1_000, round((1.0 - seconds / max_seconds) * 1_000)))
    clarity_score = 600 if market.rules_secondary else 400
    source_score = min(399, len(market.settlement_sources) * 200)
    return price_score + spread_score + liquidity_score + time_score + clarity_score + source_score


def _folded(values: tuple[str, ...]) -> frozenset[str]:
    return frozenset(value.casefold() for value in values)


def _upper(values: tuple[str, ...]) -> tuple[str, ...]:
    return tuple(value.upper() for value in values)


def _excluded(reason: UniverseReason, detail: str) -> UniverseAssessment:
    return UniverseAssessment(False, reason, detail, None)


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("universe timestamps must include a UTC offset")
