from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import cast

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.schemas import KalshiMarket, MarketStatus
from oracle.trading.schemas import ContractVersion


class UniverseReason(StrEnum):
    INCLUDED = "included"
    INACTIVE = "inactive"
    CLOSE_HORIZON = "close_horizon"
    MULTIVARIATE = "multivariate"
    PROVISIONAL = "provisional"
    UNSUPPORTED_PAYOUT = "unsupported_payout"
    MISSING_EVENT = "missing_event"
    MISSING_CATEGORY = "missing_category"
    MISSING_RULES = "missing_rules"
    MISSING_SETTLEMENT_SOURCE = "missing_settlement_source"
    AMBIGUOUS_EARLY_CLOSE = "ambiguous_early_close"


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


def assess_market(
    market: KalshiMarket,
    *,
    now: datetime,
    min_close_seconds: int,
    max_close_seconds: int,
) -> UniverseAssessment:
    _require_aware(now)
    if market.status is not MarketStatus.ACTIVE:
        return _excluded(UniverseReason.INACTIVE, "market is not active")
    if market.close_time is None:
        return _excluded(UniverseReason.CLOSE_HORIZON, "market has no close time")
    seconds = (market.close_time - now).total_seconds()
    if not min_close_seconds <= seconds <= max_close_seconds:
        return _excluded(UniverseReason.CLOSE_HORIZON, "market closes outside mandate window")
    if market.mve_collection_ticker is not None or market.mve_selected_legs:
        return _excluded(UniverseReason.MULTIVARIATE, "multivariate contracts are excluded")
    if market.is_provisional:
        return _excluded(UniverseReason.PROVISIONAL, "provisional contracts are excluded")
    if market.price_level_structure not in {None, "binary"} or market.notional_value not in {
        None,
        1.0,
    }:
        return _excluded(
            UniverseReason.UNSUPPORTED_PAYOUT,
            "contract does not use the supported binary one-dollar payout",
        )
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
    score = _forecastability_score(market, seconds=seconds, max_seconds=max_close_seconds)
    return UniverseAssessment(True, UniverseReason.INCLUDED, "eligible binary contract", score)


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
) -> tuple[RankedCandidate, ...]:
    if limit < 0:
        raise ValueError("candidate limit must be nonnegative")
    eligible = sorted(
        (candidate for candidate in candidates if candidate.assessment.included),
        key=lambda candidate: (
            -(candidate.assessment.score_bps or 0),
            candidate.market.ticker,
        ),
    )
    selected: list[RankedCandidate] = []
    seen_categories: set[str] = set()
    for prefer_new_category in (True, False):
        for candidate in eligible:
            if candidate in selected:
                continue
            is_new = candidate.market.category not in seen_categories
            if is_new is not prefer_new_category:
                continue
            selected.append(candidate)
            if candidate.market.category is not None:
                seen_categories.add(candidate.market.category)
            if len(selected) == limit:
                return tuple(selected)
    return tuple(selected)


def _forecastability_score(market: KalshiMarket, *, seconds: float, max_seconds: int) -> int:
    snapshot = market.price_snapshot
    spread = (
        snapshot.yes_ask - snapshot.yes_bid
        if snapshot is not None
        and snapshot.yes_ask is not None
        and snapshot.yes_bid is not None
        else 1.0
    )
    spread_score = max(0, min(3_000, round((1.0 - spread) * 3_000)))
    volume = snapshot.volume if snapshot is not None and snapshot.volume is not None else 0.0
    liquidity_score = max(0, min(2_000, round(volume)))
    time_score = max(0, min(2_000, round((seconds / max_seconds) * 2_000)))
    clarity_score = 2_000 if market.rules_secondary else 1_500
    source_score = min(1_000, len(market.settlement_sources) * 500)
    return spread_score + liquidity_score + time_score + clarity_score + source_score


def _excluded(reason: UniverseReason, detail: str) -> UniverseAssessment:
    return UniverseAssessment(False, reason, detail, None)


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("universe timestamps must include a UTC offset")
