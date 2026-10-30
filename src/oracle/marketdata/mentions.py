"""The mentions universe: which series are mention markets and when each event starts.

Kalshi publishes no event start on mention markets: `occurrence_datetime` and `close_time`
are a backstop weeks after the speech. The start comes from the event's milestone, so an
event without one is never quoted.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from oracle.core.time import normalize_utc
from oracle.core.types import JsonValue

MENTIONS_CATEGORY = "Mentions"
# Kalshi's multivariate combo collections reuse mention words but are not single contracts.
COMBO_SERIES_PREFIX = "KXMVE"


class MentionsFormatError(ValueError):
    pass


def is_mention_series(series: dict[str, JsonValue]) -> bool:
    """A series is a mention series when Kalshi files it under Mentions; combos never are."""
    ticker = series.get("ticker")
    if not isinstance(ticker, str) or not ticker or ticker.upper().startswith(COMBO_SERIES_PREFIX):
        return False
    categories = series.get("categories")
    filed = [series.get("category")] + (categories if isinstance(categories, list) else [])
    return any(
        isinstance(value, str) and value.casefold() == MENTIONS_CATEGORY.casefold()
        for value in filed
    )


def mention_series_tickers(payload: dict[str, JsonValue]) -> frozenset[str]:
    """Mention series from a live `/series?category=Mentions` listing."""
    raw = payload.get("series")
    if not isinstance(raw, list):
        raise MentionsFormatError("series listing has no series list")
    return frozenset(
        str(item["ticker"]) for item in raw if isinstance(item, dict) and is_mention_series(item)
    )


@dataclass(frozen=True, slots=True)
class EventSchedule:
    event_ticker: str
    starts_at: datetime
    milestone_id: str


def event_schedules(payload: dict[str, JsonValue]) -> dict[str, EventSchedule]:
    """Start time per primary event of a `/milestones` page; the earliest start wins."""
    raw = payload.get("milestones")
    if raw is None:
        return {}
    if not isinstance(raw, list):
        raise MentionsFormatError("milestones page is not a list")
    schedules: dict[str, EventSchedule] = {}
    for item in raw:
        if not isinstance(item, dict) or item.get("category") != MENTIONS_CATEGORY:
            continue
        milestone_id = item.get("id")
        start = item.get("start_date")
        events = item.get("primary_event_tickers")
        if not isinstance(milestone_id, str) or not isinstance(start, str):
            raise MentionsFormatError("mention milestone lacks an id or start date")
        if not isinstance(events, list):
            raise MentionsFormatError(f"milestone {milestone_id} lacks primary events")
        starts_at = _timestamp(start)
        for event_ticker in events:
            if not isinstance(event_ticker, str):
                continue
            known = schedules.get(event_ticker)
            if known is None or starts_at < known.starts_at:
                schedules[event_ticker] = EventSchedule(event_ticker, starts_at, milestone_id)
    return schedules


def next_cursor(payload: dict[str, JsonValue]) -> str | None:
    cursor = payload.get("cursor")
    return cursor if isinstance(cursor, str) and cursor else None


@dataclass(frozen=True, slots=True)
class MentionEvent:
    event_ticker: str
    series_ticker: str
    metadata: dict[str, JsonValue]
    markets: tuple[dict[str, JsonValue], ...]


def parse_mention_event(payload: dict[str, JsonValue]) -> MentionEvent:
    """An `/events/{ticker}?with_nested_markets=true` response."""
    event = payload.get("event")
    if not isinstance(event, dict):
        raise MentionsFormatError("event payload has no event object")
    ticker = event.get("event_ticker")
    series = event.get("series_ticker")
    if not isinstance(ticker, str) or not isinstance(series, str):
        raise MentionsFormatError("event payload lacks its event or series ticker")
    nested = event.get("markets")
    if nested is None:
        nested = payload.get("markets")
    markets = tuple(item for item in _objects(nested) if item.get("event_ticker") == ticker)
    metadata = {key: value for key, value in event.items() if key != "markets"}
    return MentionEvent(ticker, series, metadata, markets)


def _objects(value: JsonValue | None) -> Iterable[dict[str, JsonValue]]:
    if not isinstance(value, list):
        return ()
    return (item for item in value if isinstance(item, dict))


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise MentionsFormatError(f"timestamp {value!r} has no offset")
    return normalize_utc(parsed)
