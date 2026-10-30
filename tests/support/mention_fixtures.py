"""Recorded public Kalshi payloads for one mention event: JD Vance's Fox News town hall.

Recorded 2026-10-29 between 23:38 and 00:01 UTC; the milestone starts the event at
2026-10-30T00:00Z. Books were captured at 23:38:59, so a clock just after that sees them as
current. Trade histories are served only up to the test clock: the tape never shows the future.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx

from oracle.core.types import JsonValue

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "kalshi"
EVENT = "KXVANCEMENTION-26OCT29"
SERIES = "KXVANCEMENTION"
SUFFIXES = ("2028", "iran", "amer", "chin")
BOOKS_RECORDED_AT = datetime(2026, 10, 29, 23, 38, 59, tzinfo=UTC)
EVENT_STARTS_AT = datetime(2026, 10, 30, 0, 0, tzinfo=UTC)
BASE_URL = "https://kalshi.test/trade-api/v2"


def load(name: str) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], json.loads((FIXTURES / name).read_text()))


def ticker(suffix: str) -> str:
    return f"{EVENT}-{suffix.upper()}"


class RecordedMentions:
    """An httpx transport over the recorded mention payloads."""

    def __init__(self, clock: Callable[[], datetime]) -> None:
        self._clock = clock
        self.requests: list[httpx.Request] = []
        self.markets: dict[str, dict[str, JsonValue]] = {}
        self.books: dict[str, dict[str, JsonValue]] = {}
        self.trades: dict[str, list[dict[str, JsonValue]]] = {}
        for suffix in SUFFIXES:
            name = ticker(suffix)
            market = load(f"market_mention_{suffix}_active.json")["market"]
            assert isinstance(market, dict)
            self.markets[name] = market
            self.books[name] = load(f"orderbook_mention_{suffix}.json")
            raw = load(f"trades_mention_{suffix}_history.json")["trades"]
            assert isinstance(raw, list)
            self.trades[name] = [item for item in raw if isinstance(item, dict)]
        self.event = load("event_mention_vance_town_hall.json")
        self.series = load("series_vance_mention.json")
        self.series_list = load("series_mentions.json")
        self.milestones = load("milestones_mentions.json")
        self.exchange_status = load("exchange_status.json")
        self.exchange_open = True
        self.fail_trades_for: set[str] = set()

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def finalize(self, suffix: str, *, result: str, settled_at: datetime) -> None:
        """Serve a recorded market as Kalshi does once its result is final."""
        market = self.markets[ticker(suffix)]
        market["status"] = "finalized"
        market["result"] = result
        market["settlement_value_dollars"] = "1.0000" if result == "yes" else "0.0000"
        market["settlement_ts"] = settled_at.isoformat()

    def paths(self, prefix: str) -> list[str]:
        return [
            request.url.path.removeprefix("/trade-api/v2")
            for request in self.requests
            if request.url.path.removeprefix("/trade-api/v2").startswith(prefix)
        ]

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/trade-api/v2")
        if path == "/markets/trades":
            if request.url.params.get("ticker") in self.fail_trades_for:
                return httpx.Response(503, json={"error": {"code": "unavailable"}})
            return httpx.Response(200, json=self._trades(request))
        if path == "/exchange/status":
            status = json.loads(json.dumps(self.exchange_status))
            if not self.exchange_open:
                # The recorded status as Kalshi reports a trading pause on every shard.
                for entry in status["exchange_index_statuses"]:
                    entry["trading_active"] = False
            return httpx.Response(200, json=status)
        routes: dict[str, dict[str, JsonValue]] = {
            "/series": self.series_list,
            "/milestones": self.milestones,
            f"/events/{EVENT}": self.event,
            f"/series/{SERIES}": self.series,
        }
        for name, market in self.markets.items():
            routes[f"/markets/{name}"] = {"market": market}
            routes[f"/markets/{name}/orderbook"] = self.books[name]
        if path in routes:
            return httpx.Response(200, json=routes[path])
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "not found"}})

    def _trades(self, request: httpx.Request) -> dict[str, JsonValue]:
        name = request.url.params.get("ticker", "")
        raw_min = request.url.params.get("min_ts")
        since = datetime.fromtimestamp(int(raw_min), UTC) if raw_min else None
        now = self._clock()
        visible = [
            trade
            for trade in self.trades.get(name, [])
            if _created(trade) <= now and (since is None or _created(trade) >= since)
        ]
        return {"trades": cast(JsonValue, visible), "cursor": ""}


def _created(trade: dict[str, JsonValue]) -> datetime:
    return datetime.fromisoformat(str(trade["created_time"]).replace("Z", "+00:00"))
