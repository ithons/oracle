from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx

from oracle.core.types import JsonValue

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "kalshi"
# A clock a few hours after the public payloads in tests/fixtures/kalshi were recorded.
RECORDED_AT = datetime(2026, 10, 22, 9, 0, tzinfo=UTC)
BASE_URL = "https://kalshi.test/trade-api/v2"


def load_fixture(name: str) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], json.loads((FIXTURES / name).read_text()))


def recorded_market(name: str) -> dict[str, JsonValue]:
    market = load_fixture(name)["market"]
    assert isinstance(market, dict)
    return market


class RecordedKalshi:
    """Serves recorded public Kalshi responses over an httpx mock transport."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        nested = load_fixture("events_open_nested.json")
        self._events = cast(list[dict[str, JsonValue]], nested["events"])
        self._market = recorded_market("market_nba_game.json")
        self._event = load_fixture("event_nba_game_plain.json")
        self.series = load_fixture("series_nba_game.json")
        self.orderbook = load_fixture("orderbook_nba_game.json")
        self.exchange_status = load_fixture("exchange_status.json")
        # A recorded batch candlestick response, served for whichever ticker is asked for.
        self.candles: dict[str, JsonValue] | None = None

    @property
    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self._handle)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path.removeprefix("/trade-api/v2")
        if path == "/events":
            return httpx.Response(200, json=self._events_response(request))
        if path == "/markets/candlesticks" and self.candles is not None:
            return httpx.Response(200, json=self._candles_response(request))
        routes: dict[str, dict[str, JsonValue]] = {
            f"/markets/{self._market['ticker']}": {"market": self._market},
            f"/markets/{self._market['ticker']}/orderbook": self.orderbook,
            f"/events/{self._market['event_ticker']}": self._event,
            "/series/KXNBAGAME": self.series,
            "/exchange/status": self.exchange_status,
        }
        if path in routes:
            return httpx.Response(200, json=routes[path])
        return httpx.Response(404, json={"error": {"code": "not_found", "message": "not found"}})

    def finalize_recorded_market(self, *, result: str, settled_at: datetime) -> None:
        """Serve the recorded market as Kalshi does once its result is final."""
        self._market["status"] = "finalized"
        self._market["result"] = result
        self._market["settlement_value_dollars"] = "1.0000" if result == "yes" else "0.0000"
        self._market["settlement_ts"] = settled_at.isoformat()

    def restrict_to_recorded_market(self) -> None:
        """List only the market whose book and event are recorded, so scans can trade it."""
        ticker = self._market["ticker"]
        kept: list[dict[str, JsonValue]] = []
        for event in self._events:
            markets = event.get("markets")
            nested = [
                market
                for market in (markets if isinstance(markets, list) else [])
                if isinstance(market, dict) and market.get("ticker") == ticker
            ]
            if nested:
                kept.append({**event, "markets": cast(JsonValue, nested)})
        self._events = kept

    def _candles_response(self, request: httpx.Request) -> dict[str, JsonValue]:
        assert self.candles is not None
        markets = self.candles["markets"]
        assert isinstance(markets, list) and isinstance(markets[0], dict)
        ticker = request.url.params["market_tickers"]
        return {"markets": [{**markets[0], "market_ticker": ticker}]}

    def _events_response(self, request: httpx.Request) -> dict[str, JsonValue]:
        tickers = request.url.params.get("tickers")
        if tickers is None:
            index = [
                {key: value for key, value in event.items() if key != "markets"}
                for event in self._events
            ]
            return {"events": cast(JsonValue, index), "cursor": ""}
        wanted = set(tickers.split(","))
        events = [event for event in self._events if event["event_ticker"] in wanted]
        return {"events": cast(JsonValue, events), "cursor": ""}
