from __future__ import annotations

from datetime import datetime
from typing import Any, cast

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.schemas import KalshiMarket, PriceSnapshot

QueryParams = dict[str, str | int | float | bool | None]


class KalshiClientError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class KalshiClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport

    async def get_market(self, ticker: str) -> KalshiMarket:
        payload = await self.get_market_payload(ticker)
        market_payload = cast(dict[str, Any], payload.get("market", payload))
        return parse_kalshi_market(market_payload)

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        try:
            return await self._get_json(f"/markets/{ticker}")
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
        return await self._market_payload_from_event(ticker)

    async def get_event_payload(self, event_ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(
            f"/events/{event_ticker}",
            params={"with_nested_markets": True},
        )

    async def get_orderbook_payload(
        self,
        ticker: str,
        *,
        depth: int | None = None,
    ) -> dict[str, JsonValue]:
        params: QueryParams = {}
        if depth is not None:
            params["depth"] = depth
        return await self._get_json(f"/markets/{ticker}/orderbook", params=params)

    async def get_orderbook_hash(self, ticker: str) -> str:
        payload = await self.get_orderbook_payload(ticker)
        return sha256_json(cast(JsonValue, payload))

    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        params: QueryParams = {}
        if status is not None:
            params["status"] = status
        if series_ticker is not None:
            params["series_ticker"] = series_ticker
        if limit is not None:
            params["limit"] = limit
        if cursor is not None:
            params["cursor"] = cursor
        return await self._get_json("/markets", params=params)

    async def _get_json(
        self,
        path: str,
        *,
        params: QueryParams | None = None,
    ) -> dict[str, JsonValue]:
        url = f"{self._base_url}{path}"
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
            ) as client:
                response = await client.get(url, params=params)
        except httpx.HTTPError as exc:
            raise KalshiClientError(f"Kalshi request failed: {url}: {exc}") from exc
        if response.status_code >= 400:
            raise KalshiClientError(
                f"Kalshi request failed with {response.status_code}: {url}",
                status_code=response.status_code,
            )
        return cast(dict[str, JsonValue], response.json())

    async def _market_payload_from_event(self, event_ticker: str) -> dict[str, JsonValue]:
        try:
            payload = await self.get_event_payload(event_ticker)
        except KalshiClientError as exc:
            if exc.status_code == 404:
                raise KalshiClientError(
                    f"Kalshi ticker was not found as a market or event: {event_ticker}",
                    status_code=404,
                ) from exc
            raise
        markets = _event_markets(payload)
        if len(markets) == 1:
            return {"market": _market_with_event_defaults(markets[0], payload)}
        if markets:
            choices = ", ".join(_market_choice(market) for market in markets[:12])
            suffix = " ..." if len(markets) > 12 else ""
            raise KalshiClientError(
                f"Kalshi event {event_ticker} contains {len(markets)} markets. "
                f"Specify one market ticker instead. Available markets: {choices}{suffix}",
                status_code=404,
            )
        raise KalshiClientError(
            f"Kalshi event {event_ticker} has no markets",
            status_code=404,
        )


def parse_kalshi_market(payload: dict[str, Any]) -> KalshiMarket:
    return KalshiMarket(
        ticker=_required_str(payload, "ticker"),
        event_ticker=_optional_str(payload, "event_ticker"),
        title=_required_str(payload, "title"),
        subtitle=_optional_str(payload, "subtitle"),
        category=_optional_str(payload, "category"),
        rules_primary=_optional_str(payload, "rules_primary"),
        rules_secondary=_optional_str(payload, "rules_secondary"),
        settlement_sources=_split_sources(_optional_str(payload, "settlement_sources")),
        close_time=_optional_datetime(payload, "close_time"),
        expected_expiration_time=_optional_datetime(payload, "expected_expiration_time"),
        latest_expiration_time=_optional_datetime(payload, "latest_expiration_time"),
        price_snapshot=PriceSnapshot(
            yes_bid=_probability(payload, "yes_bid_dollars", "yes_bid"),
            yes_ask=_probability(payload, "yes_ask_dollars", "yes_ask"),
            no_bid=_probability(payload, "no_bid_dollars", "no_bid"),
            no_ask=_probability(payload, "no_ask_dollars", "no_ask"),
            last_price=_probability(payload, "last_price_dollars", "last_price"),
            volume=_first_float(payload, "volume_fp", "volume"),
            open_interest=_first_float(payload, "open_interest_fp", "open_interest"),
            liquidity=_first_float(payload, "liquidity_dollars", "liquidity"),
        ),
        raw=cast(dict[str, JsonValue], payload),
    )


def _event_markets(payload: dict[str, JsonValue]) -> tuple[dict[str, Any], ...]:
    markets = payload.get("markets")
    if isinstance(markets, list) and markets:
        return tuple(cast(dict[str, Any], market) for market in markets if isinstance(market, dict))
    event = payload.get("event")
    markets = event.get("markets") if isinstance(event, dict) else None
    if not isinstance(markets, list):
        return ()
    return tuple(cast(dict[str, Any], market) for market in markets if isinstance(market, dict))


def _market_with_event_defaults(
    market: dict[str, Any],
    event_payload: dict[str, JsonValue],
) -> dict[str, Any]:
    event = event_payload.get("event")
    if not isinstance(event, dict):
        return market
    enriched = dict(market)
    if not enriched.get("category") and isinstance(event.get("category"), str):
        enriched["category"] = event["category"]
    if not enriched.get("settlement_sources"):
        sources = _event_settlement_sources(event.get("settlement_sources"))
        if sources:
            enriched["settlement_sources"] = sources
    return enriched


def _event_settlement_sources(value: object) -> str | None:
    if isinstance(value, str) and value.strip():
        return value
    if not isinstance(value, list):
        return None
    parts: list[str] = []
    for source in value:
        if not isinstance(source, dict):
            continue
        name = source.get("name")
        url = source.get("url")
        if isinstance(name, str) and isinstance(url, str):
            parts.append(f"{name}: {url}")
        elif isinstance(name, str):
            parts.append(name)
        elif isinstance(url, str):
            parts.append(url)
    return "\n".join(parts) if parts else None


def _market_choice(market: dict[str, Any]) -> str:
    ticker = market.get("ticker")
    subtitle = market.get("subtitle") or market.get("yes_sub_title") or market.get("title")
    if isinstance(ticker, str) and isinstance(subtitle, str) and subtitle.strip():
        return f"{ticker} ({subtitle.strip()})"
    if isinstance(ticker, str):
        return ticker
    return "<unknown>"


def _required_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise KalshiClientError(f"Kalshi market payload missing required string field: {key}")
    return value


def _optional_str(payload: dict[str, Any], key: str) -> str | None:
    value = payload.get(key)
    return value if isinstance(value, str) and value.strip() else None


def _optional_datetime(payload: dict[str, Any], key: str) -> datetime | None:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _probability(payload: dict[str, Any], *keys: str) -> float | None:
    for key in keys:
        value = payload.get(key)
        number = _optional_float(value)
        if number is None:
            continue
        if key.endswith("_dollars"):
            return number
        if number > 1.0:
            return number / 100.0
        return number
    return None


def _first_float(payload: dict[str, Any], *keys: str) -> float | None:
    for key in keys:
        number = _optional_float(payload.get(key))
        if number is not None:
            return number
    return None


def _optional_float(value: object) -> float | None:
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _cent_probability(value: object) -> float | None:
    number = _optional_float(value)
    if number is None:
        return None
    if number > 1.0:
        return number / 100.0
    return number


def _split_sources(value: str | None) -> tuple[str, ...]:
    if value is None:
        return ()
    return tuple(part.strip() for part in value.replace(";", "\n").splitlines() if part.strip())
