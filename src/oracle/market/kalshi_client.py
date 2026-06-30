from __future__ import annotations

from datetime import datetime
from typing import Any, cast

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.schemas import KalshiMarket, PriceSnapshot

QueryParams = dict[str, str | int | float | bool | None]


class KalshiClientError(RuntimeError):
    pass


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
        return await self._get_json(f"/markets/{ticker}")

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

    async def _get_json(
        self,
        path: str,
        *,
        params: QueryParams | None = None,
    ) -> dict[str, JsonValue]:
        url = f"{self._base_url}{path}"
        async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
            response = await client.get(url, params=params)
        if response.status_code >= 400:
            raise KalshiClientError(f"Kalshi request failed with {response.status_code}: {url}")
        return cast(dict[str, JsonValue], response.json())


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
