from __future__ import annotations

from datetime import datetime
from typing import Any, cast

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.schemas import KalshiMarket, PriceSnapshot


class KalshiClientError(RuntimeError):
    pass


class KalshiClient:
    def __init__(self, base_url: str, timeout_seconds: float = 20.0) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds

    async def get_market(self, ticker: str) -> KalshiMarket:
        payload = await self._get_json(f"/markets/{ticker}")
        market_payload = cast(dict[str, Any], payload.get("market", payload))
        return parse_kalshi_market(market_payload)

    async def get_orderbook_hash(self, ticker: str) -> str:
        payload = await self._get_json(f"/markets/{ticker}/orderbook")
        return sha256_json(cast(JsonValue, payload))

    async def _get_json(self, path: str) -> dict[str, JsonValue]:
        url = f"{self._base_url}{path}"
        async with httpx.AsyncClient(timeout=self._timeout) as client:
            response = await client.get(url)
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
            yes_bid=_cent_probability(payload.get("yes_bid")),
            yes_ask=_cent_probability(payload.get("yes_ask")),
            no_bid=_cent_probability(payload.get("no_bid")),
            no_ask=_cent_probability(payload.get("no_ask")),
            last_price=_cent_probability(payload.get("last_price")),
            volume=_optional_float(payload.get("volume")),
            open_interest=_optional_float(payload.get("open_interest")),
            liquidity=_optional_float(payload.get("liquidity")),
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


def _cent_probability(value: object) -> float | None:
    number = _optional_float(value)
    if number is None:
        return None
    if number > 1.0:
        return number / 100.0
    return number


def _optional_float(value: object) -> float | None:
    if isinstance(value, int | float):
        return float(value)
    return None


def _split_sources(value: str | None) -> tuple[str, ...]:
    if value is None:
        return ()
    return tuple(part.strip() for part in value.replace(";", "\n").splitlines() if part.strip())
