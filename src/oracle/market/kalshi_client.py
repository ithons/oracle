from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any, cast

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.schemas import (
    KalshiMarket,
    MarketStatus,
    OrderbookLevel,
    OrderbookSnapshot,
    PriceSnapshot,
)

QueryParams = dict[str, str | int | float | bool | None]
_MAX_REQUEST_ATTEMPTS = 3
_MAX_RETRY_DELAY_SECONDS = 2.0
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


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
        retry_delay_seconds: float = 0.25,
    ) -> None:
        if retry_delay_seconds < 0:
            raise ValueError("Kalshi retry delay must be nonnegative")
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport
        self._retry_delay_seconds = retry_delay_seconds

    async def get_market(self, ticker: str) -> KalshiMarket:
        payload = await self.get_market_payload(ticker)
        market_payload = cast(dict[str, Any], payload.get("market", payload))
        return parse_kalshi_market(market_payload)

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        try:
            return await self.get_live_market_payload(ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
        return await self._market_payload_from_event(ticker)

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/markets/{ticker}")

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

    async def get_series_payload(self, series_ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/series/{series_ticker}")

    async def get_historical_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/historical/markets/{ticker}")

    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        event_ticker: str | None = None,
        tickers: tuple[str, ...] = (),
        min_close_ts: datetime | None = None,
        max_close_ts: datetime | None = None,
        mve_filter: str | None = None,
    ) -> dict[str, JsonValue]:
        if limit is not None and not 1 <= limit <= 1_000:
            raise ValueError("Kalshi market page limit must be between 1 and 1000")
        if mve_filter not in {None, "only", "exclude"}:
            raise ValueError("Kalshi MVE filter must be 'only' or 'exclude'")
        if status in {"unopened", "open", "paused"} and (
            min_close_ts is not None or max_close_ts is not None
        ):
            raise ValueError("Kalshi close-time filters are incompatible with open statuses")
        params: QueryParams = {}
        if status is not None:
            params["status"] = status
        if series_ticker is not None:
            params["series_ticker"] = series_ticker
        if limit is not None:
            params["limit"] = limit
        if cursor is not None:
            params["cursor"] = cursor
        if event_ticker is not None:
            params["event_ticker"] = event_ticker
        if tickers:
            params["tickers"] = ",".join(tickers)
        if min_close_ts is not None:
            params["min_close_ts"] = _unix_timestamp(min_close_ts)
        if max_close_ts is not None:
            params["max_close_ts"] = _unix_timestamp(max_close_ts)
        if mve_filter is not None:
            params["mve_filter"] = mve_filter
        return await self._get_json("/markets", params=params)

    async def iter_markets(
        self,
        *,
        limit: int = 1_000,
        min_close_ts: datetime | None = None,
        max_close_ts: datetime | None = None,
        mve_filter: str | None = None,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 100,
    ) -> AsyncIterator[dict[str, JsonValue]]:
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(max_pages):
            if is_cancelled is not None and is_cancelled():
                return
            payload = await self.get_markets_payload(
                limit=limit,
                cursor=cursor,
                min_close_ts=min_close_ts,
                max_close_ts=max_close_ts,
                mve_filter=mve_filter,
            )
            markets = payload.get("markets")
            if not isinstance(markets, list):
                raise KalshiClientError("Kalshi market listing returned a malformed market list")
            for market in markets:
                if not isinstance(market, dict):
                    raise KalshiClientError("Kalshi market listing contained a malformed market")
                yield market
            next_cursor = payload.get("cursor")
            if next_cursor in {None, ""}:
                return
            if not isinstance(next_cursor, str):
                raise KalshiClientError("Kalshi market listing returned a malformed cursor")
            if next_cursor in seen_cursors:
                raise KalshiClientError("Kalshi market listing repeated its pagination cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        raise KalshiClientError("Kalshi market listing exceeded its bounded page limit")

    async def _get_json(
        self,
        path: str,
        *,
        params: QueryParams | None = None,
    ) -> dict[str, JsonValue]:
        url = f"{self._base_url}{path}"
        async with httpx.AsyncClient(
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            for attempt in range(_MAX_REQUEST_ATTEMPTS):
                try:
                    response = await client.get(url, params=params)
                except httpx.TransportError as exc:
                    if attempt + 1 == _MAX_REQUEST_ATTEMPTS:
                        raise KalshiClientError(
                            f"Kalshi request failed: {url}: {exc}"
                        ) from exc
                    await asyncio.sleep(
                        self._retry_delay_seconds * float(2**attempt)
                    )
                    continue
                if response.status_code < 400:
                    return cast(dict[str, JsonValue], response.json())
                if (
                    response.status_code in _RETRYABLE_STATUS_CODES
                    and attempt + 1 < _MAX_REQUEST_ATTEMPTS
                ):
                    await asyncio.sleep(self._retry_delay(response, attempt))
                    continue
                raise KalshiClientError(
                    f"Kalshi request failed with {response.status_code}: {url}",
                    status_code=response.status_code,
                )
        raise AssertionError("Kalshi request attempts ended without a result")

    def _retry_delay(self, response: httpx.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after is not None:
            try:
                return min(_MAX_RETRY_DELAY_SECONDS, max(0.0, float(retry_after)))
            except ValueError:
                pass
        return min(
            _MAX_RETRY_DELAY_SECONDS,
            self._retry_delay_seconds * float(2**attempt),
        )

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
        series_ticker=_optional_str(payload, "series_ticker"),
        title=_required_str(payload, "title"),
        subtitle=_optional_str(payload, "subtitle"),
        category=_optional_str(payload, "category"),
        rules_primary=_optional_str(payload, "rules_primary"),
        rules_secondary=_optional_str(payload, "rules_secondary"),
        settlement_sources=_split_sources(_optional_str(payload, "settlement_sources")),
        close_time=_optional_datetime(payload, "close_time"),
        expected_expiration_time=_optional_datetime(payload, "expected_expiration_time"),
        latest_expiration_time=_optional_datetime(payload, "latest_expiration_time"),
        updated_time=_optional_datetime(payload, "updated_time"),
        mve_collection_ticker=_optional_str(payload, "mve_collection_ticker"),
        mve_selected_legs=_object_tuple(payload.get("mve_selected_legs")),
        is_provisional=payload.get("is_provisional") is True,
        price_level_structure=_optional_str(payload, "price_level_structure"),
        notional_value=_first_float(payload, "notional_value_dollars", "notional_value"),
        can_close_early=payload.get("can_close_early") is True,
        early_close_condition=_optional_str(payload, "early_close_condition"),
        volume_24h=_first_float(payload, "volume_24h_fp", "volume_24h"),
        status=_optional_market_status(payload),
        result=_optional_str(payload, "result"),
        settlement_ts=_optional_datetime(payload, "settlement_ts"),
        settlement_value=_probability(
            payload,
            "settlement_value_dollars",
            "settlement_value",
        ),
        price_snapshot=PriceSnapshot(
            yes_bid=_probability(payload, "yes_bid_dollars", "yes_bid"),
            yes_ask=_probability(payload, "yes_ask_dollars", "yes_ask"),
            no_bid=_probability(payload, "no_bid_dollars", "no_bid"),
            no_ask=_probability(payload, "no_ask_dollars", "no_ask"),
            yes_bid_size=_first_float(payload, "yes_bid_size_fp", "yes_bid_size"),
            yes_ask_size=_first_float(payload, "yes_ask_size_fp", "yes_ask_size"),
            no_bid_size=_first_float(payload, "no_bid_size_fp", "no_bid_size"),
            no_ask_size=_first_float(payload, "no_ask_size_fp", "no_ask_size"),
            last_price=_probability(payload, "last_price_dollars", "last_price"),
            volume=_first_float(payload, "volume_fp", "volume"),
            open_interest=_first_float(payload, "open_interest_fp", "open_interest"),
        ),
        raw=cast(dict[str, JsonValue], payload),
    )


def parse_kalshi_orderbook(payload: dict[str, Any]) -> OrderbookSnapshot:
    fixed_point = payload.get("orderbook_fp")
    if isinstance(fixed_point, dict):
        return OrderbookSnapshot(
            yes_bids=_parse_orderbook_levels(
                fixed_point.get("yes_dollars"),
                fixed_point=True,
            ),
            no_bids=_parse_orderbook_levels(
                fixed_point.get("no_dollars"),
                fixed_point=True,
            ),
        )

    legacy = payload.get("orderbook")
    if not isinstance(legacy, dict):
        return OrderbookSnapshot()
    return OrderbookSnapshot(
        yes_bids=_parse_orderbook_levels(legacy.get("yes"), fixed_point=False),
        no_bids=_parse_orderbook_levels(legacy.get("no"), fixed_point=False),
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
    if not enriched.get("series_ticker") and isinstance(event.get("series_ticker"), str):
        enriched["series_ticker"] = event["series_ticker"]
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


def _optional_market_status(payload: dict[str, Any]) -> MarketStatus | None:
    value = payload.get("status")
    if value is None:
        return None
    if not isinstance(value, str):
        raise KalshiClientError("Kalshi market payload has a non-string status")
    normalized = value.strip().lower()
    aliases = {
        "unopened": MarketStatus.INITIALIZED,
        "open": MarketStatus.ACTIVE,
        "paused": MarketStatus.INACTIVE,
        "settled": MarketStatus.FINALIZED,
    }
    try:
        return aliases[normalized] if normalized in aliases else MarketStatus(normalized)
    except ValueError as exc:
        raise KalshiClientError(f"Kalshi market payload has unknown status: {value}") from exc


def _unix_timestamp(value: datetime) -> int:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Kalshi timestamp filters must include a UTC offset")
    return int(value.timestamp())


def _object_tuple(value: object) -> tuple[dict[str, JsonValue], ...]:
    if value is None:
        return ()
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise KalshiClientError("Kalshi MVE selected legs must be a list of objects")
    return tuple(cast(dict[str, JsonValue], item) for item in value)


def _parse_orderbook_levels(
    value: object,
    *,
    fixed_point: bool,
) -> tuple[OrderbookLevel, ...]:
    if value is None:
        return ()
    if not isinstance(value, list):
        raise KalshiClientError("Kalshi orderbook side must be a list")
    levels: list[OrderbookLevel] = []
    for entry in value:
        if not isinstance(entry, list | tuple) or len(entry) < 2:
            raise KalshiClientError("Kalshi orderbook level must contain price and quantity")
        price = _orderbook_decimal(entry[0], field="price")
        quantity = _orderbook_decimal(entry[1], field="quantity")
        if not fixed_point:
            if price != price.to_integral_value():
                raise KalshiClientError(
                    f"Kalshi legacy orderbook price must be integral cents: {price}"
                )
            price /= Decimal(100)
        if not Decimal(0) <= price <= Decimal(1):
            raise KalshiClientError(f"Kalshi orderbook price is outside [0, 1]: {price}")
        if quantity < 0:
            raise KalshiClientError(f"Kalshi orderbook quantity is negative: {quantity}")
        levels.append(OrderbookLevel(price=float(price), quantity=float(quantity)))
    return tuple(sorted(levels, key=lambda level: level.price))


def _orderbook_decimal(value: object, *, field: str) -> Decimal:
    if isinstance(value, bool):
        raise KalshiClientError(f"Kalshi orderbook {field} is not numeric: {value}")
    if isinstance(value, int | float | str):
        try:
            result = Decimal(str(value))
        except InvalidOperation as exc:
            raise KalshiClientError(
                f"Kalshi orderbook {field} is not numeric: {value}"
            ) from exc
        if result.is_finite():
            return result
    raise KalshiClientError(f"Kalshi orderbook {field} is not finite: {value}")


def _probability(payload: dict[str, Any], *keys: str) -> float | None:
    for key in keys:
        value = payload.get(key)
        if value is None:
            continue
        number = _probability_decimal(value, key=key)
        if key.endswith("_dollars"):
            if not Decimal(0) <= number <= Decimal(1):
                raise KalshiClientError(
                    f"Kalshi fixed-point probability {key} is outside [0, 1]: {number}"
                )
            return float(number)
        if number != number.to_integral_value():
            raise KalshiClientError(
                f"Kalshi legacy probability {key} must be integral cents: {number}"
            )
        if not Decimal(0) <= number <= Decimal(100):
            raise KalshiClientError(
                f"Kalshi legacy probability {key} is outside [0, 100]: {number}"
            )
        return float(number / Decimal(100))
    return None


def _probability_decimal(value: object, *, key: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, int | float | str):
        raise KalshiClientError(f"Kalshi probability {key} is not numeric: {value}")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise KalshiClientError(f"Kalshi probability {key} is not numeric: {value}") from exc
    if not number.is_finite():
        raise KalshiClientError(f"Kalshi probability {key} is not finite: {value}")
    return number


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


def _split_sources(value: str | None) -> tuple[str, ...]:
    if value is None:
        return ()
    return tuple(part.strip() for part in value.replace(";", "\n").splitlines() if part.strip())
