from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, cast

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.venue.kalshi.budget import KalshiRequestBudget
from oracle.venue.kalshi.orderbook import OrderbookFormatError, parse_exact_orderbook
from oracle.venue.kalshi.schemas import (
    KalshiMarket,
    MarketStatus,
    OrderbookLevel,
    OrderbookSnapshot,
    PriceSnapshot,
)

logger = logging.getLogger(__name__)

QueryParams = dict[str, str | int | float | bool | None]
_MAX_REQUEST_ATTEMPTS = 3
_MAX_RETRY_DELAY_SECONDS = 2.0
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_EVENT_PAGE = 200
_EVENT_DEFAULT_KEYS = ("category", "series_ticker", "settlement_sources")


class KalshiClientError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class KalshiPageLimitError(KalshiClientError):
    """A listing still had pages left after its bounded page budget was spent."""


METADATA_CACHE_MAX_ENTRIES = 4_096


class KalshiClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
        retry_delay_seconds: float = 0.25,
        metadata_ttl_seconds: float = 3_600.0,
        clock: Callable[[], float] = time.monotonic,
        metadata_cache_max_entries: int = METADATA_CACHE_MAX_ENTRIES,
        request_budget: KalshiRequestBudget | None = None,
    ) -> None:
        if retry_delay_seconds < 0:
            raise ValueError("Kalshi retry delay must be nonnegative")
        if metadata_ttl_seconds < 0:
            raise ValueError("Kalshi metadata cache TTL must be nonnegative")
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport
        self._retry_delay_seconds = retry_delay_seconds
        # None only for recorded-payload tests; production clients share one process budget.
        self._budget = request_budget
        self._http: httpx.AsyncClient | None = None
        self._http_loop: asyncio.AbstractEventLoop | None = None
        self._events = _MetadataCache(metadata_ttl_seconds, clock, metadata_cache_max_entries)
        self._series = _MetadataCache(metadata_ttl_seconds, clock, metadata_cache_max_entries)

    async def __aenter__(self) -> KalshiClient:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        client, self._http, self._http_loop = self._http, None, None
        if client is not None and not client.is_closed:
            await client.aclose()

    async def get_market(self, ticker: str) -> KalshiMarket:
        payload = await self.get_market_payload(ticker)
        market_payload = cast(dict[str, Any], payload.get("market", payload))
        return parse_kalshi_market(market_payload)

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        """Return {"market": ...} enriched with event and series defaults.

        Lookup order: the live market, then the historical archive (markets
        settled before the cutoff), then a single-market event with that ticker.
        """
        try:
            payload = await self.get_live_market_payload(ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
            payload = await self._archived_or_event_market_payload(ticker)
        market = payload.get("market", payload)
        if not isinstance(market, dict):
            raise KalshiClientError("Kalshi market response does not contain a market object")
        return {"market": await self.enrich_market(market)}

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/markets/{ticker}")

    async def get_exchange_status_payload(self) -> dict[str, JsonValue]:
        return await self._get_json("/exchange/status")

    async def enrich_market(self, market: dict[str, JsonValue]) -> dict[str, JsonValue]:
        event_ticker = market.get("event_ticker")
        if not isinstance(event_ticker, str) or not event_ticker:
            return dict(market)
        event = await self.get_event_metadata(event_ticker)
        enriched = enrich_market_payload(market, event)
        if all(_present(enriched.get(key)) for key in _EVENT_DEFAULT_KEYS):
            return enriched
        return enrich_market_payload(market, event, await self.series_for_event(event))

    async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]:
        cached = self._events.get(event_ticker)
        if cached is not None:
            return cached
        payload = await self._get_json(f"/events/{event_ticker}")
        event = payload.get("event")
        if not isinstance(event, dict):
            raise KalshiClientError(f"Kalshi event payload is malformed: {event_ticker}")
        return self.remember_event(event)

    def remember_event(self, event: dict[str, JsonValue]) -> dict[str, JsonValue]:
        metadata = {key: value for key, value in event.items() if key != "markets"}
        event_ticker = metadata.get("event_ticker")
        if isinstance(event_ticker, str) and event_ticker:
            self._events.put(event_ticker, metadata)
        return metadata

    async def series_for_event(
        self,
        event: dict[str, JsonValue],
    ) -> dict[str, JsonValue] | None:
        if _settlement_sources_text(event.get("settlement_sources")) is not None:
            return None
        series_ticker = event.get("series_ticker")
        if not isinstance(series_ticker, str) or not series_ticker:
            return None
        try:
            series = await self.get_series_metadata(series_ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
            logger.warning("Kalshi series %s is missing; using event defaults only", series_ticker)
            self._series.put(series_ticker, {})
            return None
        return series or None

    async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]:
        cached = self._series.get(series_ticker)
        if cached is not None:
            return cached
        payload = await self.get_series_payload(series_ticker)
        series = payload.get("series")
        if not isinstance(series, dict):
            raise KalshiClientError(f"Kalshi series payload is malformed: {series_ticker}")
        metadata = series
        self._series.put(series_ticker, metadata)
        return metadata

    async def get_event_payload(self, event_ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(
            f"/events/{event_ticker}",
            params={"with_nested_markets": True},
        )

    async def get_events_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        tickers: tuple[str, ...] = (),
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        if limit is not None and not 1 <= limit <= MAX_EVENT_PAGE:
            raise ValueError(f"Kalshi event page limit must be between 1 and {MAX_EVENT_PAGE}")
        if len(tickers) > MAX_EVENT_PAGE:
            raise ValueError(f"Kalshi event ticker batches hold at most {MAX_EVENT_PAGE}")
        params: QueryParams = {"with_nested_markets": with_nested_markets}
        if status is not None:
            params["status"] = status
        if series_ticker is not None:
            params["series_ticker"] = series_ticker
        if tickers:
            params["tickers"] = ",".join(tickers)
        if min_close_ts is not None:
            params["min_close_ts"] = _unix_timestamp(min_close_ts)
        if limit is not None:
            params["limit"] = limit
        if cursor is not None:
            params["cursor"] = cursor
        return await self._get_json("/events", params=params)

    async def iter_events(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 200,
    ) -> AsyncIterator[dict[str, JsonValue]]:
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(max_pages):
            if is_cancelled is not None and is_cancelled():
                return
            payload = await self.get_events_payload(
                status=status,
                series_ticker=series_ticker,
                min_close_ts=min_close_ts,
                with_nested_markets=with_nested_markets,
                limit=MAX_EVENT_PAGE,
                cursor=cursor,
            )
            for event in _listed_objects(payload, "events"):
                yield event
            cursor = _next_cursor(payload, seen_cursors, listing="event")
            if cursor is None:
                return
        raise KalshiPageLimitError("Kalshi event listing exceeded its bounded page limit")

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

    async def get_candlesticks_payload(
        self,
        ticker: str,
        *,
        start: datetime,
        end: datetime,
        period_minutes: int,
    ) -> dict[str, JsonValue]:
        """Batch-endpoint candles for one market, with the candle in force at ``start``."""
        return await self._get_json(
            "/markets/candlesticks",
            params={
                "market_tickers": ticker,
                "start_ts": int(start.timestamp()),
                "end_ts": int(end.timestamp()),
                "period_interval": period_minutes,
                "include_latest_before_start": "true",
            },
        )

    async def get_orderbook_hash(self, ticker: str) -> str:
        payload = await self.get_orderbook_payload(ticker)
        return sha256_json(cast(JsonValue, payload))

    async def get_series_payload(self, series_ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/series/{series_ticker}")

    async def get_series_list_payload(self, *, category: str) -> dict[str, JsonValue]:
        return await self._get_json("/series", params={"category": category})

    async def get_milestones_payload(
        self,
        *,
        category: str,
        minimum_start_date: datetime,
        limit: int = MAX_EVENT_PAGE,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        params: QueryParams = {
            "category": category,
            "minimum_start_date": minimum_start_date.astimezone(UTC).isoformat(),
            "limit": limit,
        }
        if cursor is not None:
            params["cursor"] = cursor
        return await self._get_json("/milestones", params=params)

    async def get_trades_payload(
        self,
        *,
        ticker: str,
        min_ts: datetime | None = None,
        limit: int = 1_000,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        if not 1 <= limit <= 1_000:
            raise ValueError("Kalshi trade page limit must be between 1 and 1000")
        params: QueryParams = {"ticker": ticker, "limit": limit}
        if min_ts is not None:
            params["min_ts"] = _unix_timestamp(min_ts)
        if cursor is not None:
            params["cursor"] = cursor
        return await self._get_json("/markets/trades", params=params)

    async def get_historical_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        return await self._get_json(f"/historical/markets/{ticker}")

    async def get_historical_cutoff_payload(self) -> dict[str, JsonValue]:
        return await self._get_json("/historical/cutoff")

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
            for market in _listed_objects(payload, "markets"):
                yield market
            cursor = _next_cursor(payload, seen_cursors, listing="market")
            if cursor is None:
                return
        raise KalshiPageLimitError("Kalshi market listing exceeded its bounded page limit")

    async def _get_json(
        self,
        path: str,
        *,
        params: QueryParams | None = None,
    ) -> dict[str, JsonValue]:
        url = f"{self._base_url}{path}"
        client = self._client()
        for attempt in range(_MAX_REQUEST_ATTEMPTS):
            if self._budget is not None:
                await self._budget.acquire()
            try:
                response = await client.get(url, params=params)
            except httpx.TransportError as exc:
                if attempt + 1 == _MAX_REQUEST_ATTEMPTS:
                    raise KalshiClientError(f"Kalshi request failed: {url}: {exc}") from exc
                await asyncio.sleep(self._retry_delay_seconds * float(2**attempt))
                continue
            if response.status_code < 400:
                return cast(dict[str, JsonValue], response.json())
            if (
                response.status_code in _RETRYABLE_STATUS_CODES
                and attempt + 1 < _MAX_REQUEST_ATTEMPTS
            ):
                if response.status_code == 429 and self._budget is not None:
                    # Rate limiting is shared: every loop waits, not only this request.
                    self._budget.pause(
                        _retry_after(response) or self._retry_delay(response, attempt)
                    )
                else:
                    await asyncio.sleep(self._retry_delay(response, attempt))
                continue
            raise KalshiClientError(
                f"Kalshi request failed with {response.status_code}: {url}",
                status_code=response.status_code,
            )
        raise AssertionError("Kalshi request attempts ended without a result")

    def _client(self) -> httpx.AsyncClient:
        # An AsyncClient's connection pool is bound to the loop that first used it.
        loop = asyncio.get_running_loop()
        if self._http is None or self._http.is_closed or self._http_loop is not loop:
            self._http = httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
                trust_env=False,
            )
            self._http_loop = loop
        return self._http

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

    async def _archived_or_event_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        try:
            return await self.get_historical_market_payload(ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
        return await self._market_payload_from_event(ticker)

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
        event = payload.get("event")
        if isinstance(event, dict):
            self.remember_event(event)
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


class _MetadataCache:
    """TTL cache bounded in size: a long-lived supervisor sees thousands of new events a day."""

    def __init__(
        self,
        ttl_seconds: float,
        clock: Callable[[], float],
        max_entries: int = METADATA_CACHE_MAX_ENTRIES,
    ) -> None:
        if max_entries < 1:
            raise ValueError("Kalshi metadata cache must hold at least one entry")
        self._ttl = ttl_seconds
        self._clock = clock
        self._max_entries = max_entries
        self._entries: dict[str, tuple[float, dict[str, JsonValue]]] = {}

    @property
    def size(self) -> int:
        # Not __len__: an empty cache would be falsy and `cache or default()` would drop it.
        return len(self._entries)

    def get(self, key: str) -> dict[str, JsonValue] | None:
        entry = self._entries.get(key)
        if entry is None:
            return None
        if entry[0] <= self._clock():
            del self._entries[key]
            return None
        return entry[1]

    def put(self, key: str, value: dict[str, JsonValue]) -> None:
        now = self._clock()
        self._entries.pop(key, None)
        if len(self._entries) >= self._max_entries:
            self._entries = {
                cached: entry for cached, entry in self._entries.items() if entry[0] > now
            }
        while len(self._entries) >= self._max_entries:
            # Insertion order is expiry order because every entry shares one TTL.
            del self._entries[next(iter(self._entries))]
        self._entries[key] = (now + self._ttl, value)


def enrich_market_payload(
    market: dict[str, JsonValue],
    event: dict[str, JsonValue],
    series: dict[str, JsonValue] | None = None,
) -> dict[str, JsonValue]:
    """Fill market fields that Kalshi publishes only on the event or series.

    Every path that builds a contract version (universe scan, paper dispatch,
    settlement) must enrich through this function so content hashes agree.
    """
    enriched = dict(market)
    defaults: tuple[tuple[str, str], ...] = (
        ("category", "category"),
        ("series_ticker", "ticker"),
    )
    for market_key, series_key in defaults:
        if _present(enriched.get(market_key)):
            continue
        value = event.get(market_key)
        if not _present(value) and series is not None:
            value = series.get(series_key)
        if _present(value):
            enriched[market_key] = value
    if not _present(enriched.get("settlement_sources")):
        sources = _settlement_sources_text(event.get("settlement_sources"))
        if sources is None and series is not None:
            sources = _settlement_sources_text(series.get("settlement_sources"))
        if sources is not None:
            enriched["settlement_sources"] = sources
    return enriched


def parse_kalshi_market(payload: dict[str, Any]) -> KalshiMarket:
    return KalshiMarket(
        ticker=_required_str(payload, "ticker"),
        event_ticker=_optional_str(payload, "event_ticker"),
        series_ticker=_optional_str(payload, "series_ticker"),
        title=_required_str(payload, "title"),
        subtitle=_optional_str(payload, "subtitle"),
        yes_sub_title=_optional_str(payload, "yes_sub_title"),
        no_sub_title=_optional_str(payload, "no_sub_title"),
        category=_optional_str(payload, "category"),
        rules_primary=_optional_str(payload, "rules_primary"),
        rules_secondary=_optional_str(payload, "rules_secondary"),
        settlement_sources=_split_sources(_optional_str(payload, "settlement_sources")),
        close_time=_optional_datetime(payload, "close_time"),
        expected_expiration_time=_optional_datetime(payload, "expected_expiration_time"),
        latest_expiration_time=_optional_datetime(payload, "latest_expiration_time"),
        occurrence_datetime=_optional_datetime(payload, "occurrence_datetime"),
        updated_time=_optional_datetime(payload, "updated_time"),
        mve_collection_ticker=_optional_str(payload, "mve_collection_ticker"),
        mve_selected_legs=_object_tuple(payload.get("mve_selected_legs")),
        is_provisional=payload.get("is_provisional") is True,
        market_type=_optional_str(payload, "market_type"),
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
        price_snapshot=_price_snapshot(payload),
        raw=cast(dict[str, JsonValue], payload),
    )


def parse_kalshi_orderbook(payload: dict[str, Any]) -> OrderbookSnapshot:
    if not isinstance(payload.get("orderbook_fp"), dict) and not isinstance(
        payload.get("orderbook"), dict
    ):
        return OrderbookSnapshot()
    try:
        exact = parse_exact_orderbook(cast(dict[str, JsonValue], payload))
    except OrderbookFormatError as exc:
        raise KalshiClientError(f"Kalshi orderbook is malformed: {exc}") from exc
    return OrderbookSnapshot(
        yes_bids=tuple(
            OrderbookLevel(price=float(level.price), quantity=float(level.quantity))
            for level in exact.yes_bids
        ),
        no_bids=tuple(
            OrderbookLevel(price=float(level.price), quantity=float(level.quantity))
            for level in exact.no_bids
        ),
    )


def exchange_trading_active(payload: dict[str, JsonValue], exchange_index: int) -> bool:
    """Whether Kalshi permits trading on one shard (GET /exchange/status).

    The top-level flags describe shard 0 only; they stand in for other shards only when Kalshi
    omits the per-index breakdown.
    """
    statuses = payload.get("exchange_index_statuses")
    if isinstance(statuses, list):
        for entry in statuses:
            if isinstance(entry, dict) and entry.get("exchange_index") == exchange_index:
                return entry.get("exchange_active") is True and entry.get("trading_active") is True
        return False
    return payload.get("exchange_active") is True and payload.get("trading_active") is True


def _price_snapshot(payload: dict[str, Any]) -> PriceSnapshot:
    yes_bid_size = _first_float(payload, "yes_bid_size_fp", "yes_bid_size")
    yes_ask_size = _first_float(payload, "yes_ask_size_fp", "yes_ask_size")
    # Kalshi reports an empty side as a 0.0000 / 1.0000 quote with size 0. The
    # NO quotes are complements of the same YES levels, so they are empty too.
    no_yes_bid = yes_bid_size == 0
    no_yes_ask = yes_ask_size == 0
    return PriceSnapshot(
        yes_bid=None if no_yes_bid else _probability(payload, "yes_bid_dollars", "yes_bid"),
        yes_ask=None if no_yes_ask else _probability(payload, "yes_ask_dollars", "yes_ask"),
        no_bid=None if no_yes_ask else _probability(payload, "no_bid_dollars", "no_bid"),
        no_ask=None if no_yes_bid else _probability(payload, "no_ask_dollars", "no_ask"),
        yes_bid_size=yes_bid_size,
        yes_ask_size=yes_ask_size,
        no_bid_size=_first_float(payload, "no_bid_size_fp", "no_bid_size"),
        no_ask_size=_first_float(payload, "no_ask_size_fp", "no_ask_size"),
        last_price=_probability(payload, "last_price_dollars", "last_price"),
        volume=_first_float(payload, "volume_fp", "volume"),
        open_interest=_first_float(payload, "open_interest_fp", "open_interest"),
    )


def _present(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _listed_objects(payload: dict[str, JsonValue], key: str) -> tuple[dict[str, JsonValue], ...]:
    values = payload.get(key)
    if not isinstance(values, list):
        raise KalshiClientError(f"Kalshi {key[:-1]} listing returned a malformed {key[:-1]} list")
    if any(not isinstance(value, dict) for value in values):
        raise KalshiClientError(f"Kalshi {key[:-1]} listing contained a malformed {key[:-1]}")
    return tuple(cast(dict[str, JsonValue], value) for value in values)


def _next_cursor(payload: dict[str, JsonValue], seen: set[str], *, listing: str) -> str | None:
    cursor = payload.get("cursor")
    if cursor is None or cursor == "":
        return None
    if not isinstance(cursor, str):
        raise KalshiClientError(f"Kalshi {listing} listing returned a malformed cursor")
    if cursor in seen:
        raise KalshiClientError(f"Kalshi {listing} listing repeated its pagination cursor")
    seen.add(cursor)
    return cursor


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
    return enrich_market_payload(market, event)


def _settlement_sources_text(value: object) -> str | None:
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


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("Retry-After")
    if value is None:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        return None
