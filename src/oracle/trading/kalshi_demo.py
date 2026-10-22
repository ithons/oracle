from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import cast

import httpx

from oracle.core.types import JsonValue
from oracle.trading.kalshi_auth import KalshiRequestSigner
from oracle.trading.schemas import BrokerId, OrderIntent, OutcomeSide
from oracle.trading.types import price_to_decimal_string, quantity_to_decimal_string


class KalshiBrokerError(RuntimeError):
    pass


class SubmissionUnknownError(KalshiBrokerError):
    def __init__(self, client_order_id: str) -> None:
        super().__init__("order submission acknowledgement is unknown; reconciliation is required")
        self.client_order_id = client_order_id


@dataclass(frozen=True, slots=True)
class DemoSubmission:
    client_order_id: str
    order_id: str
    fill_count: str
    remaining_count: str
    timestamp_ms: int


class OrderLookupStatus(StrEnum):
    FOUND = "found"
    # Not in live or historical orders after a full scan. Kalshi data can lag writes, so this
    # still never licenses a resubmission; the intent stays submission_unknown.
    NOT_FOUND = "not_found"


@dataclass(frozen=True, slots=True)
class OrderLookup:
    status: OrderLookupStatus
    order: dict[str, JsonValue] | None = None
    source: str | None = None


_ORDER_PAGE_LIMIT = 1_000
_MAX_ORDER_PAGES = 100


def v2_book_order(side: OutcomeSide, limit_price_units: int) -> tuple[str, int]:
    """Map a buy of `side` at its own-leg limit to V2 (book side, YES-leg price units).

    POST /portfolio/events/orders quotes every event market from the YES leg: `bid` buys YES
    and `ask` sells YES, which is buying NO at 1 - price.
    """
    if not 0 < limit_price_units < 10_000:
        raise KalshiBrokerError("order limit must lie strictly between 0 and 1")
    if side is OutcomeSide.YES:
        return "bid", limit_price_units
    return "ask", 10_000 - limit_price_units


class KalshiDemoBroker:
    def __init__(
        self,
        *,
        signer: KalshiRequestSigner,
        base_url: str = "https://external-api.demo.kalshi.co/trade-api/v2",
        timeout_seconds: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
        timestamp_ms: Callable[[], int] | None = None,
    ) -> None:
        normalized = base_url.rstrip("/")
        if normalized != "https://external-api.demo.kalshi.co/trade-api/v2" and not isinstance(
            transport, httpx.MockTransport
        ):
            raise ValueError("demo broker requires the dedicated Kalshi demo endpoint")
        self._signer = signer
        self._base_url = normalized
        self._timeout = httpx.Timeout(timeout_seconds)
        self._transport = transport
        self._timestamp_ms = timestamp_ms or (lambda: time.time_ns() // 1_000_000)

    async def submit_ioc(
        self,
        intent: OrderIntent,
        *,
        exchange_index: int | None = None,
    ) -> DemoSubmission:
        """Submit an IOC buy. Pass the market's exchange_index to route to its shard directly;
        omitting it lets Kalshi auto-route by ticker, which costs extra latency and write budget.
        """
        if intent.broker is not BrokerId.KALSHI_DEMO:
            raise KalshiBrokerError("demo broker accepts only Kalshi demo order intents")
        if exchange_index is not None and exchange_index < 0:
            raise KalshiBrokerError("exchange_index must be a shard number or omitted")
        book_side, yes_price_units = v2_book_order(intent.side, intent.limit_price_units)
        payload: dict[str, JsonValue] = {
            "ticker": intent.ticker,
            "client_order_id": intent.client_order_id,
            "side": book_side,
            "count": quantity_to_decimal_string(intent.quantity_units),
            "price": price_to_decimal_string(yes_price_units),
            "time_in_force": "immediate_or_cancel",
            "self_trade_prevention_type": "taker_at_cross",
            "post_only": False,
            "cancel_order_on_pause": True,
            "reduce_only": False,
            "subaccount": 0,
        }
        if exchange_index is not None:
            payload["exchange_index"] = exchange_index
        try:
            response = await self._request(
                "POST",
                "/portfolio/events/orders",
                json=payload,
            )
        except httpx.TransportError as exc:
            raise SubmissionUnknownError(intent.client_order_id) from exc
        data = _object_payload(response)
        return DemoSubmission(
            client_order_id=_required_string(data, "client_order_id"),
            order_id=_required_string(data, "order_id"),
            fill_count=_required_string(data, "fill_count"),
            remaining_count=_required_string(data, "remaining_count"),
            timestamp_ms=_required_int(data, "ts_ms"),
        )

    async def reconcile_client_order(self, client_order_id: str, *, ticker: str) -> OrderLookup:
        """Find an order by client id among the ticker's live, then historical, orders."""
        for source in ("/portfolio/orders", "/historical/orders"):
            order = await self._scan_orders(source, client_order_id=client_order_id, ticker=ticker)
            if order is not None:
                return OrderLookup(OrderLookupStatus.FOUND, order=order, source=source)
        return OrderLookup(OrderLookupStatus.NOT_FOUND)

    async def _scan_orders(
        self,
        path: str,
        *,
        client_order_id: str,
        ticker: str,
    ) -> dict[str, JsonValue] | None:
        cursor: str | None = None
        seen: set[str] = set()
        matches: list[dict[str, JsonValue]] = []
        for _ in range(_MAX_ORDER_PAGES):
            params: dict[str, str | int] = {"ticker": ticker, "limit": _ORDER_PAGE_LIMIT}
            if cursor:
                params["cursor"] = cursor
            payload = _object_payload(await self._request("GET", path, params=params))
            orders = payload.get("orders")
            if not isinstance(orders, list):
                raise KalshiBrokerError("Kalshi orders response is malformed")
            matches.extend(
                order
                for order in orders
                if isinstance(order, dict) and order.get("client_order_id") == client_order_id
            )
            next_cursor = payload.get("cursor")
            if not next_cursor:
                break
            if not isinstance(next_cursor, str) or next_cursor in seen:
                raise KalshiBrokerError("Kalshi orders pagination cursor is malformed or repeats")
            seen.add(next_cursor)
            cursor = next_cursor
        else:
            raise KalshiBrokerError("Kalshi orders listing exceeded its page budget")
        if len(matches) > 1:
            raise KalshiBrokerError("Kalshi returned duplicate client order IDs")
        return matches[0] if matches else None

    async def cancel(self, order_id: str, *, market_ticker: str) -> dict[str, JsonValue]:
        # An order id alone cannot identify the shard; the ticker lets Kalshi auto-route.
        response = await self._request(
            "DELETE",
            f"/portfolio/events/orders/{order_id}",
            params={"market_ticker": market_ticker},
        )
        return _object_payload(response)

    async def balance(self) -> dict[str, JsonValue]:
        return _object_payload(await self._request("GET", "/portfolio/balance"))

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, JsonValue] | None = None,
        params: dict[str, str | int] | None = None,
    ) -> httpx.Response:
        url = f"{self._base_url}{path}"
        headers = self._signer.headers(
            timestamp_ms=self._timestamp_ms(),
            method=method,
            url=url,
        )
        async with httpx.AsyncClient(
            timeout=self._timeout,
            transport=self._transport,
        ) as client:
            response = await client.request(
                method, url, headers=headers, json=json, params=params
            )
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise KalshiBrokerError(
                f"Kalshi demo request failed with HTTP {response.status_code}"
            ) from exc
        return response


def _object_payload(response: httpx.Response) -> dict[str, JsonValue]:
    try:
        payload = response.json()
    except ValueError as exc:
        raise KalshiBrokerError("Kalshi demo response is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise KalshiBrokerError("Kalshi demo response is malformed")
    return cast(dict[str, JsonValue], payload)


def _required_string(payload: dict[str, JsonValue], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise KalshiBrokerError(f"Kalshi demo response is missing {key}")
    return value


def _required_int(payload: dict[str, JsonValue], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise KalshiBrokerError(f"Kalshi demo response is missing {key}")
    return value
