from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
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

    async def submit_ioc(self, intent: OrderIntent) -> DemoSubmission:
        if intent.broker is not BrokerId.KALSHI_DEMO:
            raise KalshiBrokerError("demo broker accepts only Kalshi demo order intents")
        payload: dict[str, JsonValue] = {
            "ticker": intent.ticker,
            "client_order_id": intent.client_order_id,
            "side": "bid" if intent.side is OutcomeSide.YES else "ask",
            "count": quantity_to_decimal_string(intent.quantity_units),
            "price": price_to_decimal_string(intent.limit_price_units),
            "time_in_force": "immediate_or_cancel",
            "self_trade_prevention_type": "taker_at_cross",
            "post_only": False,
            "cancel_order_on_pause": True,
            "reduce_only": False,
            "subaccount": 0,
            "exchange_index": 0,
        }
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

    async def reconcile_client_order(self, client_order_id: str) -> dict[str, JsonValue] | None:
        response = await self._request("GET", "/portfolio/orders")
        payload = _object_payload(response)
        orders = payload.get("orders")
        if not isinstance(orders, list):
            raise KalshiBrokerError("Kalshi orders response is malformed")
        matches = [
            order
            for order in orders
            if isinstance(order, dict) and order.get("client_order_id") == client_order_id
        ]
        if len(matches) > 1:
            raise KalshiBrokerError("Kalshi returned duplicate client order IDs")
        return matches[0] if matches else None

    async def cancel(self, order_id: str) -> dict[str, JsonValue]:
        response = await self._request("DELETE", f"/portfolio/events/orders/{order_id}")
        return _object_payload(response)

    async def balance(self) -> dict[str, JsonValue]:
        return _object_payload(await self._request("GET", "/portfolio/balance"))

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, JsonValue] | None = None,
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
            response = await client.request(method, url, headers=headers, json=json)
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
