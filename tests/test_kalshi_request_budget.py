"""Every loop's Kalshi requests draw from one budget, and a 429 pauses all of them."""

from __future__ import annotations

import asyncio
import heapq
import itertools
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from oracle.marketdata.tape import fetch_trades_since
from oracle.venue.kalshi.budget import KalshiRequestBudget, shared_request_budget
from oracle.venue.kalshi.rest import KalshiClient

_BASE = "https://kalshi.test/trade-api/v2"
_SINCE = datetime(2026, 10, 29, 12, 0, tzinfo=UTC)


class _VirtualTime:
    """A clock that only moves when every task is asleep, waking sleepers in order."""

    def __init__(self) -> None:
        self.now = 0.0
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []
        self._order = itertools.count()

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        heapq.heappush(self._sleepers, (self.now + seconds, next(self._order), future))
        await future

    async def run(self, *work: Awaitable[object]) -> None:
        tasks = [asyncio.ensure_future(item) for item in work]
        while not all(task.done() for task in tasks):
            for _ in range(50):
                await asyncio.sleep(0)
            if self._sleepers and not all(task.done() for task in tasks):
                wake, _, future = heapq.heappop(self._sleepers)
                self.now = max(self.now, wake)
                future.set_result(None)
        for task in tasks:
            task.result()


def _transport(
    time: _VirtualTime, starts: list[float], respond: Callable[[httpx.Request], httpx.Response]
) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        starts.append(time.now)
        return respond(request)

    return httpx.MockTransport(handler)


def _payloads(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path.endswith("/markets/trades"):
        # Three pages: pagination inside fetch_trades_since must draw from the budget too.
        cursor = request.url.params.get("cursor")
        following = {None: "p2", "p2": "p3", "p3": ""}[cursor]
        return httpx.Response(200, json={"trades": [], "cursor": following})
    if path.endswith("/orderbook"):
        return httpx.Response(200, json={"orderbook_fp": {"yes_dollars": [], "no_dollars": []}})
    return httpx.Response(200, json={"exchange_active": True, "trading_active": True})


def _max_in_any_second(starts: list[float]) -> int:
    ordered = sorted(starts)
    return max(sum(1 for other in ordered if start <= other < start + 1.0) for start in ordered)


@pytest.mark.asyncio
async def test_concurrent_loops_never_exceed_the_shared_budget() -> None:
    time = _VirtualTime()
    starts: list[float] = []
    budget = KalshiRequestBudget(2.0, clock=time.clock, sleep=time.sleep)
    client = KalshiClient(
        _BASE, transport=_transport(time, starts, _payloads), request_budget=budget
    )

    async def maker() -> None:
        for _ in range(3):
            await fetch_trades_since(client, "KX-MAKER", _SINCE)

    async def valuation() -> None:
        for _ in range(6):
            await client.get_orderbook_payload("KX-VALUE")

    async def settlement() -> None:
        for _ in range(5):
            await client.get_exchange_status_payload()

    await time.run(maker(), valuation(), settlement(), valuation())

    assert len(starts) == 9 + 6 + 5 + 6
    assert _max_in_any_second(starts) == 2
    # The budget is the binding constraint: 26 requests take 12.5 seconds, not less.
    assert time.now == pytest.approx((len(starts) - 1) / 2)
    assert budget.granted == len(starts)


@pytest.mark.asyncio
async def test_a_429_pauses_every_loop_for_its_retry_after() -> None:
    time = _VirtualTime()
    starts: list[float] = []
    limited = [True]

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/orderbook") and limited[0]:
            limited[0] = False
            return httpx.Response(429, headers={"Retry-After": "5"})
        return _payloads(request)

    budget = KalshiRequestBudget(2.0, clock=time.clock, sleep=time.sleep)
    client = KalshiClient(_BASE, transport=_transport(time, starts, respond), request_budget=budget)

    async def throttled() -> None:
        await client.get_orderbook_payload("KX-HOT")

    async def bystander() -> None:
        for _ in range(4):
            await client.get_exchange_status_payload()

    await time.run(throttled(), bystander())

    # The 429 came back at t=0; nothing else went out until five seconds later, even the
    # request whose slot was reserved before the 429 arrived.
    assert starts[0] == 0.0
    assert len(starts) == 6
    assert all(start >= 5.0 for start in starts[1:])
    assert _max_in_any_second(starts) <= 2


def test_production_clients_share_one_budget_per_rate() -> None:
    assert shared_request_budget(2.0) is shared_request_budget(2.0)
    assert shared_request_budget(1.0) is not shared_request_budget(2.0)
    with pytest.raises(ValueError, match="positive"):
        KalshiRequestBudget(0)
    assert timedelta(seconds=1 / shared_request_budget(2.0).requests_per_second) == timedelta(
        seconds=0.5
    )
