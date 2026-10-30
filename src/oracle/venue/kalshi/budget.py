"""One request budget for every Kalshi REST call a process makes.

The supervisor runs the maker, scans, valuation, settlement, markouts, decisions, paper
fills and favorite buys concurrently against one public API. Each loop pacing itself still
let their sum exceed Kalshi's public rate, so every request start draws from this budget,
and a 429 pauses all of them.
"""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Awaitable, Callable

DEFAULT_REQUESTS_PER_SECOND = 2.0
MAX_BACKOFF_SECONDS = 60.0


class KalshiRequestBudget:
    """Spaces request starts ``1 / requests_per_second`` apart across every caller.

    Slots are reserved under a thread lock with no await held, so callers on any event
    loop or thread share one schedule; the wait happens after the reservation.
    """

    def __init__(
        self,
        requests_per_second: float = DEFAULT_REQUESTS_PER_SECOND,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("Kalshi request budget must be positive")
        self._interval = 1.0 / requests_per_second
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._next_at = float("-inf")
        self._paused_until = float("-inf")
        self.granted = 0

    @property
    def requests_per_second(self) -> float:
        return 1.0 / self._interval

    async def acquire(self) -> None:
        while True:
            with self._lock:
                now = self._clock()
                start = max(now, self._next_at, self._paused_until)
                self._next_at = start + self._interval
            if start > now:
                await self._sleep(start - now)
            with self._lock:
                # A 429 that arrived while this caller slept moves it behind the pause.
                if self._clock() >= self._paused_until:
                    self.granted += 1
                    return

    def pause(self, seconds: float) -> None:
        """Hold every caller's next request for ``seconds``, as a 429 asks."""
        delay = min(MAX_BACKOFF_SECONDS, max(0.0, seconds))
        with self._lock:
            self._paused_until = max(self._paused_until, self._clock() + delay)


_SHARED: dict[float, KalshiRequestBudget] = {}
_SHARED_LOCK = threading.Lock()


def shared_request_budget(
    requests_per_second: float = DEFAULT_REQUESTS_PER_SECOND,
) -> KalshiRequestBudget:
    """The process-wide budget every production Kalshi client draws from."""
    with _SHARED_LOCK:
        budget = _SHARED.get(requests_per_second)
        if budget is None:
            budget = _SHARED[requests_per_second] = KalshiRequestBudget(requests_per_second)
        return budget
