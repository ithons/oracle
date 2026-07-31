from __future__ import annotations

from datetime import datetime

from oracle.core.time import normalize_utc, utc_now
from oracle.market.schemas import KalshiMarket, MarketStatus


class MarketLivenessError(ValueError):
    pass


def require_active_market(market: KalshiMarket, *, now: datetime | None = None) -> None:
    if market.status is not MarketStatus.ACTIVE:
        status = market.status.value if market.status is not None else "missing"
        raise MarketLivenessError(
            f"Kalshi market {market.ticker} is not active; current status is {status}"
        )
    if market.close_time is None:
        return
    if market.close_time.tzinfo is None or market.close_time.utcoffset() is None:
        raise MarketLivenessError(
            f"Kalshi market {market.ticker} has a close time without a UTC offset"
        )
    checked_at = now or utc_now()
    if checked_at.tzinfo is None or checked_at.utcoffset() is None:
        raise ValueError("market liveness time must include a UTC offset")
    if normalize_utc(market.close_time) <= normalize_utc(checked_at):
        raise MarketLivenessError(
            f"Kalshi market {market.ticker} is past its close time"
        )
