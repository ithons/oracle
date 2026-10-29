from __future__ import annotations

from oracle.core.time import utc_now
from oracle.recommendation.schemas import MarketReveal
from oracle.venue.kalshi.schemas import KalshiMarket


class StaticMarketClient:
    def __init__(self, market: KalshiMarket) -> None:
        self._market = market
        self.events: list[str] = []

    async def get_market(self, ticker: str) -> KalshiMarket:
        self.events.append("get_market")
        if ticker != self._market.ticker:
            raise ValueError(f"static market client only contains {self._market.ticker}")
        return self._market

    async def reveal_market(self, ticker: str) -> MarketReveal:
        self.events.append("reveal_market")
        if ticker != self._market.ticker:
            raise ValueError(f"static market client only contains {self._market.ticker}")
        snapshot = self._market.price_snapshot
        if snapshot is None:
            return MarketReveal(market_ticker=ticker, revealed_at=utc_now())
        spread = None
        if snapshot.yes_bid is not None and snapshot.yes_ask is not None:
            spread = max(0.0, snapshot.yes_ask - snapshot.yes_bid)
        return MarketReveal(
            market_ticker=ticker,
            revealed_at=utc_now(),
            yes_bid=snapshot.yes_bid,
            yes_ask=snapshot.yes_ask,
            no_bid=snapshot.no_bid,
            no_ask=snapshot.no_ask,
            spread=spread,
            depth=snapshot.liquidity,
            diagnostics={
                "last_price": snapshot.last_price,
                "volume": snapshot.volume,
                "open_interest": snapshot.open_interest,
                "raw_orderbook_hash": snapshot.raw_orderbook_hash,
            },
        )
