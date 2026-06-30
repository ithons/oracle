from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from oracle.core.types import VisibilityPhase
from oracle.market.kalshi_client import KalshiClient
from oracle.market.live_client import LiveKalshiMarketClient
from oracle.persistence.blob_store import BlobStore


async def test_live_kalshi_market_client_reveals_prices_after_market_fetch(
    tmp_path: Path,
) -> None:
    calls: list[str] = []
    depths: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/markets/KXABC-26DEC31-T1/orderbook"):
            depths.append(request.url.params.get("depth"))
            return httpx.Response(
                status_code=200,
                json={"orderbook": {"yes": [[41, 10]], "no": [[55, 12]]}},
            )
        if request.url.path.endswith("/markets/KXABC-26DEC31-T1"):
            return httpx.Response(
                status_code=200,
                json={
                    "market": {
                        "ticker": "KXABC-26DEC31-T1",
                        "event_ticker": "KXABC",
                        "title": "Will the event happen?",
                        "rules_primary": "Resolves Yes if the event happens.",
                        "settlement_sources": "Official source",
                        "yes_bid": 41,
                        "yes_ask": 45,
                        "no_bid": 54,
                        "no_ask": 59,
                        "last_price": 43,
                        "volume": 1000,
                        "open_interest": 200,
                        "liquidity": 300.0,
                    }
                },
            )
        return httpx.Response(status_code=404, json={"error": "not found"})

    client = LiveKalshiMarketClient(
        client=KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        ),
        blob_store=BlobStore(tmp_path),
        reveal_orderbook_depth=5,
    )

    market = await client.get_market("KXABC-26DEC31-T1")
    reveal = await client.reveal_market("KXABC-26DEC31-T1")

    assert market.ticker == "KXABC-26DEC31-T1"
    assert reveal.market_ticker == "KXABC-26DEC31-T1"
    assert reveal.yes_bid == 0.41
    assert reveal.yes_ask == 0.45
    assert reveal.spread == pytest.approx(0.04)
    assert reveal.depth == 300.0
    assert reveal.diagnostics["last_price"] == 0.43
    assert reveal.diagnostics["raw_market_hash"]
    assert reveal.diagnostics["raw_orderbook_hash"]
    assert reveal.diagnostics["visibility"] == "market_visible"
    assert depths == ["5"]
    assert calls == [
        "/trade-api/v2/markets/KXABC-26DEC31-T1",
        "/trade-api/v2/markets/KXABC-26DEC31-T1",
        "/trade-api/v2/markets/KXABC-26DEC31-T1/orderbook",
    ]
    assert tuple(ingestion.visibility for ingestion in client.ingestions) == (
        VisibilityPhase.PRIVATE,
        VisibilityPhase.MARKET_VISIBLE,
    )
