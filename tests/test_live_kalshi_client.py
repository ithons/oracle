from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest

from oracle.core.types import VisibilityPhase
from oracle.market.kalshi_client import KalshiClient, KalshiClientError
from oracle.market.live_client import LiveKalshiMarketClient, RecommendationMarketRefresher
from oracle.persistence.blob_store import BlobStore
from oracle.services.campaign_decisions import resolve_fee_policy
from tests.support.kalshi_fixtures import BASE_URL, RecordedKalshi


async def test_kalshi_market_pagination_uses_close_window_without_open_status() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        cursor = request.url.params.get("cursor")
        return httpx.Response(
            200,
            json={
                "markets": [{"ticker": "A" if cursor is None else "B"}],
                "cursor": "next" if cursor is None else "",
            },
        )

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )
    start = datetime(2026, 7, 31, 14, 0, tzinfo=UTC)
    end = datetime(2026, 8, 7, 12, 0, tzinfo=UTC)

    markets = [
        market
        async for market in client.iter_markets(
            min_close_ts=start,
            max_close_ts=end,
            mve_filter="exclude",
        )
    ]

    assert [market["ticker"] for market in markets] == ["A", "B"]
    assert requests[0].url.params.get("status") is None
    assert requests[0].url.params["min_close_ts"] == str(int(start.timestamp()))
    assert requests[0].url.params["max_close_ts"] == str(int(end.timestamp()))
    assert requests[0].url.params["mve_filter"] == "exclude"
    assert requests[1].url.params["cursor"] == "next"


async def test_kalshi_market_pagination_rejects_repeated_cursor() -> None:
    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(
            lambda _request: httpx.Response(200, json={"markets": [], "cursor": "same"})
        ),
    )

    with pytest.raises(KalshiClientError, match="repeated"):
        _ = [market async for market in client.iter_markets()]


async def test_kalshi_market_close_filters_reject_open_status_and_naive_time() -> None:
    client = KalshiClient(base_url="https://kalshi.test/trade-api/v2")

    with pytest.raises(ValueError, match="incompatible"):
        await client.get_markets_payload(
            status="open",
            min_close_ts=datetime(2026, 7, 31, tzinfo=UTC),
        )
    with pytest.raises(ValueError, match="UTC offset"):
        await client.get_markets_payload(min_close_ts=datetime(2026, 7, 31))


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
                json={
                    "orderbook_fp": {
                        "yes_dollars": [["0.4100", "10.50"]],
                        "no_dollars": [["0.5500", "12.25"]],
                    }
                },
            )
        if request.url.path.endswith("/series/KXABC"):
            return httpx.Response(
                status_code=200,
                json={"series": {"ticker": "KXABC", "fee_multiplier": 0.5}},
            )
        if request.url.path.endswith("/events/KXABC"):
            return httpx.Response(
                status_code=200,
                json={
                    "event": {
                        "event_ticker": "KXABC",
                        "series_ticker": "KXABC",
                        "category": "Economics",
                        "settlement_sources": [
                            {"name": "Official source", "url": "https://x.test"}
                        ],
                    },
                    "markets": [],
                },
            )
        if request.url.path.endswith("/markets/KXABC-26DEC31-T1"):
            return httpx.Response(
                status_code=200,
                json={
                    "market": {
                        "ticker": "KXABC-26DEC31-T1",
                        "event_ticker": "KXABC",
                        "series_ticker": "KXABC",
                        "status": "active",
                        "title": "Will the event happen?",
                        "rules_primary": "Resolves Yes if the event happens.",
                        "settlement_sources": "Official source",
                        "yes_bid": 41,
                        "yes_ask": 99,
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
    assert isinstance(client, RecommendationMarketRefresher)

    market = await client.get_market("KXABC-26DEC31-T1")
    reveal = await client.reveal_market("KXABC-26DEC31-T1")

    assert market.ticker == "KXABC-26DEC31-T1"
    assert reveal.market_ticker == "KXABC-26DEC31-T1"
    assert reveal.yes_bid == 0.41
    assert reveal.yes_ask == 0.45
    assert reveal.spread == pytest.approx(0.04)
    assert reveal.yes_ask_quantity == 12.25
    assert reveal.no_ask_quantity == 10.5
    assert reveal.depth == 10.5
    assert reveal.quoted_at == reveal.revealed_at
    assert reveal.market_status == "active"
    assert reveal.fee_multiplier == 0.5
    assert reveal.diagnostics["last_price"] == 0.43
    assert reveal.diagnostics["raw_market_hash"]
    assert reveal.diagnostics["raw_orderbook_hash"]
    assert reveal.diagnostics["visibility"] == "market_visible"
    assert reveal.diagnostics["fee_multiplier_source"] == "series:KXABC"
    assert depths == ["5"]
    assert market.category == "Economics"
    assert calls == [
        "/trade-api/v2/markets/KXABC-26DEC31-T1",
        "/trade-api/v2/events/KXABC",
        "/trade-api/v2/markets/KXABC-26DEC31-T1",
        "/trade-api/v2/markets/KXABC-26DEC31-T1/orderbook",
        "/trade-api/v2/series/KXABC",
    ]
    assert tuple(ingestion.visibility for ingestion in client.ingestions) == (
        VisibilityPhase.PRIVATE,
        VisibilityPhase.MARKET_VISIBLE,
    )


async def test_kalshi_client_falls_back_to_single_market_event() -> None:
    calls: list[tuple[str, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.url.path, request.url.params.get("with_nested_markets")))
        if request.url.path.endswith("/markets/KXEVENT-26"):
            return httpx.Response(status_code=404, json={"error": "not found"})
        if request.url.path.endswith("/events/KXEVENT-26"):
            return httpx.Response(
                status_code=200,
                json={
                    "event": {
                        "event_ticker": "KXEVENT-26",
                        "category": "Sports",
                        "settlement_sources": [
                            {"name": "Official source", "url": "https://example.test/rules"}
                        ],
                    },
                    "markets": [
                        {
                            "ticker": "KXEVENT-26-YES",
                            "event_ticker": "KXEVENT-26",
                            "title": "Will the event happen?",
                            "rules_primary": "Resolves Yes if the event happens.",
                            "yes_bid": 40,
                            "yes_ask": 45,
                        }
                    ],
                },
            )
        return httpx.Response(status_code=404, json={"error": "not found"})

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )

    market = await client.get_market("KXEVENT-26")

    assert market.ticker == "KXEVENT-26-YES"
    assert market.category == "Sports"
    assert market.settlement_sources == ("Official source: https://example.test/rules",)
    assert calls == [
        ("/trade-api/v2/markets/KXEVENT-26", None),
        ("/trade-api/v2/historical/markets/KXEVENT-26", None),
        ("/trade-api/v2/events/KXEVENT-26", "true"),
    ]


async def test_kalshi_client_rejects_ambiguous_event_market_group() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/markets/KXEVENT-26"):
            return httpx.Response(status_code=404, json={"error": "not found"})
        if request.url.path.endswith("/events/KXEVENT-26"):
            return httpx.Response(
                status_code=200,
                json={
                    "event": {
                        "event_ticker": "KXEVENT-26",
                        "markets": [
                            {
                                "ticker": "KXEVENT-26-A",
                                "title": "Will A win?",
                                "subtitle": "A wins",
                            },
                            {
                                "ticker": "KXEVENT-26-B",
                                "title": "Will B win?",
                                "subtitle": "B wins",
                            },
                        ],
                    },
                    "markets": [],
                },
            )
        return httpx.Response(status_code=404, json={"error": "not found"})

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(KalshiClientError, match="contains 2 markets"):
        await client.get_market("KXEVENT-26")


async def test_live_client_reveals_resolved_event_market_ticker(tmp_path: Path) -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/markets/KXEVENT-26"):
            return httpx.Response(status_code=404, json={"error": "not found"})
        if request.url.path.endswith("/events/KXEVENT-26"):
            return httpx.Response(
                status_code=200,
                json={
                    "event": {
                        "event_ticker": "KXEVENT-26",
                        "series_ticker": "KXEVENT",
                        "category": "Sports",
                    },
                    "markets": [
                        {
                            "ticker": "KXEVENT-26-YES",
                            "event_ticker": "KXEVENT-26",
                            "series_ticker": "KXEVENT",
                            "status": "active",
                            "title": "Will the event happen?",
                            "rules_primary": "Resolves Yes if the event happens.",
                            "settlement_sources": "Official source",
                            "yes_bid": 40,
                            "yes_ask": 45,
                        }
                    ],
                },
            )
        if request.url.path.endswith("/markets/KXEVENT-26-YES"):
            return httpx.Response(
                status_code=200,
                json={
                    "market": {
                        "ticker": "KXEVENT-26-YES",
                        "event_ticker": "KXEVENT-26",
                        "series_ticker": "KXEVENT",
                        "status": "active",
                        "title": "Will the event happen?",
                        "rules_primary": "Resolves Yes if the event happens.",
                        "settlement_sources": "Official source",
                        "yes_bid": 40,
                        "yes_ask": 45,
                    }
                },
            )
        if request.url.path.endswith("/markets/KXEVENT-26-YES/orderbook"):
            return httpx.Response(status_code=200, json={"orderbook": {"yes": [[40, 10]]}})
        if request.url.path.endswith("/series/KXEVENT"):
            return httpx.Response(
                status_code=200,
                json={"series": {"ticker": "KXEVENT", "fee_multiplier": 1.0}},
            )
        return httpx.Response(status_code=404, json={"error": "not found"})

    client = LiveKalshiMarketClient(
        client=KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        ),
        blob_store=BlobStore(tmp_path),
    )

    market = await client.get_market("KXEVENT-26")
    reveal = await client.reveal_market("KXEVENT-26")

    assert market.ticker == "KXEVENT-26-YES"
    assert reveal.market_ticker == "KXEVENT-26-YES"
    assert calls == [
        "/trade-api/v2/markets/KXEVENT-26",
        "/trade-api/v2/historical/markets/KXEVENT-26",
        "/trade-api/v2/events/KXEVENT-26",
        "/trade-api/v2/markets/KXEVENT-26-YES",
        "/trade-api/v2/markets/KXEVENT-26-YES/orderbook",
        "/trade-api/v2/series/KXEVENT",
    ]


async def test_kalshi_client_wraps_network_errors() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("dns failed", request=request)

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        retry_delay_seconds=0,
    )

    with pytest.raises(KalshiClientError, match="Kalshi request failed"):
        await client.get_market("KXEVENT-26")

    assert calls == 3


async def test_kalshi_client_retries_transient_read_failures() -> None:
    statuses = iter((503, 429, 200))
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        status = next(statuses)
        return httpx.Response(
            status_code=status,
            headers={"Retry-After": "0"},
            json={"markets": []},
        )

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        retry_delay_seconds=0,
    )

    payload = await client.get_markets_payload(status="open", limit=200)

    assert payload == {"markets": []}
    assert calls == 3


async def test_kalshi_client_does_not_retry_permanent_read_failures() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status_code=400, json={"error": "bad request"})

    client = KalshiClient(
        base_url="https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        retry_delay_seconds=0,
    )

    with pytest.raises(KalshiClientError, match="failed with 400"):
        await client.get_markets_payload(status="open")

    assert calls == 1


@pytest.mark.parametrize(
    ("event_override", "series_change", "multiplier", "source", "fee_type"),
    [
        ({}, {}, 1.0, "series:KXNBAGAME", "quadratic_with_maker_fees"),
        (
            {"fee_multiplier_override": 0},
            {},
            0.0,
            "event:KXNBAGAME-26OCT22CLEPHI",
            "quadratic_with_maker_fees",
        ),
        ({}, {"fee_type": "flat"}, 1.0, "series:KXNBAGAME", "flat"),
    ],
)
async def test_reveal_fee_matches_the_policy_decisions_and_fills_resolve(
    tmp_path: Path,
    event_override: dict[str, object],
    series_change: dict[str, object],
    multiplier: float,
    source: str,
    fee_type: str,
) -> None:
    recorded = RecordedKalshi()
    cast(dict[str, object], recorded._event["event"]).update(event_override)
    cast(dict[str, object], recorded.series["series"]).update(series_change)
    kalshi = KalshiClient(BASE_URL, transport=recorded.transport)
    client = LiveKalshiMarketClient(client=kalshi, blob_store=BlobStore(tmp_path))

    reveal = await client.reveal_market("KXNBAGAME-26OCT22CLEPHI-CLE")
    policy = await resolve_fee_policy(kalshi, "KXNBAGAME-26OCT22CLEPHI")

    assert reveal.fee_multiplier == multiplier == float(policy.multiplier)
    assert reveal.diagnostics["fee_multiplier_source"] == source == policy.source
    assert reveal.diagnostics["fee_type"] == fee_type == policy.fee_type.value


async def test_event_metadata_cache_evicts_expired_then_oldest_entries() -> None:
    now = [0.0]
    recorded = RecordedKalshi()
    client = KalshiClient(
        BASE_URL,
        transport=recorded.transport,
        metadata_ttl_seconds=60,
        clock=lambda: now[0],
        metadata_cache_max_entries=3,
    )
    for index in range(3):
        client.remember_event({"event_ticker": f"KXOLD-{index}"})
    now[0] = 61
    client.remember_event({"event_ticker": "KXNEW-0"})
    assert client._events.size == 1
    for index in range(1, 4):
        client.remember_event({"event_ticker": f"KXNEW-{index}"})

    assert client._events.size == 3
    assert client._events.get("KXNEW-0") is None
    assert client._events.get("KXNEW-3") == {"event_ticker": "KXNEW-3"}
    now[0] = 200
    assert client._events.get("KXNEW-3") is None
    assert client._events.size == 2
