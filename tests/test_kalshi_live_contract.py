"""Contract test against the public Kalshi API. Opt in with ORACLE_LIVE_KALSHI=1."""

from __future__ import annotations

import os
from typing import Any, cast

import pytest

from oracle.core.time import utc_now
from oracle.services.campaign_settlement import settlement_terms
from oracle.services.universe import collect_universe
from oracle.trading.paper import exact_orderbook
from oracle.trading.schemas import UniverseRules
from oracle.trading.universe import build_contract_version
from oracle.venue.kalshi.orderbook import parse_exact_orderbook
from oracle.venue.kalshi.rest import KalshiClient, parse_kalshi_market

pytestmark = pytest.mark.skipif(
    os.environ.get("ORACLE_LIVE_KALSHI") != "1",
    reason="set ORACLE_LIVE_KALSHI=1 to run read-only calls against the public Kalshi API",
)

_LIVE_BASE_URL = "https://external-api.kalshi.com/trade-api/v2"


async def test_live_universe_yields_candidates_whose_hash_survives_dispatch() -> None:
    now = utc_now()
    async with KalshiClient(_LIVE_BASE_URL) as client:
        funnel = await collect_universe(client, UniverseRules(max_expanded_events=300), now=now)
        assert funnel.candidates, funnel.as_json()
        by_series: dict[str | None, Any] = {}
        for candidate in funnel.candidates:
            by_series.setdefault(candidate.market.series_ticker, candidate)
        for candidate in list(by_series.values())[:5]:
            payload = await client.get_market_payload(candidate.market.ticker)
            market = parse_kalshi_market(cast(dict[str, Any], payload["market"]))
            rebuilt = build_contract_version(market, observed_at=now)
            assert rebuilt.content_hash == candidate.contract.content_hash, market.ticker
            book = await client.get_orderbook_payload(candidate.market.ticker)
            parse_exact_orderbook(book)
            exact_orderbook(book)


async def test_live_finalized_markets_produce_exact_settlement_terms() -> None:
    async with KalshiClient(_LIVE_BASE_URL) as client:
        listing = await client.get_markets_payload(
            status="settled",
            limit=200,
            mve_filter="exclude",
        )
        markets = cast(list[dict[str, Any]], listing["markets"])
        finalized = [market for market in markets if market.get("status") == "finalized"]
        assert finalized
        for raw in finalized:
            terms = settlement_terms(parse_kalshi_market(raw))
            assert 0 <= terms.payout_price_units <= 10_000
        cutoff = await client.get_historical_cutoff_payload()
        assert "market_settled_ts" in cutoff
