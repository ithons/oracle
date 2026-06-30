from __future__ import annotations

import pytest

from oracle.core.types import ForecastPhase
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow


@pytest.mark.asyncio
async def test_local_workflow_reveals_market_after_blind_revisions() -> None:
    market_client = StaticMarketClient(
        KalshiMarket(
            ticker="KXABC-26DEC31-T1",
            event_ticker="KXABC",
            title="Will the event happen?",
            rules_primary="Resolves Yes if the event happens.",
            settlement_sources=("Official source",),
            price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.44, no_ask=0.6, liquidity=100.0),
        )
    )

    result = await OracleWorkflow(
        market_client=market_client,
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    assert market_client.events == ["get_market", "reveal_market"]
    assert result.raw_aggregation.phase is ForecastPhase.BLIND_REVISION
    assert result.final_aggregation.phase is ForecastPhase.MARKET_AWARE
    assert result.question.model_dump().get("price_snapshot") is None
    assert result.market_reveal.yes_ask == 0.44
