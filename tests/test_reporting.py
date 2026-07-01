from __future__ import annotations

from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.reporting.markdown import render_markdown_report


async def test_markdown_report_includes_research_and_market_diagnostics() -> None:
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KXABC-26DEC31-T1",
                event_ticker="KXABC",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.44,
                    no_bid=0.55,
                    no_ask=0.6,
                    liquidity=100.0,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    report = render_markdown_report(result)

    assert "## Forecast Summary" in report
    assert "| Raw blind |" in report
    assert "| Final |" in report
    assert "## Market Reveal" in report
    assert "## Recommendation" in report
    assert "Diagnostics: `" in report
    assert "## Forecaster Summaries" in report
    assert "## Evidence" in report
    assert "## Sources" in report
    assert "## Key Uncertainties" in report
    assert "## Failure Modes" in report
    assert "Bootstrap mode is not a real forecast." in report
