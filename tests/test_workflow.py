from __future__ import annotations

import pytest

from oracle.aggregation.aggregator import AggregatorConfig
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, RecommendationAction
from oracle.evidence.schemas import EvidenceGraph
from oracle.market.schemas import ForecastQuestion, KalshiMarket, MarketStatus, PriceSnapshot
from oracle.observability.telemetry import InMemoryTelemetrySink
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.recommendation.schemas import MarketReveal
from oracle.research.schemas import ResearchPlan


@pytest.mark.asyncio
async def test_local_workflow_reveals_market_after_blind_revisions() -> None:
    market_client = _market_client()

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
    assert result.decision_market_reveal is None


@pytest.mark.asyncio
async def test_workflow_refreshes_market_only_for_recommendation_when_supported() -> None:
    market_client = RefreshingMarketClient(_market())
    telemetry = InMemoryTelemetrySink()

    result = await OracleWorkflow(
        market_client=market_client,
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
        telemetry_sink=telemetry,
    ).run("KXABC-26DEC31-T1")

    assert market_client.events == [
        "get_market",
        "reveal_market",
        "refresh_market_for_recommendation",
    ]
    assert result.market_reveal.yes_ask == 0.44
    assert result.decision_market_reveal is not None
    assert result.decision_market_reveal.yes_ask == 0.1
    assert result.recommendation_reveal == result.decision_market_reveal
    assert result.recommendation.action is RecommendationAction.BUY_YES
    assert result.recommendation.executable_price == 0.1
    completed = [event.stage_name for event in telemetry.events if event.status == "completed"]
    assert completed.index("final_aggregation") < completed.index(
        "recommendation_market_refresh"
    ) < completed.index("recommendation")


@pytest.mark.asyncio
async def test_workflow_emits_stage_telemetry() -> None:
    telemetry = InMemoryTelemetrySink()

    result = await OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
        telemetry_sink=telemetry,
    ).run("KXABC-26DEC31-T1")

    completed = [event for event in telemetry.events if event.status == "completed"]
    failed = [event for event in telemetry.events if event.status == "failed"]

    assert [event.stage_name for event in completed] == [
        "market_ingestion",
        "question_compilation",
        "research_planning",
        "evidence_gathering",
        "research_quality_gate",
        "blind_forecasting",
        "peer_critique",
        "blind_revision",
        "raw_aggregation",
        "market_reveal",
        "market_aware_revision",
        "final_aggregation",
        "recommendation",
    ]
    assert failed == []
    assert all(event.duration_ms is not None and event.duration_ms >= 0 for event in completed)
    assert result.stage_events == telemetry.events


@pytest.mark.asyncio
async def test_workflow_emits_failed_stage_telemetry() -> None:
    telemetry = InMemoryTelemetrySink()

    with pytest.raises(RuntimeError, match="planner failed"):
        await OracleWorkflow(
            market_client=_market_client(),
            research_engine=FailingResearchEngine(),
            forecasting_engine=DeterministicForecastingEngine(),
            telemetry_sink=telemetry,
        ).run("KXABC-26DEC31-T1")

    completed = [event.stage_name for event in telemetry.events if event.status == "completed"]
    failed = [event for event in telemetry.events if event.status == "failed"]

    assert completed == ["market_ingestion", "question_compilation"]
    assert len(failed) == 1
    assert failed[0].stage_name == "research_planning"
    assert failed[0].error_type == "RuntimeError"
    assert failed[0].error_message == "planner failed"


@pytest.mark.asyncio
async def test_workflow_passes_aggregator_config_to_aggregation() -> None:
    result = await OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
        aggregator_config=AggregatorConfig(agent_calibration_weights={"integrator": 3.0}),
    ).run("KXABC-26DEC31-T1")

    assert result.raw_aggregation.diagnostics["agent_calibration_weights"] == {
        "integrator": 3.0
    }
    assert result.final_aggregation.diagnostics["agent_calibration_weights"] == {
        "integrator": 3.0
    }


class FailingResearchEngine:
    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        raise RuntimeError("planner failed")

    async def gather(self, plan: ResearchPlan) -> EvidenceGraph:
        raise AssertionError("gather should not be reached")


def _market_client() -> StaticMarketClient:
    return StaticMarketClient(_market())


def _market() -> KalshiMarket:
    return KalshiMarket(
        ticker="KXABC-26DEC31-T1",
        event_ticker="KXABC",
        title="Will the event happen?",
        rules_primary="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
        price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.44, no_ask=0.6, liquidity=100.0),
    )


class RefreshingMarketClient(StaticMarketClient):
    async def refresh_market_for_recommendation(self, ticker: str) -> MarketReveal:
        self.events.append("refresh_market_for_recommendation")
        quoted_at = utc_now()
        return MarketReveal(
            market_ticker=ticker,
            revealed_at=quoted_at,
            quoted_at=quoted_at,
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.09,
            yes_ask=0.1,
            no_bid=0.89,
            no_ask=0.9,
            yes_bid_quantity=100.0,
            yes_ask_quantity=100.0,
            no_bid_quantity=100.0,
            no_ask_quantity=100.0,
        )
