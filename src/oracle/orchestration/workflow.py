from __future__ import annotations

from typing import Protocol, runtime_checkable

from oracle.aggregation.aggregator import aggregate_forecasts
from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import ForecastPhase, OracleModel
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.schemas import Critique, ForecastEstimate
from oracle.market.compiler import MarketCompiler
from oracle.market.schemas import ForecastQuestion, KalshiMarket
from oracle.market.urls import parse_market_identifier
from oracle.recommendation.engine import recommend
from oracle.recommendation.schemas import MarketReveal, Recommendation, RecommendationConfig
from oracle.research.schemas import ResearchPlan
from oracle.tools.schemas import ToolExecutionResult


class MarketClient(Protocol):
    async def get_market(self, ticker: str) -> KalshiMarket:
        raise NotImplementedError

    async def reveal_market(self, ticker: str) -> MarketReveal:
        raise NotImplementedError


class ResearchEngine(Protocol):
    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        raise NotImplementedError

    async def gather(self, plan: ResearchPlan) -> EvidenceGraph:
        raise NotImplementedError


@runtime_checkable
class ToolTraceProvider(Protocol):
    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        raise NotImplementedError


class ForecastingEngine(Protocol):
    async def blind_forecasts(
        self, question: ForecastQuestion, evidence: EvidenceGraph
    ) -> tuple[ForecastEstimate, ...]:
        raise NotImplementedError

    async def critiques(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
    ) -> tuple[Critique, ...]:
        raise NotImplementedError

    async def blind_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
        critiques: tuple[Critique, ...],
    ) -> tuple[ForecastEstimate, ...]:
        raise NotImplementedError

    async def market_aware_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        raw_aggregation: AggregationResult,
        reveal: MarketReveal,
    ) -> tuple[ForecastEstimate, ...]:
        raise NotImplementedError


class ForecastRunResult(OracleModel):
    question: ForecastQuestion
    research_plan: ResearchPlan
    evidence: EvidenceGraph
    tool_results: tuple[ToolExecutionResult, ...] = ()
    blind_forecasts: tuple[ForecastEstimate, ...]
    critiques: tuple[Critique, ...]
    blind_revisions: tuple[ForecastEstimate, ...]
    raw_aggregation: AggregationResult
    market_reveal: MarketReveal
    market_aware_revisions: tuple[ForecastEstimate, ...]
    final_aggregation: AggregationResult
    recommendation: Recommendation


class OracleWorkflow:
    def __init__(
        self,
        *,
        market_client: MarketClient,
        research_engine: ResearchEngine,
        forecasting_engine: ForecastingEngine,
        compiler: MarketCompiler | None = None,
        recommendation_config: RecommendationConfig | None = None,
    ) -> None:
        self._market_client = market_client
        self._research_engine = research_engine
        self._forecasting_engine = forecasting_engine
        self._compiler = compiler or MarketCompiler()
        self._recommendation_config = recommendation_config or RecommendationConfig()

    async def run(self, market_input: str) -> ForecastRunResult:
        identifier = parse_market_identifier(market_input)
        market = await self._market_client.get_market(identifier.ticker)
        question = self._compiler.compile_question(market)
        research_plan = await self._research_engine.plan(question)
        evidence = await self._research_engine.gather(research_plan)
        tool_results = _tool_results_for(self._research_engine)
        blind_forecasts = await self._forecasting_engine.blind_forecasts(question, evidence)
        critiques = await self._forecasting_engine.critiques(question, evidence, blind_forecasts)
        blind_revisions = await self._forecasting_engine.blind_revisions(
            question, evidence, blind_forecasts, critiques
        )
        raw_aggregation = aggregate_forecasts(blind_revisions, ForecastPhase.BLIND_REVISION)
        reveal = await self._market_client.reveal_market(identifier.ticker)
        market_aware = await self._forecasting_engine.market_aware_revisions(
            question, evidence, raw_aggregation, reveal
        )
        final_aggregation = aggregate_forecasts(market_aware, ForecastPhase.MARKET_AWARE)
        final_recommendation = recommend(final_aggregation, reveal, self._recommendation_config)
        return ForecastRunResult(
            question=question,
            research_plan=research_plan,
            evidence=evidence,
            tool_results=tool_results,
            blind_forecasts=blind_forecasts,
            critiques=critiques,
            blind_revisions=blind_revisions,
            raw_aggregation=raw_aggregation,
            market_reveal=reveal,
            market_aware_revisions=market_aware,
            final_aggregation=final_aggregation,
            recommendation=final_recommendation,
        )


def _tool_results_for(research_engine: ResearchEngine) -> tuple[ToolExecutionResult, ...]:
    if isinstance(research_engine, ToolTraceProvider):
        return research_engine.tool_results
    return ()
