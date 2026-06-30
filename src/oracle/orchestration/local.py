from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from tempfile import gettempdir

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_text
from oracle.core.probability import clamp_probability
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.schemas import (
    DEFAULT_AGENT_ROSTER,
    AgentRole,
    AgentSpec,
    Critique,
    ForecastEstimate,
)
from oracle.market.schemas import ForecastQuestion, KalshiMarket
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import MarketReveal
from oracle.research.extraction import DeterministicEvidenceExtractor
from oracle.research.planner import DeterministicResearchPlanner
from oracle.research.schemas import ResearchPlan
from oracle.research.source_cache import SourceCache, SourceDocument
from oracle.tools.executor import ToolExecutor
from oracle.tools.schemas import ToolExecutionResult, ToolRequest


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


class DeterministicResearchEngine:
    def __init__(
        self,
        planner: DeterministicResearchPlanner | None = None,
        source_cache: SourceCache | None = None,
        extractor: DeterministicEvidenceExtractor | None = None,
        tool_executor: ToolExecutor | None = None,
    ) -> None:
        self._planner = planner or DeterministicResearchPlanner()
        self._source_cache = source_cache or SourceCache(
            BlobStore(Path(gettempdir()) / "oracle-research-cache")
        )
        self._extractor = extractor or DeterministicEvidenceExtractor()
        self._tool_executor = tool_executor
        self._tool_results: list[ToolExecutionResult] = []

    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        return tuple(self._tool_results)

    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        return self._planner.plan(question)

    async def gather(self, plan: ResearchPlan) -> EvidenceGraph:
        self._tool_results = []
        documents = await self._gather_documents(plan)
        cached_documents = self._source_cache.put_many(documents)
        return self._extractor.extract(plan=plan, documents=cached_documents)

    async def _gather_documents(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        if self._tool_executor is None:
            return _bootstrap_documents(plan)

        documents: list[SourceDocument] = []
        for task in plan.tasks:
            specs = self._tool_executor.available_for_domains(
                task.tool_domains,
                ForecastPhase.BLIND,
            )
            for spec in specs:
                result = await self._tool_executor.execute(
                    ToolRequest(
                        request_id=_tool_request_id(task.task_id, spec.tool_id),
                        tool_id=spec.tool_id,
                        phase=ForecastPhase.BLIND,
                        query=task.question,
                        task_id=task.task_id,
                        dedup_key=task.dedup_key,
                        freshness_required=task.freshness_required,
                        parameters={
                            "market_ticker": plan.market_ticker,
                            "priority": task.priority.value,
                        },
                    )
                )
                self._tool_results.append(result)
                documents.extend(
                    document.model_copy(
                        update={
                            "metadata": {
                                **document.metadata,
                                "tool_cache_key": result.cache_key,
                                "tool_cache_hit": result.cached,
                            }
                        }
                    )
                    for document in result.payload.documents
                )
        return tuple(documents) if documents else _bootstrap_documents(plan)


@dataclass(frozen=True)
class DeterministicForecastConfig:
    base_probability: float = 0.5
    blind_interval_width: float = 0.18
    market_weight: float = 0.25


class DeterministicForecastingEngine:
    def __init__(
        self,
        *,
        agents: tuple[AgentSpec, ...] = DEFAULT_AGENT_ROSTER,
        config: DeterministicForecastConfig | None = None,
    ) -> None:
        self._agents = agents
        self._config = config or DeterministicForecastConfig()

    async def blind_forecasts(
        self, question: ForecastQuestion, evidence: EvidenceGraph
    ) -> tuple[ForecastEstimate, ...]:
        return tuple(
            self._estimate(
                question=question,
                evidence=evidence,
                agent=agent,
                phase=ForecastPhase.BLIND,
                probability=self._blind_probability(agent.role, evidence),
                summary="Deterministic blind bootstrap forecast pending LLM integration.",
            )
            for agent in self._agents
        )

    async def critiques(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
    ) -> tuple[Critique, ...]:
        del question, evidence
        return tuple(
            Critique(
                critique_id=f"critique:{forecast.forecast_id}",
                critic_agent_id="deterministic_critic",
                target_forecast_id=forecast.forecast_id,
                issues=(
                    "Forecast uses deterministic bootstrap evidence only.",
                    "Live research and model reasoning are not integrated yet.",
                ),
                overconfidence_risk=0.75,
                settlement_rule_risk=0.5,
                recommended_revision="Widen uncertainty and keep probability close to base rate.",
            )
            for forecast in forecasts
        )

    async def blind_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
        critiques: tuple[Critique, ...],
    ) -> tuple[ForecastEstimate, ...]:
        del critiques
        return tuple(
            self._estimate(
                question=question,
                evidence=evidence,
                agent=self._agent_for(forecast.agent_id),
                phase=ForecastPhase.BLIND_REVISION,
                probability=(forecast.probability + self._config.base_probability) / 2.0,
                summary="Deterministic revision widened uncertainty after critique.",
            )
            for forecast in forecasts
        )

    async def market_aware_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        raw_aggregation: AggregationResult,
        reveal: MarketReveal,
    ) -> tuple[ForecastEstimate, ...]:
        market_probability = _market_probability(reveal)
        if market_probability is None:
            blended = raw_aggregation.probability
        else:
            blended = (
                (1.0 - self._config.market_weight) * raw_aggregation.probability
                + self._config.market_weight * market_probability
            )
        return tuple(
            self._estimate(
                question=question,
                evidence=evidence,
                agent=agent,
                phase=ForecastPhase.MARKET_AWARE,
                probability=blended,
                summary=(
                    "Deterministic market-aware revision blended raw estimate with "
                    "revealed price."
                ),
            )
            for agent in self._agents
        )

    def _estimate(
        self,
        *,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        agent: AgentSpec,
        phase: ForecastPhase,
        probability: float,
        summary: str,
    ) -> ForecastEstimate:
        probability = clamp_probability(probability, epsilon=0.0)
        width = self._config.blind_interval_width
        evidence_ids = tuple(claim.claim_id for claim in evidence.claims[:4])
        forecast_id = sha256_text(f"{question.market_ticker}:{agent.agent_id}:{phase.value}")[:24]
        return ForecastEstimate(
            forecast_id=forecast_id,
            agent_id=agent.agent_id,
            role=agent.role,
            phase=phase,
            probability=probability,
            interval_lower=max(0.0, probability - width),
            interval_upper=min(1.0, probability + width),
            confidence=0.35,
            effective_sample_size=2.0,
            major_assumptions=("No live model or external research has been run.",),
            key_uncertainties=("Live evidence integration is pending.",),
            strongest_supporting_evidence=evidence_ids[:2],
            strongest_opposing_evidence=evidence_ids[2:4],
            failure_modes=("Bootstrap mode is not a real forecast.",),
            important_unknowns=("Domain-specific base rates and current evidence.",),
            reasoning_summary=summary,
            estimated_calibration=0.45,
            evidence_ids=evidence_ids,
        )

    def _blind_probability(self, role: AgentRole, evidence: EvidenceGraph) -> float:
        del evidence
        offsets = {
            AgentRole.BASE_RATE: -0.03,
            AgentRole.DOMAIN_MODELER: 0.02,
            AgentRole.CURRENT_EVENTS: 0.01,
            AgentRole.RULES_ANALYST: -0.01,
            AgentRole.SKEPTIC: -0.06,
            AgentRole.INTEGRATOR: 0.0,
        }
        return self._config.base_probability + offsets[role]

    def _agent_for(self, agent_id: str) -> AgentSpec:
        for agent in self._agents:
            if agent.agent_id == agent_id:
                return agent
        raise KeyError(f"unknown deterministic agent: {agent_id}")


def _market_probability(reveal: MarketReveal) -> float | None:
    if reveal.yes_bid is not None and reveal.yes_ask is not None:
        return (reveal.yes_bid + reveal.yes_ask) / 2.0
    if reveal.yes_ask is not None and reveal.no_ask is not None:
        yes_cost = reveal.yes_ask
        no_cost = reveal.no_ask
        total = yes_cost + no_cost
        if total > 0:
            return yes_cost / total
    return None


def _bootstrap_documents(plan: ResearchPlan) -> tuple[SourceDocument, ...]:
    return tuple(
        SourceDocument(
            uri=f"local://research/{plan.market_ticker}/{task.dedup_key}",
            title=f"Bootstrap research for {task.dedup_key}",
            publisher="oracle",
            content=f"Research task pending live tool integration: {task.question}",
            credibility=0.45,
            metadata={"task_id": task.task_id, "dedup_key": task.dedup_key},
        )
        for task in plan.tasks
    )


def _tool_request_id(task_id: str, tool_id: str) -> str:
    return f"toolreq_{sha256_text(f'{task_id}:{tool_id}')[:24]}"
