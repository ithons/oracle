from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime
from enum import StrEnum
from time import perf_counter
from typing import Protocol, TypeVar, cast, runtime_checkable

from oracle.aggregation.aggregator import AggregatorConfig, aggregate_forecasts
from oracle.aggregation.schemas import AggregationResult
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue, OracleModel
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.profile import ForecastProfile
from oracle.forecasting.schemas import Critique, ForecastEstimate, carry_forward_forecasts
from oracle.forecasting.triage import TriageRejectedError, TriageVerdict
from oracle.llm.provider import LLMCallRecord, LLMTraceProvider
from oracle.market.compiler import MarketCompiler
from oracle.market.live_client import RecommendationMarketRefresher
from oracle.observability.telemetry import StageTelemetryEvent, TelemetrySink
from oracle.recommendation.engine import recommend
from oracle.recommendation.schemas import MarketReveal, Recommendation, RecommendationConfig
from oracle.research.quality import (
    DeterministicResearchQualityEvaluator,
    ResearchQualityReport,
    ResearchQualityStatus,
    missing_research_quality_report,
)
from oracle.research.schemas import ResearchPlan
from oracle.tools.schemas import ToolExecutionResult
from oracle.venue.kalshi.liveness import require_active_market
from oracle.venue.kalshi.schemas import ForecastQuestion, KalshiMarket
from oracle.venue.kalshi.urls import parse_market_identifier

T = TypeVar("T")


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


class ResearchQualityEvaluator(Protocol):
    def evaluate(
        self,
        *,
        plan: ResearchPlan,
        evidence: EvidenceGraph,
    ) -> ResearchQualityReport | None:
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


class TriageEngine(Protocol):
    async def triage(self, question: ForecastQuestion) -> TriageVerdict:
        raise NotImplementedError


# Runs built without a profile keep the original full pipeline and skip triage.
_UNPROFILED = ForecastProfile(triage=False)


class RunExecutionMode(StrEnum):
    UNSPECIFIED = "unspecified"
    LIVE = "live"
    SMOKE = "smoke"
    REPLAY = "replay"
    EXPERIMENT = "experiment"


class ResearchQualityGateError(RuntimeError):
    def __init__(self, report: ResearchQualityReport) -> None:
        self.report = report
        codes = ", ".join(issue.code.value for issue in report.issues)
        super().__init__(f"live research quality gate failed: {codes}")


def _enforces_live_research_quality(mode: RunExecutionMode) -> bool:
    return mode in {RunExecutionMode.LIVE, RunExecutionMode.EXPERIMENT}


class ForecastRunCheckpoint(OracleModel):
    execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED
    question: ForecastQuestion | None = None
    triage: TriageVerdict | None = None
    research_plan: ResearchPlan | None = None
    evidence: EvidenceGraph | None = None
    research_quality: ResearchQualityReport | None = None
    tool_results: tuple[ToolExecutionResult, ...] = ()
    blind_forecasts: tuple[ForecastEstimate, ...] | None = None
    critiques: tuple[Critique, ...] | None = None
    blind_revisions: tuple[ForecastEstimate, ...] | None = None
    raw_aggregation: AggregationResult | None = None
    market_reveal: MarketReveal | None = None
    decision_market_reveal: MarketReveal | None = None
    market_aware_revisions: tuple[ForecastEstimate, ...] | None = None
    final_aggregation: AggregationResult | None = None
    recommendation: Recommendation | None = None


class ForecastRunResult(OracleModel):
    execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED
    question: ForecastQuestion
    triage: TriageVerdict | None = None
    research_plan: ResearchPlan
    evidence: EvidenceGraph
    research_quality: ResearchQualityReport
    tool_results: tuple[ToolExecutionResult, ...] = ()
    blind_forecasts: tuple[ForecastEstimate, ...]
    critiques: tuple[Critique, ...]
    blind_revisions: tuple[ForecastEstimate, ...]
    raw_aggregation: AggregationResult
    market_reveal: MarketReveal
    decision_market_reveal: MarketReveal | None = None
    market_aware_revisions: tuple[ForecastEstimate, ...]
    final_aggregation: AggregationResult
    recommendation: Recommendation
    stage_events: tuple[StageTelemetryEvent, ...] = ()
    llm_calls: tuple[LLMCallRecord, ...] = ()

    @property
    def recommendation_reveal(self) -> MarketReveal:
        return self.decision_market_reveal or self.market_reveal


class OracleWorkflow:
    def __init__(
        self,
        *,
        market_client: MarketClient,
        research_engine: ResearchEngine,
        forecasting_engine: ForecastingEngine,
        compiler: MarketCompiler | None = None,
        recommendation_config: RecommendationConfig | None = None,
        aggregator_config: AggregatorConfig | None = None,
        telemetry_sink: TelemetrySink | None = None,
        llm_trace_provider: LLMTraceProvider | None = None,
        execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED,
        research_quality_evaluator: ResearchQualityEvaluator | None = None,
        question_validator: Callable[[ForecastQuestion], None] | None = None,
        profile: ForecastProfile | None = None,
        triage_engine: TriageEngine | None = None,
    ) -> None:
        self._profile = profile or _UNPROFILED
        if self._profile.triage and triage_engine is None:
            raise ValueError("a triaged forecast profile needs a triage engine")
        self._triage_engine = triage_engine
        self._market_client = market_client
        self._research_engine = research_engine
        self._forecasting_engine = forecasting_engine
        self._compiler = compiler or MarketCompiler()
        self._recommendation_config = recommendation_config or RecommendationConfig()
        self._aggregator_config = aggregator_config
        self._telemetry_sink = telemetry_sink
        self._llm_trace_provider = llm_trace_provider
        self._execution_mode = execution_mode
        self._research_quality_evaluator = (
            research_quality_evaluator or DeterministicResearchQualityEvaluator()
        )
        self._question_validator = question_validator
        self._stage_events: list[StageTelemetryEvent] = []
        self._checkpoint = ForecastRunCheckpoint(execution_mode=execution_mode)
        self._llm_call_offset = 0

    @property
    def stage_events(self) -> tuple[StageTelemetryEvent, ...]:
        return tuple(self._stage_events)

    @property
    def checkpoint(self) -> ForecastRunCheckpoint:
        return self._checkpoint

    @property
    def llm_calls(self) -> tuple[LLMCallRecord, ...]:
        if self._llm_trace_provider is None:
            return ()
        return self._llm_trace_provider.llm_call_records[self._llm_call_offset :]

    async def run(self, market_input: str) -> ForecastRunResult:
        self._stage_events = []
        self._checkpoint = ForecastRunCheckpoint(execution_mode=self._execution_mode)
        self._llm_call_offset = (
            len(self._llm_trace_provider.llm_call_records)
            if self._llm_trace_provider is not None
            else 0
        )
        identifier = parse_market_identifier(market_input)
        ticker = identifier.ticker
        market = await self._run_async_stage(
            "market_ingestion",
            ticker,
            lambda: self._market_client.get_market(ticker),
        )
        if self._execution_mode in {
            RunExecutionMode.LIVE,
            RunExecutionMode.EXPERIMENT,
        }:
            self._run_sync_stage(
                "market_liveness",
                ticker,
                lambda: require_active_market(market),
            )
        question = self._run_sync_stage(
            "question_compilation",
            ticker,
            lambda: self._compiler.compile_question(market),
        )
        question_validator = self._question_validator
        if question_validator is not None:
            self._run_sync_stage(
                "question_authorization",
                ticker,
                lambda: question_validator(question),
            )
        self._update_checkpoint(question=question)
        triage = await self._triage(question)
        research_plan = await self._run_async_stage(
            "research_planning",
            ticker,
            lambda: self._research_engine.plan(question),
        )
        self._update_checkpoint(research_plan=research_plan)
        try:
            evidence = await self._run_async_stage(
                "evidence_gathering",
                ticker,
                lambda: self._research_engine.gather(research_plan),
            )
        except Exception:
            self._update_checkpoint(tool_results=_tool_results_for(self._research_engine))
            raise
        tool_results = _tool_results_for(self._research_engine)
        self._update_checkpoint(evidence=evidence, tool_results=tool_results)
        research_quality = self._run_sync_stage(
            "research_quality_gate",
            ticker,
            lambda: self._evaluate_research_quality(research_plan, evidence),
        )
        blind_forecasts = await self._run_async_stage(
            "blind_forecasting",
            ticker,
            lambda: self._forecasting_engine.blind_forecasts(question, evidence),
        )
        self._update_checkpoint(blind_forecasts=blind_forecasts)
        critiques = await self._run_async_stage(
            "peer_critique",
            ticker,
            lambda: self._critiques(question, evidence, blind_forecasts),
        )
        self._update_checkpoint(critiques=critiques)
        blind_revisions = await self._run_async_stage(
            "blind_revision",
            ticker,
            lambda: self._blind_revisions(question, evidence, blind_forecasts, critiques),
        )
        self._update_checkpoint(blind_revisions=blind_revisions)
        raw_aggregation = self._run_sync_stage(
            "raw_aggregation",
            ticker,
            lambda: aggregate_forecasts(
                blind_revisions,
                ForecastPhase.BLIND_REVISION,
                self._aggregator_config,
            ),
        )
        self._update_checkpoint(raw_aggregation=raw_aggregation)
        reveal = await self._run_async_stage(
            "market_reveal",
            ticker,
            lambda: self._market_client.reveal_market(ticker),
        )
        self._update_checkpoint(market_reveal=reveal)
        market_aware = await self._run_async_stage(
            "market_aware_revision",
            ticker,
            lambda: self._market_aware(
                question, evidence, raw_aggregation, reveal, blind_revisions
            ),
        )
        self._update_checkpoint(market_aware_revisions=market_aware)
        final_aggregation = self._run_sync_stage(
            "final_aggregation",
            ticker,
            lambda: aggregate_forecasts(
                market_aware,
                ForecastPhase.MARKET_AWARE,
                self._aggregator_config,
            ),
        )
        self._update_checkpoint(final_aggregation=final_aggregation)
        decision_reveal = None
        if isinstance(self._market_client, RecommendationMarketRefresher):
            refresher = cast(RecommendationMarketRefresher, self._market_client)
            decision_reveal = await self._run_async_stage(
                "recommendation_market_refresh",
                ticker,
                lambda: refresher.refresh_market_for_recommendation(ticker),
            )
            self._update_checkpoint(decision_market_reveal=decision_reveal)
        recommendation_reveal = decision_reveal or reveal
        final_recommendation = self._run_sync_stage(
            "recommendation",
            ticker,
            lambda: recommend(
                final_aggregation,
                recommendation_reveal,
                self._recommendation_config,
                raw_aggregation=raw_aggregation,
                data_quality_blocked=(
                    _enforces_live_research_quality(self._execution_mode)
                    and research_quality.status is ResearchQualityStatus.DEGRADED
                ),
                research_quality=cast(
                    dict[str, JsonValue], research_quality.model_dump(mode="json")
                ),
            ),
        )
        self._update_checkpoint(recommendation=final_recommendation)
        return ForecastRunResult(
            execution_mode=self._execution_mode,
            question=question,
            triage=triage,
            research_plan=research_plan,
            evidence=evidence,
            research_quality=research_quality,
            tool_results=tool_results,
            blind_forecasts=blind_forecasts,
            critiques=critiques,
            blind_revisions=blind_revisions,
            raw_aggregation=raw_aggregation,
            market_reveal=reveal,
            decision_market_reveal=decision_reveal,
            market_aware_revisions=market_aware,
            final_aggregation=final_aggregation,
            recommendation=final_recommendation,
            stage_events=tuple(self._stage_events),
            llm_calls=self.llm_calls,
        )

    async def _triage(self, question: ForecastQuestion) -> TriageVerdict | None:
        engine = self._triage_engine
        if not self._profile.triage or engine is None:
            return None
        verdict = await self._run_async_stage(
            "triage", question.market_ticker, lambda: engine.triage(question)
        )
        self._update_checkpoint(triage=verdict)
        if not verdict.worth_forecasting:
            raise TriageRejectedError(verdict)
        return verdict

    async def _critiques(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
    ) -> tuple[Critique, ...]:
        if not self._profile.debate:
            return ()
        return await self._forecasting_engine.critiques(question, evidence, forecasts)

    async def _blind_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
        critiques: tuple[Critique, ...],
    ) -> tuple[ForecastEstimate, ...]:
        if not self._profile.debate:
            return carry_forward_forecasts(forecasts, ForecastPhase.BLIND_REVISION)
        return await self._forecasting_engine.blind_revisions(
            question, evidence, forecasts, critiques
        )

    async def _market_aware(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        raw_aggregation: AggregationResult,
        reveal: MarketReveal,
        blind_revisions: tuple[ForecastEstimate, ...],
    ) -> tuple[ForecastEstimate, ...]:
        if not self._profile.market_aware_revision:
            # The price-aware stage is skipped: the locked blind forecasts stand unchanged.
            return carry_forward_forecasts(blind_revisions, ForecastPhase.MARKET_AWARE)
        return await self._forecasting_engine.market_aware_revisions(
            question, evidence, raw_aggregation, reveal
        )

    def _evaluate_research_quality(
        self,
        plan: ResearchPlan,
        evidence: EvidenceGraph,
    ) -> ResearchQualityReport:
        report = self._research_quality_evaluator.evaluate(plan=plan, evidence=evidence)
        if report is None:
            report = missing_research_quality_report(plan=plan, evidence=evidence)
        self._update_checkpoint(research_quality=report)
        if (
            _enforces_live_research_quality(self._execution_mode)
            and report.status is ResearchQualityStatus.FAIL
        ):
            raise ResearchQualityGateError(report)
        return report

    def _update_checkpoint(self, **updates: object) -> None:
        self._checkpoint = self._checkpoint.model_copy(update=updates)

    async def _run_async_stage(
        self,
        stage_name: str,
        market_ticker: str,
        operation: Callable[[], Awaitable[T]],
    ) -> T:
        started_at = utc_now()
        started_monotonic = perf_counter()
        self._emit_stage(
            StageTelemetryEvent(
                stage_name=stage_name,
                market_ticker=market_ticker,
                status="started",
                started_at=started_at,
            )
        )
        try:
            result = await operation()
        except Exception as exc:
            self._emit_failed_stage(stage_name, market_ticker, started_at, started_monotonic, exc)
            raise
        self._emit_completed_stage(stage_name, market_ticker, started_at, started_monotonic)
        return result

    def _run_sync_stage(
        self,
        stage_name: str,
        market_ticker: str,
        operation: Callable[[], T],
    ) -> T:
        started_at = utc_now()
        started_monotonic = perf_counter()
        self._emit_stage(
            StageTelemetryEvent(
                stage_name=stage_name,
                market_ticker=market_ticker,
                status="started",
                started_at=started_at,
            )
        )
        try:
            result = operation()
        except Exception as exc:
            self._emit_failed_stage(stage_name, market_ticker, started_at, started_monotonic, exc)
            raise
        self._emit_completed_stage(stage_name, market_ticker, started_at, started_monotonic)
        return result

    def _emit_completed_stage(
        self,
        stage_name: str,
        market_ticker: str,
        started_at: datetime,
        started_monotonic: float,
    ) -> None:
        self._emit_stage(
            StageTelemetryEvent(
                stage_name=stage_name,
                market_ticker=market_ticker,
                status="completed",
                started_at=started_at,
                completed_at=utc_now(),
                duration_ms=_duration_ms(started_monotonic),
            )
        )

    def _emit_failed_stage(
        self,
        stage_name: str,
        market_ticker: str,
        started_at: datetime,
        started_monotonic: float,
        exc: Exception,
    ) -> None:
        self._emit_stage(
            StageTelemetryEvent(
                stage_name=stage_name,
                market_ticker=market_ticker,
                status="failed",
                started_at=started_at,
                completed_at=utc_now(),
                duration_ms=_duration_ms(started_monotonic),
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
        )

    def _emit_stage(self, event: StageTelemetryEvent) -> None:
        self._stage_events.append(event)
        if self._telemetry_sink is None:
            return
        self._telemetry_sink.emit_stage(event)


def _tool_results_for(research_engine: ResearchEngine) -> tuple[ToolExecutionResult, ...]:
    if isinstance(research_engine, ToolTraceProvider):
        return research_engine.tool_results
    return ()


def _duration_ms(started_monotonic: float) -> int:
    return max(0, round((perf_counter() - started_monotonic) * 1000))
