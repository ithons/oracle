from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import cast

from sqlalchemy import delete, func, select
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RecommendationAction, RunStatus, StageStatus
from oracle.evaluation.policy import (
    PRODUCTION_POLICY_ID,
    TRADE_CANDIDATE_POLICY_ID,
    PolicyDecision,
    PolicyDecisionEvaluation,
    PolicyDecisionSource,
    PolicyPerformanceSummary,
    evaluate_policy_decision,
    summarize_all_policies,
)
from oracle.evaluation.schemas import ForecastEvaluation, MarketOutcome
from oracle.evaluation.service import evaluate_probability
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.schemas import Critique, ForecastEstimate
from oracle.market.ingestion import MarketIngestionResult
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.workflow import ForecastRunResult
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AgentRow,
    AgentRunRow,
    AggregationRow,
    ArtifactRow,
    CacheEntryRow,
    ConfigSnapshotRow,
    CritiqueRow,
    EvaluationRow,
    EvidenceClaimRow,
    EvidenceEdgeRow,
    ForecastRow,
    ForecastRunRow,
    MarketRevealRow,
    MarketRow,
    MarketSnapshotRow,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
    RecommendationRow,
    ResearchTaskRow,
    RunStageRow,
    SourceFetchRow,
    SourceRow,
    ToolCallRow,
)
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    MarketReveal,
    Recommendation,
    RecommendationSide,
    ShadowPolicyResult,
    TradeCandidate,
)
from oracle.research.schemas import ResearchPlan
from oracle.tools.schemas import ToolExecutionResult


@dataclass(frozen=True, slots=True)
class RunOutcomeCandidate:
    run_id: str
    market_ticker: str


class ConfigSnapshotRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save(self, payload: dict[str, JsonValue]) -> str:
        digest = build_config_hash(payload)
        self._session.merge(
            ConfigSnapshotRow(
                hash=digest,
                payload=_json_object(payload),
                created_at=utc_now(),
            )
        )
        return digest


class ForecastRunRepository:
    def __init__(self, session: Session, blob_store: BlobStore | None = None) -> None:
        self._session = session
        self._blob_store = blob_store
        self._saved_agent_ids: set[str] = set()

    def save_result(
        self,
        *,
        run_id: str,
        config_hash: str,
        result: ForecastRunResult,
    ) -> None:
        now = utc_now()
        question = result.question
        _save_market_row(
            self._session,
            ticker=question.market_ticker,
            event_ticker=question.event_ticker,
            title=question.title,
            rules=question.resolution_criteria,
            settlement_sources=result.question.settlement_sources,
            category=question.category,
            close_time=question.close_time,
            expected_expiration_time=question.expected_expiration_time,
        )
        self._session.merge(
            ForecastRunRow(
                id=run_id,
                market_ticker=question.market_ticker,
                status=RunStatus.COMPLETED.value,
                config_hash=config_hash,
                created_at=now,
                completed_at=now,
            )
        )
        self._save_stage(run_id, "question_compilation", result.question.model_dump(mode="json"))
        self._save_research_plan(run_id, result.research_plan)
        self._save_evidence(run_id, result.evidence)
        self._save_tool_results(run_id, result.tool_results)
        self._save_forecasts(run_id, result.blind_forecasts)
        self._save_critiques(run_id, result.critiques)
        self._save_forecasts(run_id, result.blind_revisions)
        self._save_aggregation(run_id, result.raw_aggregation)
        self._save_market_reveal(run_id, result.market_reveal)
        self._save_forecasts(run_id, result.market_aware_revisions)
        self._save_aggregation(run_id, result.final_aggregation)
        self._save_recommendation(
            run_id,
            result.recommendation,
            market_ticker=question.market_ticker,
            domain=question.category,
            decided_at=result.market_reveal.revealed_at,
            fee_per_contract=result.market_reveal.fee_per_contract,
        )

    def _save_stage(self, run_id: str, name: str, output: object) -> None:
        self._session.merge(
            RunStageRow(
                run_id=run_id,
                name=name,
                status=StageStatus.COMPLETED.value,
                input_hash=None,
                output_hash=sha256_json(_json_value(output)),
                retry_count=0,
                started_at=utc_now(),
                completed_at=utc_now(),
            )
        )

    def _save_research_plan(self, run_id: str, plan: ResearchPlan) -> None:
        self._save_stage(run_id, "research_planning", plan.model_dump(mode="json"))
        for task in plan.tasks:
            self._session.merge(
                ResearchTaskRow(
                    id=task.task_id,
                    run_id=run_id,
                    question=task.question,
                    tool_policy={
                        "priority": task.priority.value,
                        "tool_domains": list(task.tool_domains),
                        "freshness_required": task.freshness_required,
                        "dedup_key": task.dedup_key,
                    },
                    status=task.status.value,
                    result_artifact_hash=None,
                )
            )

    def _save_evidence(self, run_id: str, graph: EvidenceGraph) -> None:
        self._save_stage(run_id, "evidence_gathering", graph.model_dump(mode="json"))
        for source in graph.sources:
            self._session.merge(
                SourceRow(
                    id=source.source_id,
                    canonical_uri=source.uri,
                    publisher=source.publisher,
                    title=source.title,
                    credibility_prior=source.credibility,
                )
            )
        for fetch in graph.fetches:
            self._save_artifact_if_available(fetch.raw_artifact_hash, "application/json")
            self._session.merge(
                SourceFetchRow(
                    id=fetch.fetch_id,
                    source_id=fetch.source_id,
                    fetched_at=fetch.fetched_at,
                    published_at=fetch.published_at,
                    content_hash=fetch.content_hash,
                    raw_artifact_hash=fetch.raw_artifact_hash,
                    metadata_json=_json_object(fetch.metadata),
                )
            )
        for claim in graph.claims:
            self._session.merge(
                EvidenceClaimRow(
                    id=claim.claim_id,
                    run_id=run_id,
                    source_id=claim.source_id,
                    fetch_id=claim.fetch_id,
                    text=claim.text,
                    stance=claim.stance.value,
                    confidence=claim.confidence,
                    credibility=claim.credibility,
                    recency=claim.recency,
                    importance=claim.importance,
                    extracted_at=claim.extracted_at,
                )
            )
        for edge in graph.edges:
            self._session.add(
                EvidenceEdgeRow(
                    source_claim_id=edge.source_claim_id,
                    target_claim_id=edge.target_claim_id,
                    edge_type=edge.edge_type.value,
                    confidence=edge.confidence,
                )
            )

    def _save_tool_results(
        self,
        run_id: str,
        results: tuple[ToolExecutionResult, ...],
    ) -> None:
        if not results:
            return
        self._save_stage(
            run_id,
            "tool_execution",
            [result.model_dump(mode="json") for result in results],
        )
        for result in results:
            output_payload = result.payload.model_dump(mode="json")
            output_hash = sha256_json(_json_value(output_payload))
            self._session.merge(
                ToolCallRow(
                    id=_tool_call_id(run_id, result),
                    run_id=run_id,
                    tool_id=result.request.tool_id,
                    phase=result.request.phase.value,
                    input_hash=sha256_json(_json_value(result.request.model_dump(mode="json"))),
                    output_hash=output_hash,
                    error=result.error,
                    latency_ms=result.latency_ms,
                )
            )
            if result.artifact_hash is None:
                continue
            self._save_artifact_if_available(result.artifact_hash, "application/json")
            self._session.merge(
                CacheEntryRow(
                    key=result.cache_key,
                    namespace=result.request.tool_id,
                    visibility_phase=result.visibility.value,
                    artifact_hash=result.artifact_hash,
                    created_at=result.cache_created_at or utc_now(),
                    expires_at=result.cache_expires_at,
                )
            )

    def _save_forecasts(self, run_id: str, forecasts: tuple[ForecastEstimate, ...]) -> None:
        for forecast in forecasts:
            self._save_agent(
                agent_id=forecast.agent_id,
                name=forecast.agent_id.replace("_", " ").title(),
                role=forecast.role.value,
            )
            agent_run_id = f"agent-run:{forecast.forecast_id}"
            payload = forecast.model_dump(mode="json")
            self._session.merge(
                AgentRunRow(
                    id=agent_run_id,
                    run_id=run_id,
                    agent_id=forecast.agent_id,
                    phase=forecast.phase.value,
                    input_hash=sha256_json(_json_value(forecast.evidence_ids)),
                    output_hash=sha256_json(_json_value(payload)),
                    model="deterministic",
                    latency_ms=0,
                )
            )
            self._session.merge(
                ForecastRow(
                    id=forecast.forecast_id,
                    run_id=run_id,
                    agent_run_id=agent_run_id,
                    phase=forecast.phase.value,
                    probability=forecast.probability,
                    interval_lower=forecast.interval_lower,
                    interval_upper=forecast.interval_upper,
                    confidence=forecast.confidence,
                    payload=_json_object(payload),
                    locked=int(forecast.locked),
                )
            )

    def _save_critiques(self, run_id: str, critiques: tuple[Critique, ...]) -> None:
        self._save_stage(
            run_id,
            "peer_critique",
            [critique.model_dump(mode="json") for critique in critiques],
        )
        for critique in critiques:
            self._save_agent(
                agent_id=critique.critic_agent_id,
                name=critique.critic_agent_id.replace("_", " ").title(),
                role="critic",
            )
            self._session.merge(
                CritiqueRow(
                    id=critique.critique_id,
                    run_id=run_id,
                    critic_agent_id=critique.critic_agent_id,
                    target_forecast_id=critique.target_forecast_id,
                    payload=_json_object(critique.model_dump(mode="json")),
                )
            )

    def _save_agent(self, *, agent_id: str, name: str, role: str) -> None:
        if agent_id in self._saved_agent_ids:
            return
        self._saved_agent_ids.add(agent_id)
        self._session.merge(
            AgentRow(
                id=agent_id,
                name=name,
                role=role,
                version="deterministic-v1",
            )
        )

    def _save_artifact_if_available(self, digest: str, content_type: str) -> None:
        if self._blob_store is None:
            return
        self._session.merge(
            ArtifactRow(
                sha256=digest,
                content_type=content_type,
                byte_count=self._blob_store.byte_count(digest),
                created_at=utc_now(),
            )
        )
        self._session.flush()

    def _save_aggregation(self, run_id: str, aggregation: AggregationResult) -> None:
        self._save_stage(
            run_id,
            f"{aggregation.phase.value}_aggregation",
            aggregation.model_dump(mode="json"),
        )
        self._session.add(
            AggregationRow(
                run_id=run_id,
                phase=aggregation.phase.value,
                method=aggregation.method,
                probability=aggregation.probability,
                interval_lower=aggregation.interval_lower,
                interval_upper=aggregation.interval_upper,
                weights=aggregation.weights,
                diagnostics=_json_object(aggregation.diagnostics),
            )
        )

    def _save_market_reveal(self, run_id: str, reveal: MarketReveal) -> None:
        self._save_stage(run_id, "market_reveal", reveal.model_dump(mode="json"))
        self._session.add(
            MarketRevealRow(
                run_id=run_id,
                revealed_at=reveal.revealed_at,
                yes_bid=reveal.yes_bid,
                yes_ask=reveal.yes_ask,
                no_bid=reveal.no_bid,
                no_ask=reveal.no_ask,
                depth=reveal.depth,
                spread=reveal.spread,
                payload=_json_object(reveal.model_dump(mode="json")),
            )
        )

    def _save_recommendation(
        self,
        run_id: str,
        recommendation: Recommendation,
        *,
        market_ticker: str,
        domain: str | None,
        decided_at: datetime,
        fee_per_contract: float,
    ) -> None:
        self._save_stage(run_id, "recommendation", recommendation.model_dump(mode="json"))
        self._session.add(
            RecommendationRow(
                run_id=run_id,
                action=recommendation.action.value,
                executable_price=recommendation.executable_price,
                expected_edge=recommendation.expected_edge,
                conservative_edge=recommendation.conservative_edge,
                diagnostics=_json_object(recommendation.diagnostics),
            )
        )
        for decision in _policy_decisions_from_recommendation(
            run_id=run_id,
            market_ticker=market_ticker,
            domain=domain,
            decided_at=decided_at,
            fee_per_contract=fee_per_contract,
            recommendation=recommendation,
        ):
            self._session.merge(_policy_decision_row(decision))


class MarketSnapshotRepository:
    def __init__(self, session: Session, blob_store: BlobStore) -> None:
        self._session = session
        self._blob_store = blob_store

    def save_ingestion(self, result: MarketIngestionResult) -> None:
        self._save_market(result.market)
        self._save_artifact(result.raw_market_hash, "application/json")
        if result.raw_orderbook_hash is not None:
            self._save_artifact(result.raw_orderbook_hash, "application/json")
        self._session.add(
            MarketSnapshotRow(
                market_ticker=result.market.ticker,
                fetched_at=result.fetched_at,
                visibility_phase=result.visibility.value,
                raw_artifact_hash=result.raw_market_hash,
                price_fields=_price_fields(result.market.price_snapshot),
                orderbook_artifact_hash=result.raw_orderbook_hash,
            )
        )

    def _save_market(self, market: KalshiMarket) -> None:
        _save_market_row(
            self._session,
            ticker=market.ticker,
            event_ticker=market.event_ticker,
            title=market.title,
            rules=_market_rules(market),
            settlement_sources=market.settlement_sources,
            category=market.category,
            close_time=market.close_time,
            expected_expiration_time=market.expected_expiration_time,
        )

    def _save_artifact(self, digest: str, content_type: str) -> None:
        self._session.merge(
            ArtifactRow(
                sha256=digest,
                content_type=content_type,
                byte_count=self._blob_store.byte_count(digest),
                created_at=utc_now(),
            )
        )
        self._session.flush()


class EvaluationRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save_outcome(self, outcome: MarketOutcome) -> None:
        self._session.merge(
            OutcomeRow(
                market_ticker=outcome.market_ticker,
                resolved_at=outcome.resolved_at,
                outcome=int(outcome.outcome),
                settlement_payload=_json_object(outcome.settlement_payload),
            )
        )

    def list_completed_runs(self, *, limit: int = 100) -> tuple[RunOutcomeCandidate, ...]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        rows = self._session.execute(
            select(ForecastRunRow.id, ForecastRunRow.market_ticker)
            .where(ForecastRunRow.status == RunStatus.COMPLETED.value)
            .order_by(ForecastRunRow.created_at)
            .limit(limit)
        ).tuples()
        return tuple(
            RunOutcomeCandidate(run_id=run_id, market_ticker=market_ticker)
            for run_id, market_ticker in rows
        )

    def evaluate_run(self, run_id: str) -> tuple[ForecastEvaluation, ...]:
        self._session.flush()
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        outcome_row = self._session.get(OutcomeRow, run.market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {run.market_ticker}")
        outcome = MarketOutcome(
            market_ticker=outcome_row.market_ticker,
            resolved_at=outcome_row.resolved_at,
            outcome=bool(outcome_row.outcome),
            settlement_payload=_json_value(outcome_row.settlement_payload),
        )
        aggregation_rows = tuple(
            self._session.scalars(
                select(AggregationRow).where(AggregationRow.run_id == run_id)
            )
        )
        evaluations = tuple(
            evaluate_probability(
                run_id=run_id,
                market_ticker=run.market_ticker,
                phase=aggregation.phase,
                probability=aggregation.probability,
                outcome=outcome,
            )
            for aggregation in aggregation_rows
        )
        self._replace_evaluations(run_id, evaluations)
        self._replace_policy_evaluations(
            run_id,
            tuple(
                evaluate_policy_decision(
                    decision,
                    outcome=outcome.outcome,
                    resolved_at=outcome.resolved_at,
                )
                for decision in self.list_policy_decisions(run_id=run_id)
            ),
        )
        return evaluations

    def evaluate_policy_decisions(self, run_id: str) -> tuple[PolicyDecisionEvaluation, ...]:
        self._session.flush()
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        outcome_row = self._session.get(OutcomeRow, run.market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {run.market_ticker}")
        outcome = MarketOutcome(
            market_ticker=outcome_row.market_ticker,
            resolved_at=outcome_row.resolved_at,
            outcome=bool(outcome_row.outcome),
            settlement_payload=_json_value(outcome_row.settlement_payload),
        )
        evaluations = tuple(
            evaluate_policy_decision(
                decision,
                outcome=outcome.outcome,
                resolved_at=outcome.resolved_at,
            )
            for decision in self.list_policy_decisions(run_id=run_id)
        )
        self._replace_policy_evaluations(run_id, evaluations)
        return evaluations

    def list_policy_decisions(
        self,
        *,
        run_id: str | None = None,
        limit: int | None = None,
    ) -> tuple[PolicyDecision, ...]:
        self._session.flush()
        statement = select(PolicyDecisionRow).order_by(PolicyDecisionRow.decided_at)
        if run_id is not None:
            statement = statement.where(PolicyDecisionRow.run_id == run_id)
        if limit is not None:
            if limit <= 0:
                raise ValueError("limit must be positive")
            statement = statement.limit(limit)
        return tuple(
            _policy_decision_from_row(row) for row in self._session.scalars(statement)
        )

    def list_policy_evaluations(
        self,
        *,
        run_id: str | None = None,
        limit: int | None = None,
    ) -> tuple[PolicyDecisionEvaluation, ...]:
        self._session.flush()
        statement = select(PolicyEvaluationRow).order_by(PolicyEvaluationRow.decided_at)
        if run_id is not None:
            statement = statement.where(PolicyEvaluationRow.run_id == run_id)
        if limit is not None:
            if limit <= 0:
                raise ValueError("limit must be positive")
            statement = statement.limit(limit)
        return tuple(
            _policy_evaluation_from_row(row) for row in self._session.scalars(statement)
        )

    def summarize_policy_performance(self) -> tuple[PolicyPerformanceSummary, ...]:
        return summarize_all_policies(
            self.list_policy_decisions(),
            self.list_policy_evaluations(),
        )

    def _replace_evaluations(
        self,
        run_id: str,
        evaluations: tuple[ForecastEvaluation, ...],
    ) -> None:
        self._session.flush()
        self._session.execute(delete(EvaluationRow).where(EvaluationRow.run_id == run_id))
        for evaluation in evaluations:
            self._session.add(
                EvaluationRow(
                    run_id=evaluation.run_id,
                    phase=evaluation.phase,
                    brier_score=evaluation.brier_score,
                    log_loss=evaluation.log_loss,
                    calibration_bucket=evaluation.calibration_bucket,
                    payload=_json_object(evaluation.model_dump(mode="json")),
                )
            )

    def _replace_policy_evaluations(
        self,
        run_id: str,
        evaluations: tuple[PolicyDecisionEvaluation, ...],
    ) -> None:
        self._session.flush()
        self._session.execute(
            delete(PolicyEvaluationRow).where(PolicyEvaluationRow.run_id == run_id)
        )
        for evaluation in evaluations:
            self._session.add(_policy_evaluation_row(evaluation))


class InspectionRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def list_runs(self, *, limit: int = 50) -> tuple[dict[str, JsonValue], ...]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        rows = self._session.scalars(
            select(ForecastRunRow).order_by(ForecastRunRow.created_at.desc()).limit(limit)
        )
        return tuple(self._run_summary_payload(run) for run in rows)

    def get_run_detail(self, run_id: str) -> dict[str, JsonValue] | None:
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            return None
        market = self._session.get(MarketRow, run.market_ticker)
        config_snapshot = self._session.get(ConfigSnapshotRow, run.config_hash)
        recommendation = self._session.scalar(
            select(RecommendationRow).where(RecommendationRow.run_id == run_id)
        )
        return {
            "id": run.id,
            "market_ticker": run.market_ticker,
            "status": run.status,
            "config_hash": run.config_hash,
            "config_snapshot": (
                _config_snapshot_row_payload(config_snapshot)
                if config_snapshot is not None
                else None
            ),
            "created_at": _iso_or_none(run.created_at),
            "completed_at": _iso_or_none(run.completed_at),
            "market": _market_row_payload(market),
            "stages": [
                _stage_row_payload(stage)
                for stage in self._session.scalars(
                    select(RunStageRow)
                    .where(RunStageRow.run_id == run_id)
                    .order_by(RunStageRow.id)
                )
            ],
            "aggregations": [
                _aggregation_row_payload(aggregation)
                for aggregation in self._session.scalars(
                    select(AggregationRow)
                    .where(AggregationRow.run_id == run_id)
                    .order_by(AggregationRow.id)
                )
            ],
            "recommendation": (
                _recommendation_row_payload(recommendation)
                if recommendation is not None
                else None
            ),
            "counts": {
                "forecasts": self._count(ForecastRow.run_id == run_id),
                "evidence_claims": self._count(EvidenceClaimRow.run_id == run_id),
                "tool_calls": self._count(ToolCallRow.run_id == run_id),
            },
        }

    def get_run_evaluations(self, run_id: str) -> tuple[dict[str, JsonValue], ...] | None:
        if self._session.get(ForecastRunRow, run_id) is None:
            return None
        rows = self._session.scalars(
            select(EvaluationRow)
            .where(EvaluationRow.run_id == run_id)
            .order_by(EvaluationRow.id)
        )
        return tuple(_evaluation_row_payload(row) for row in rows)

    def get_market_outcome(self, market_ticker: str) -> dict[str, JsonValue] | None:
        outcome = self._session.get(OutcomeRow, market_ticker)
        if outcome is None:
            return None
        return {
            "market_ticker": outcome.market_ticker,
            "resolved_at": _iso_or_none(outcome.resolved_at),
            "outcome": bool(outcome.outcome),
            "settlement_payload": _json_value(outcome.settlement_payload),
        }

    def _count(self, criterion: ColumnElement[bool]) -> int:
        count = self._session.scalar(select(func.count()).where(criterion))
        return int(count or 0)

    def _run_summary_payload(self, run: ForecastRunRow) -> dict[str, JsonValue]:
        market = self._session.get(MarketRow, run.market_ticker)
        final_aggregation = self._session.scalar(
            select(AggregationRow)
            .where(AggregationRow.run_id == run.id)
            .order_by(AggregationRow.id.desc())
        )
        recommendation = self._session.scalar(
            select(RecommendationRow).where(RecommendationRow.run_id == run.id)
        )
        return {
            "id": run.id,
            "market_ticker": run.market_ticker,
            "title": market.title if market is not None else run.market_ticker,
            "status": run.status,
            "created_at": _iso_or_none(run.created_at),
            "completed_at": _iso_or_none(run.completed_at),
            "final_probability": (
                final_aggregation.probability if final_aggregation is not None else None
            ),
            "recommendation": recommendation.action if recommendation is not None else None,
        }


def build_run_id(market_ticker: str, payload: object) -> str:
    return sha256_json(
        {
            "market_ticker": market_ticker,
            "payload": _json_value(payload),
            "created_at": utc_now().isoformat(),
        }
    )[:32]


def build_config_hash(config: object) -> str:
    return sha256_json(_json_value(config))


def _market_rules(market: KalshiMarket) -> str | None:
    parts = [part for part in (market.rules_primary, market.rules_secondary) if part]
    return "\n\n".join(parts) if parts else None


def _save_market_row(
    session: Session,
    *,
    ticker: str,
    event_ticker: str | None,
    title: str,
    rules: str | None,
    settlement_sources: tuple[str, ...],
    category: str | None,
    close_time: datetime | None,
    expected_expiration_time: datetime | None,
) -> None:
    session.merge(
        MarketRow(
            ticker=ticker,
            event_ticker=event_ticker,
            title=title,
            rules=rules,
            settlement_sources=list(settlement_sources),
            category=category,
            close_time=close_time,
            expected_expiration_time=expected_expiration_time,
        )
    )
    session.flush()


def _price_fields(snapshot: PriceSnapshot | None) -> dict[str, float | None]:
    if snapshot is None:
        return {}
    return {
        "yes_bid": snapshot.yes_bid,
        "yes_ask": snapshot.yes_ask,
        "no_bid": snapshot.no_bid,
        "no_ask": snapshot.no_ask,
        "last_price": snapshot.last_price,
        "volume": snapshot.volume,
        "open_interest": snapshot.open_interest,
        "liquidity": snapshot.liquidity,
    }


def _tool_call_id(run_id: str, result: ToolExecutionResult) -> str:
    digest = sha256_json(
        {
            "run_id": run_id,
            "request_id": result.request.request_id,
            "cache_key": result.cache_key,
        }
    )
    return f"toolcall_{digest[:24]}"


def _policy_decisions_from_recommendation(
    *,
    run_id: str,
    market_ticker: str,
    domain: str | None,
    decided_at: datetime,
    fee_per_contract: float,
    recommendation: Recommendation,
) -> tuple[PolicyDecision, ...]:
    diagnostics = recommendation.diagnostics
    audit = diagnostics.get("edge_audit")
    audit_payload = audit if isinstance(audit, dict) else {}
    primary_reason = _edge_audit_reason(audit_payload)
    decisions = [
        PolicyDecision(
            decision_id=_policy_decision_id(
                run_id=run_id,
                source=PolicyDecisionSource.PRODUCTION,
                policy_id=PRODUCTION_POLICY_ID,
            ),
            run_id=run_id,
            market_ticker=market_ticker,
            policy_id=PRODUCTION_POLICY_ID,
            source=PolicyDecisionSource.PRODUCTION,
            action=recommendation.action,
            side=_recommendation_side(recommendation.action, audit_payload),
            executable_price=recommendation.executable_price,
            fee_per_contract=fee_per_contract,
            point_edge=recommendation.expected_edge,
            conservative_edge=recommendation.conservative_edge,
            primary_rejection_reason=primary_reason,
            domain=domain,
            decided_at=decided_at,
            diagnostics=_json_diagnostics(recommendation.model_dump(mode="json")),
        )
    ]
    decisions.extend(
        _shadow_policy_decision(
            run_id=run_id,
            market_ticker=market_ticker,
            domain=domain,
            decided_at=decided_at,
            fee_per_contract=fee_per_contract,
            policy=policy,
        )
        for policy in _shadow_policy_results(diagnostics)
    )
    candidate = _trade_candidate(diagnostics)
    if candidate is not None:
        decisions.append(
            PolicyDecision(
                decision_id=_policy_decision_id(
                    run_id=run_id,
                    source=PolicyDecisionSource.TRADE_CANDIDATE,
                    policy_id=TRADE_CANDIDATE_POLICY_ID,
                ),
                run_id=run_id,
                market_ticker=market_ticker,
                policy_id=TRADE_CANDIDATE_POLICY_ID,
                source=PolicyDecisionSource.TRADE_CANDIDATE,
                action=candidate.action,
                side=candidate.side,
                executable_price=candidate.executable_price,
                fee_per_contract=fee_per_contract,
                point_edge=candidate.point_edge,
                conservative_edge=candidate.conservative_edge,
                primary_rejection_reason=primary_reason,
                domain=domain,
                decided_at=decided_at,
                diagnostics=_json_diagnostics(candidate.model_dump(mode="json")),
            )
        )
    return tuple(decisions)


def _shadow_policy_decision(
    *,
    run_id: str,
    market_ticker: str,
    domain: str | None,
    decided_at: datetime,
    fee_per_contract: float,
    policy: ShadowPolicyResult,
) -> PolicyDecision:
    return PolicyDecision(
        decision_id=_policy_decision_id(
            run_id=run_id,
            source=PolicyDecisionSource.SHADOW,
            policy_id=policy.policy_id.value,
        ),
        run_id=run_id,
        market_ticker=market_ticker,
        policy_id=policy.policy_id.value,
        source=PolicyDecisionSource.SHADOW,
        action=policy.action,
        side=policy.side,
        executable_price=policy.executable_price,
        fee_per_contract=fee_per_contract,
        point_edge=policy.expected_edge,
        conservative_edge=policy.conservative_edge,
        primary_rejection_reason=policy.primary_rejection_reason,
        domain=domain,
        decided_at=decided_at,
        diagnostics=_json_diagnostics(policy.model_dump(mode="json")),
    )


def _shadow_policy_results(
    diagnostics: dict[str, JsonValue],
) -> tuple[ShadowPolicyResult, ...]:
    raw = diagnostics.get("shadow_policies")
    if not isinstance(raw, list):
        return ()
    policies: list[ShadowPolicyResult] = []
    for item in raw:
        if isinstance(item, dict):
            policies.append(ShadowPolicyResult.model_validate(item))
    return tuple(policies)


def _trade_candidate(diagnostics: dict[str, JsonValue]) -> TradeCandidate | None:
    raw = diagnostics.get("trade_candidate")
    if not isinstance(raw, dict):
        return None
    return TradeCandidate.model_validate(raw)


def _edge_audit_reason(
    audit_payload: dict[str, JsonValue],
) -> EdgeAuditRejectionReason | None:
    raw = audit_payload.get("primary_rejection_reason")
    if not isinstance(raw, str):
        return None
    return EdgeAuditRejectionReason(raw)


def _recommendation_side(
    action: object,
    audit_payload: dict[str, JsonValue],
) -> RecommendationSide | None:
    if action == "BUY YES" or action is RecommendationAction.BUY_YES:
        return RecommendationSide.YES
    if action == "BUY NO" or action is RecommendationAction.BUY_NO:
        return RecommendationSide.NO
    raw = audit_payload.get("primary_blocked_side")
    if not isinstance(raw, str):
        return None
    return RecommendationSide(raw)


def _policy_decision_id(
    *,
    run_id: str,
    source: PolicyDecisionSource,
    policy_id: str,
) -> str:
    digest = sha256_json({"run_id": run_id, "source": source.value, "policy_id": policy_id})
    return f"policydec_{digest[:24]}"


def _policy_decision_row(decision: PolicyDecision) -> PolicyDecisionRow:
    return PolicyDecisionRow(
        id=decision.decision_id,
        run_id=decision.run_id,
        market_ticker=decision.market_ticker,
        policy_id=decision.policy_id,
        source=decision.source.value,
        action=decision.action.value,
        side=decision.side.value if decision.side is not None else None,
        executable_price=decision.executable_price,
        fee_per_contract=decision.fee_per_contract,
        point_edge=decision.point_edge,
        conservative_edge=decision.conservative_edge,
        primary_rejection_reason=(
            decision.primary_rejection_reason.value
            if decision.primary_rejection_reason is not None
            else None
        ),
        domain=decision.domain,
        decided_at=decision.decided_at,
        diagnostics=_json_object(decision.diagnostics),
    )


def _policy_decision_from_row(row: PolicyDecisionRow) -> PolicyDecision:
    return PolicyDecision(
        decision_id=row.id,
        run_id=row.run_id,
        market_ticker=row.market_ticker,
        policy_id=row.policy_id,
        source=PolicyDecisionSource(row.source),
        action=RecommendationAction(row.action),
        side=RecommendationSide(row.side) if row.side is not None else None,
        executable_price=row.executable_price,
        fee_per_contract=row.fee_per_contract,
        point_edge=row.point_edge,
        conservative_edge=row.conservative_edge,
        primary_rejection_reason=(
            EdgeAuditRejectionReason(row.primary_rejection_reason)
            if row.primary_rejection_reason is not None
            else None
        ),
        domain=row.domain,
        decided_at=row.decided_at,
        diagnostics=_json_diagnostics(row.diagnostics),
    )


def _policy_evaluation_row(evaluation: PolicyDecisionEvaluation) -> PolicyEvaluationRow:
    return PolicyEvaluationRow(
        decision_id=evaluation.decision_id,
        run_id=evaluation.run_id,
        market_ticker=evaluation.market_ticker,
        policy_id=evaluation.policy_id,
        source=evaluation.source.value,
        action=evaluation.action.value,
        side=evaluation.side.value if evaluation.side is not None else None,
        outcome=int(evaluation.outcome),
        resolved_at=evaluation.resolved_at,
        decided_at=evaluation.decided_at,
        executable_price=evaluation.executable_price,
        fee_per_contract=evaluation.fee_per_contract,
        point_edge=evaluation.point_edge,
        conservative_edge=evaluation.conservative_edge,
        primary_rejection_reason=(
            evaluation.primary_rejection_reason.value
            if evaluation.primary_rejection_reason is not None
            else None
        ),
        realized_return=evaluation.realized_return,
        hit=int(evaluation.hit) if evaluation.hit is not None else None,
    )


def _policy_evaluation_from_row(row: PolicyEvaluationRow) -> PolicyDecisionEvaluation:
    return PolicyDecisionEvaluation(
        decision_id=row.decision_id,
        run_id=row.run_id,
        market_ticker=row.market_ticker,
        policy_id=row.policy_id,
        source=PolicyDecisionSource(row.source),
        action=RecommendationAction(row.action),
        side=RecommendationSide(row.side) if row.side is not None else None,
        outcome=bool(row.outcome),
        resolved_at=row.resolved_at,
        decided_at=row.decided_at,
        executable_price=row.executable_price,
        fee_per_contract=row.fee_per_contract,
        point_edge=row.point_edge,
        conservative_edge=row.conservative_edge,
        primary_rejection_reason=(
            EdgeAuditRejectionReason(row.primary_rejection_reason)
            if row.primary_rejection_reason is not None
            else None
        ),
        realized_return=row.realized_return,
        hit=bool(row.hit) if row.hit is not None else None,
    )


def _market_row_payload(market: MarketRow | None) -> dict[str, JsonValue] | None:
    if market is None:
        return None
    return {
        "ticker": market.ticker,
        "event_ticker": market.event_ticker,
        "title": market.title,
        "rules": market.rules,
        "settlement_sources": _json_value(market.settlement_sources),
        "category": market.category,
        "close_time": _iso_or_none(market.close_time),
        "expected_expiration_time": _iso_or_none(market.expected_expiration_time),
    }


def _stage_row_payload(row: RunStageRow) -> dict[str, JsonValue]:
    return {
        "name": row.name,
        "status": row.status,
        "input_hash": row.input_hash,
        "output_hash": row.output_hash,
        "retry_count": row.retry_count,
        "started_at": _iso_or_none(row.started_at),
        "completed_at": _iso_or_none(row.completed_at),
    }


def _aggregation_row_payload(row: AggregationRow) -> dict[str, JsonValue]:
    return {
        "phase": row.phase,
        "method": row.method,
        "probability": row.probability,
        "interval_lower": row.interval_lower,
        "interval_upper": row.interval_upper,
        "weights": _json_value(row.weights),
        "diagnostics": _json_value(row.diagnostics),
    }


def _recommendation_row_payload(row: RecommendationRow) -> dict[str, JsonValue]:
    return {
        "action": row.action,
        "executable_price": row.executable_price,
        "expected_edge": row.expected_edge,
        "conservative_edge": row.conservative_edge,
        "diagnostics": _json_value(row.diagnostics),
    }


def _evaluation_row_payload(row: EvaluationRow) -> dict[str, JsonValue]:
    return {
        "phase": row.phase,
        "brier_score": row.brier_score,
        "log_loss": row.log_loss,
        "calibration_bucket": row.calibration_bucket,
        "payload": _json_value(row.payload),
    }


def _config_snapshot_row_payload(row: ConfigSnapshotRow) -> dict[str, JsonValue]:
    return {
        "hash": row.hash,
        "payload": _json_value(row.payload),
        "created_at": _iso_or_none(row.created_at),
    }


def _iso_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _json_value(value: object) -> JsonValue:
    return cast(JsonValue, value)


def _json_object(value: object) -> dict[str, object]:
    return cast(dict[str, object], value)


def _json_diagnostics(value: object) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], value)
