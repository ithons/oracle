from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TypeVar, cast

import pytest
from pydantic import BaseModel

from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RecommendationAction
from oracle.evidence.schemas import (
    ClaimProvenanceIssue,
    EvidenceClaim,
    EvidenceGraph,
    EvidenceStance,
    ResearchCoverage,
    ResearchTaskCoverage,
    ResearchTaskStatus,
    Source,
)
from oracle.forecasting.schemas import ForecastEstimate
from oracle.llm.prompts import PromptRegistry
from oracle.orchestration.local import StaticMarketClient
from oracle.orchestration.workflow import (
    OracleWorkflow,
    ResearchQualityGateError,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import EdgeAuditRejectionReason, MarketReveal
from oracle.research.drafts import EvidenceClaimDraft, EvidenceGraphDraft
from oracle.research.extraction import DeterministicEvidenceExtractor
from oracle.research.llm import StructuredLLMEvidenceExtractor
from oracle.research.quality import (
    ResearchQualityIssueCode,
    ResearchQualityReport,
    ResearchQualityStatus,
    evaluate_research_quality,
)
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.research.source_cache import SourceCache, SourceDocument
from oracle.research.verification import excerpt_appears_in, verify_supporting_excerpt
from oracle.venue.kalshi.schemas import ForecastQuestion, KalshiMarket, MarketStatus
from tests.support.fakes import DeterministicForecastingEngine

T = TypeVar("T", bound=BaseModel)


def test_quality_passes_complete_verified_multi_publisher_research(tmp_path: Path) -> None:
    plan = _plan(task_count=2)
    graph = _live_graph(tmp_path, plan=plan, publisher_count=2)

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is ResearchQualityStatus.PASS
    assert report.issues == ()
    assert report.metrics.verified_claim_count == 2
    assert report.metrics.independent_publisher_count == 2


def test_excerpt_verification_normalizes_unicode_case_and_whitespace(tmp_path: Path) -> None:
    cached = SourceCache(BlobStore(tmp_path)).put(
        SourceDocument(
            uri="https://example.com/report",
            content="The Cafe\u0301   Is\nOpen.",
        )
    )

    verification = verify_supporting_excerpt(
        source_id=cached.source.source_id,
        fetch_id=cached.fetch.fetch_id,
        supporting_excerpt="the caf\u00e9 is open.",
        documents=(cached,),
    )

    assert verification.verified


@pytest.mark.asyncio
async def test_llm_hallucinated_excerpt_is_retained_but_unverified(tmp_path: Path) -> None:
    plan = _plan()
    cached = SourceCache(BlobStore(tmp_path)).put(
        SourceDocument(
            uri="https://publisher.example/report",
            publisher="Publisher",
            content="The official report records the current state.",
            published_at=datetime(2026, 7, 30, tzinfo=UTC),
            metadata={"task_id": plan.tasks[0].task_id},
        )
    )
    draft = EvidenceGraphDraft(
        claims=(
            EvidenceClaimDraft(
                text="The event is complete.",
                source_id=cached.source.source_id,
                fetch_id=cached.fetch.fetch_id,
                supporting_excerpt="This sentence does not exist in the source.",
                stance=EvidenceStance.SUPPORTS,
                confidence=0.8,
                credibility=0.8,
                recency=0.8,
                importance=0.8,
            ),
        )
    )

    graph = await StructuredLLMEvidenceExtractor(
        client=_DraftClient(draft),
        prompts=PromptRegistry.from_dir(Path("prompts")),
    ).extract(plan=plan, documents=(cached,), coverage=_complete_coverage(plan))

    assert graph.claims[0].supporting_excerpt == draft.claims[0].supporting_excerpt
    assert not graph.claims[0].excerpt_verified
    report = evaluate_research_quality(plan=plan, evidence=graph)
    assert report.status is ResearchQualityStatus.FAIL
    assert ResearchQualityIssueCode.EXCERPT_UNVERIFIED in _issue_codes(report)


@pytest.mark.parametrize(
    ("provenance_issue", "expected_code"),
    [
        (ClaimProvenanceIssue.MISSING_FETCH, ResearchQualityIssueCode.CLAIM_FETCH_MISSING),
        (ClaimProvenanceIssue.UNKNOWN_FETCH, ResearchQualityIssueCode.CLAIM_FETCH_UNKNOWN),
    ],
)
def test_missing_or_unknown_fetch_provenance_fails_quality(
    provenance_issue: ClaimProvenanceIssue,
    expected_code: ResearchQualityIssueCode,
) -> None:
    plan = _plan()
    source = Source(source_id="source-1", uri="https://publisher.example/report")
    graph = EvidenceGraph(
        sources=(source,),
        claims=(
            EvidenceClaim(
                claim_id="claim-1",
                text="Claim text.",
                source_id=source.source_id,
                supporting_excerpt="Claim text.",
                excerpt_verified=False,
                provenance_issue=provenance_issue,
                stance=EvidenceStance.BACKGROUND,
                confidence=0.7,
                credibility=0.7,
                recency=0.7,
                importance=0.7,
                extracted_at=utc_now(),
            ),
        ),
        research_coverage=_complete_coverage(plan),
    )

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is ResearchQualityStatus.FAIL
    assert expected_code in _issue_codes(report)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "execution_mode",
    (RunExecutionMode.LIVE, RunExecutionMode.EXPERIMENT),
)
async def test_paid_quality_failure_stops_before_forecasting(
    execution_mode: RunExecutionMode,
) -> None:
    plan = _plan()
    graph = EvidenceGraph(
        research_coverage=ResearchCoverage(
            tasks=(
                ResearchTaskCoverage(
                    task_id=plan.tasks[0].task_id,
                    status=ResearchTaskStatus.FAILED,
                    document_count=0,
                    errors=("no fetched evidence",),
                ),
            ),
            degraded=True,
        )
    )
    forecasting = _CountingForecastingEngine()
    workflow = OracleWorkflow(
        market_client=StaticMarketClient(_market()),
        research_engine=_StaticResearchEngine(plan, graph),
        forecasting_engine=forecasting,
        execution_mode=execution_mode,
    )

    with pytest.raises(ResearchQualityGateError):
        await workflow.run(_market().ticker)

    assert forecasting.blind_call_count == 0
    assert workflow.checkpoint.research_quality is not None
    assert workflow.checkpoint.research_quality.status is ResearchQualityStatus.FAIL
    assert workflow.checkpoint.blind_forecasts is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "execution_mode",
    (RunExecutionMode.LIVE, RunExecutionMode.EXPERIMENT),
)
async def test_paid_degraded_quality_forces_no_edge_but_keeps_shadow_action(
    tmp_path: Path,
    execution_mode: RunExecutionMode,
) -> None:
    plan = _plan()
    graph = _live_graph(tmp_path, plan=plan, publisher_count=1)

    result = await OracleWorkflow(
        market_client=_ExecutableMarketClient(_market()),
        research_engine=_StaticResearchEngine(plan, graph),
        forecasting_engine=DeterministicForecastingEngine(),
        execution_mode=execution_mode,
    ).run(_market().ticker)

    assert result.research_quality.status is ResearchQualityStatus.DEGRADED
    assert result.recommendation.action is RecommendationAction.NO_EDGE
    assert result.recommendation.executable_price is None
    audit = cast(dict[str, object], result.recommendation.diagnostics["edge_audit"])
    assert audit["primary_rejection_reason"] == EdgeAuditRejectionReason.DATA_QUALITY_BLOCKED
    counterfactual = cast(
        dict[str, object], result.recommendation.diagnostics["counterfactual_production"]
    )
    assert counterfactual["action"] == RecommendationAction.BUY_YES.value
    shadows = cast(list[dict[str, object]], result.recommendation.diagnostics["shadow_policies"])
    assert shadows[0]["action"] == RecommendationAction.BUY_YES.value


def test_search_excerpt_cannot_cover_a_primary_live_task(tmp_path: Path) -> None:
    plan = _plan()
    graph = _live_graph(
        tmp_path,
        plan=plan,
        publisher_count=1,
        extra_metadata={"retrieval_kind": "search_excerpt"},
    )

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is ResearchQualityStatus.FAIL
    assert ResearchQualityIssueCode.PRIMARY_TASK_EVIDENCE_MISSING in _issue_codes(report)
    assert report.metrics.eligible_claim_count == 0


class _DraftClient:
    def __init__(self, draft: EvidenceGraphDraft) -> None:
        self._draft = draft

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        del prompt_name, prompt_version, messages, metadata
        assert response_model is EvidenceGraphDraft
        return cast(T, self._draft)


class _StaticResearchEngine:
    def __init__(self, plan: ResearchPlan, graph: EvidenceGraph) -> None:
        self._plan = plan
        self._graph = graph

    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        del question
        return self._plan

    async def gather(self, plan: ResearchPlan) -> EvidenceGraph:
        assert plan == self._plan
        return self._graph


class _CountingForecastingEngine(DeterministicForecastingEngine):
    def __init__(self) -> None:
        super().__init__()
        self.blind_call_count = 0

    async def blind_forecasts(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
    ) -> tuple[ForecastEstimate, ...]:
        self.blind_call_count += 1
        return await super().blind_forecasts(question, evidence)


class _ExecutableMarketClient(StaticMarketClient):
    async def reveal_market(self, ticker: str) -> MarketReveal:
        self.events.append("reveal_market")
        now = utc_now()
        return MarketReveal(
            market_ticker=ticker,
            revealed_at=now,
            quoted_at=now,
            market_status=MarketStatus.ACTIVE,
            yes_bid=0.09,
            yes_ask=0.1,
            no_bid=0.89,
            no_ask=0.9,
            yes_ask_quantity=100.0,
            no_ask_quantity=100.0,
        )


def _plan(*, task_count: int = 1) -> ResearchPlan:
    tasks = tuple(
        ResearchTask(
            task_id=f"task-{index}",
            question=f"Find direct evidence for task {index}.",
            priority=SourcePriority.PRIMARY if index == 0 else SourcePriority.SECONDARY,
            tool_domains=("web",),
            freshness_required=True,
            dedup_key=f"market:task-{index}",
        )
        for index in range(task_count)
    )
    return ResearchPlan(market_ticker=_market().ticker, tasks=tasks)


def _complete_coverage(plan: ResearchPlan) -> ResearchCoverage:
    return ResearchCoverage(
        tasks=tuple(
            ResearchTaskCoverage(
                task_id=task.task_id,
                status=ResearchTaskStatus.COMPLETED,
                attempted_tool_ids=("web_fetch",),
                successful_tool_ids=("web_fetch",),
                document_count=1,
            )
            for task in plan.tasks
        ),
        degraded=False,
    )


def _live_graph(
    tmp_path: Path,
    *,
    plan: ResearchPlan,
    publisher_count: int,
    extra_metadata: dict[str, JsonValue] | None = None,
) -> EvidenceGraph:
    documents = tuple(
        SourceDocument(
            uri=f"https://publisher-{index % publisher_count}.example/report-{index}",
            publisher=f"Publisher {index % publisher_count}",
            content=f"Official report {index} records the current event state.",
            published_at=datetime(2026, 7, 30, tzinfo=UTC),
            metadata={"task_id": task.task_id, **(extra_metadata or {})},
        )
        for index, task in enumerate(plan.tasks)
    )
    cached = SourceCache(BlobStore(tmp_path)).put_many(documents)
    return DeterministicEvidenceExtractor().extract(
        plan=plan,
        documents=cached,
        coverage=_complete_coverage(plan),
    )


def _market() -> KalshiMarket:
    return KalshiMarket(
        ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        rules_primary="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
        status=MarketStatus.ACTIVE,
    )


def _issue_codes(report: ResearchQualityReport) -> set[ResearchQualityIssueCode]:
    return {issue.code for issue in report.issues}


def test_excerpt_verification_tolerates_markdown_link_and_emphasis_syntax(
    tmp_path: Path,
) -> None:
    cached = SourceCache(BlobStore(tmp_path)).put(
        SourceDocument(
            uri="https://example.com/report",
            content=(
                "The [House](https://house.gov/vote) passed the **bill** on Friday.\n\n"
                "| Vote | 218 |"
            ),
        )
    )

    def verified(excerpt: str) -> bool:
        return verify_supporting_excerpt(
            source_id=cached.source.source_id,
            fetch_id=cached.fetch.fetch_id,
            supporting_excerpt=excerpt,
            documents=(cached,),
        ).verified

    assert verified("The House passed the bill on Friday.")
    assert verified("Vote 218")
    assert not verified("The Senate passed the bill on Friday.")
    assert not verified("house.gov/vote passed")


@pytest.mark.parametrize(
    ("excerpt", "content"),
    (
        ("according to Reuters, the vote passed", "according to *Reuters*, the vote passed"),
        ("The vote was 52-48.", "The vote was **52-48**."),
        ("according to Reuters, the vote", "according to [Reuters](https://r.com/a), the vote"),
        ("according to Reuters, the vote", "according to **[Reuters](https://r.com/a)**, the vote"),
        ("the `vote` passed (narrowly).", "the `vote` passed (_narrowly_)."),
        ("Powell's remarks", "Powell\u2019s remarks"),
        ("\u201cno change\u201d \u2013 he said", '"no change" - he said'),
        ("| Vote | 218 |", "| Vote | 218 |"),
    ),
)
def test_excerpt_matches_when_markdown_touches_punctuation(excerpt: str, content: str) -> None:
    assert excerpt_appears_in(excerpt, content)


@pytest.mark.parametrize(
    ("excerpt", "content"),
    (
        ("according to AP, the vote passed", "according to *Reuters*, the vote passed"),
        ("The vote was 52-47.", "The vote was **52-48**."),
        ("Powell's remarks", "Yellen\u2019s remarks"),
        ("according to Reuters", "according to [AP](https://reuters.com/a)"),
    ),
)
def test_excerpt_with_altered_words_still_fails(excerpt: str, content: str) -> None:
    assert not excerpt_appears_in(excerpt, content)


def test_single_unverified_excerpt_among_verified_claims_degrades(tmp_path: Path) -> None:
    plan = _plan(task_count=4)
    graph = _with_unverified_claims(
        _live_graph(tmp_path, plan=plan, publisher_count=2),
        count=1,
    )

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is ResearchQualityStatus.DEGRADED
    unverified = [
        issue
        for issue in report.issues
        if issue.code is ResearchQualityIssueCode.EXCERPT_UNVERIFIED
    ]
    assert [issue.severity for issue in unverified] == [ResearchQualityStatus.DEGRADED]


@pytest.mark.parametrize(("task_count", "unverified_count"), [(4, 2), (3, 1), (8, 4)])
def test_systematically_unverified_excerpts_fail(
    tmp_path: Path,
    task_count: int,
    unverified_count: int,
) -> None:
    plan = _plan(task_count=task_count)
    graph = _with_unverified_claims(
        _live_graph(tmp_path, plan=plan, publisher_count=2),
        count=unverified_count,
    )

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is ResearchQualityStatus.FAIL
    assert {
        issue.severity
        for issue in report.issues
        if issue.code is ResearchQualityIssueCode.EXCERPT_UNVERIFIED
    } == {ResearchQualityStatus.FAIL}


def _with_unverified_claims(graph: EvidenceGraph, *, count: int) -> EvidenceGraph:
    unverified = tuple(
        claim.model_copy(
            update={
                "claim_id": f"{claim.claim_id}-unverified",
                "supporting_excerpt": "A sentence the source never contained.",
                "excerpt_verified": False,
            }
        )
        for claim in graph.claims[:count]
    )
    return graph.model_copy(update={"claims": (*graph.claims, *unverified)})


@pytest.mark.parametrize(
    ("hosts", "expected_publishers"),
    [
        (("www.cnn.com", "edition.cnn.com", "cnn.com"), 1),
        (("news.bbc.co.uk", "www.bbc.co.uk"), 1),
        (("appropriations.house.gov", "congress.gov"), 2),
        (("www.bbc.co.uk", "www.abc.net.au"), 2),
    ],
)
def test_publisher_diversity_counts_registrable_domains(
    tmp_path: Path,
    hosts: tuple[str, ...],
    expected_publishers: int,
) -> None:
    plan = _plan(task_count=len(hosts))
    documents = tuple(
        SourceDocument(
            uri=f"https://{host}/report-{index}",
            publisher=host,
            content=f"Official report {index} records the current event state.",
            published_at=datetime(2026, 7, 30, tzinfo=UTC),
            metadata={"task_id": task.task_id},
        )
        for index, (host, task) in enumerate(zip(hosts, plan.tasks, strict=True))
    )
    graph = DeterministicEvidenceExtractor().extract(
        plan=plan,
        documents=SourceCache(BlobStore(tmp_path)).put_many(documents),
        coverage=_complete_coverage(plan),
    )

    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.metrics.independent_publisher_count == expected_publishers
    assert (ResearchQualityIssueCode.INSUFFICIENT_PUBLISHER_DIVERSITY in _issue_codes(report)) is (
        expected_publishers < 2
    )
