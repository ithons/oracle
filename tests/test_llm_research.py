from __future__ import annotations

import re
from collections.abc import Mapping
from pathlib import Path
from typing import TypeVar, cast

from pydantic import BaseModel

from oracle.core.types import JsonValue
from oracle.evidence.schemas import EvidenceStance
from oracle.llm.prompts import PromptRegistry
from oracle.persistence.blob_store import BlobStore
from oracle.research.drafts import (
    EvidenceClaimDraft,
    EvidenceGraphDraft,
    ResearchPlanDraft,
    ResearchTaskDraft,
)
from oracle.research.llm import StructuredLLMResearchEngine
from oracle.research.schemas import ResearchTaskStatus, SourcePriority
from oracle.research.source_cache import SourceCache
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.venue.kalshi.schemas import ForecastQuestion
from tests.support.research_tool import SyntheticResearchTool

T = TypeVar("T", bound=BaseModel)


async def test_structured_llm_research_engine_plans_extracts_and_tracks_tools(
    tmp_path: Path,
) -> None:
    client = FakeResearchLLMClient()
    tool_spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    engine = StructuredLLMResearchEngine(
        client=client,
        prompts=PromptRegistry.from_dir(Path("prompts")),
        source_cache=SourceCache(BlobStore(tmp_path / "source-blobs")),
        tool_executor=ToolExecutor(
            registry=ToolRegistry((tool_spec,)),
            tools=(SyntheticResearchTool(tool_spec),),
            cache=LocalToolCache(
                root=tmp_path / "tool-cache",
                blob_store=BlobStore(tmp_path / "tool-blobs"),
            ),
        ),
    )
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )

    plan = await engine.plan(question)
    graph = await engine.gather(plan)

    assert plan.tasks[0].task_id
    assert plan.tasks[0].dedup_key == "KXABC-26DEC31-T1:current_state"
    assert plan.tasks[0].tool_domains == ("web", "news")
    assert graph.claims[0].text == "The cached source contains direct current evidence."
    assert graph.claims[0].stance is EvidenceStance.SUPPORTS
    assert graph.claims[0].excerpt_verified
    assert graph.sources
    assert graph.research_coverage is not None
    assert not graph.research_coverage.degraded
    assert graph.research_coverage.tasks[0].status is ResearchTaskStatus.COMPLETED
    assert not graph.research_coverage.tasks[0].bootstrap_used
    assert len(engine.tool_results) == 1
    assert [call.prompt_name for call in client.calls] == [
        "research_plan",
        "evidence_extract",
    ]


class FakeResearchLLMClient:
    def __init__(self) -> None:
        self.calls: list[FakeCall] = []

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        self.calls.append(
            FakeCall(
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                messages=messages,
                metadata=dict(metadata),
            )
        )
        if response_model is ResearchPlanDraft:
            return cast(
                T,
                ResearchPlanDraft(
                    tasks=(
                        ResearchTaskDraft(
                            key="current_state",
                            question="Find direct current evidence.",
                            priority=SourcePriority.PRIMARY,
                            tool_domains=("web",),
                        ),
                    ),
                    notes=("Prioritize fresh primary evidence.",),
                ),
            )
        if response_model is EvidenceGraphDraft:
            source_id, fetch_id = _first_source_and_fetch(messages[0])
            return cast(
                T,
                EvidenceGraphDraft(
                    claims=(
                        EvidenceClaimDraft(
                            text="The cached source contains direct current evidence.",
                            source_id=source_id,
                            fetch_id=fetch_id,
                            supporting_excerpt=(
                                "Synthetic test evidence only; no live source was queried:"
                            ),
                            stance=EvidenceStance.SUPPORTS,
                            confidence=0.74,
                            credibility=0.66,
                            recency=0.8,
                            importance=0.9,
                            supports=("task_1",),
                        ),
                    )
                ),
            )
        raise AssertionError(f"unexpected response model: {response_model}")


class FakeCall(BaseModel):
    prompt_name: str
    prompt_version: str
    messages: tuple[str, ...]
    metadata: dict[str, JsonValue]


def _first_source_and_fetch(prompt: str) -> tuple[str, str]:
    source_match = re.search(r'"source_id":"([^"]+)"', prompt)
    fetch_match = re.search(r'"fetch_id":"([^"]+)"', prompt)
    if source_match is None or fetch_match is None:
        raise AssertionError("prompt did not include source and fetch identifiers")
    return source_match.group(1), fetch_match.group(1)


def test_an_over_long_supporting_excerpt_is_clipped_instead_of_failing_the_run() -> None:
    from oracle.research.drafts import MAX_SUPPORTING_EXCERPT_CHARS, EvidenceClaimDraft

    long_excerpt = ("word " * 200).strip()
    claim = EvidenceClaimDraft.model_validate(
        {
            "text": "claim",
            "source_id": "s",
            "fetch_id": "f",
            "supporting_excerpt": long_excerpt,
            "stance": "supports",
            "confidence": 0.5,
            "credibility": 0.5,
            "recency": 0.5,
            "importance": 0.5,
        }
    )

    assert len(claim.supporting_excerpt) <= MAX_SUPPORTING_EXCERPT_CHARS
    assert long_excerpt.startswith(claim.supporting_excerpt)
    assert not claim.supporting_excerpt.endswith(" ")
