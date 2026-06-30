from __future__ import annotations

from pathlib import Path

import pytest

from oracle.core.types import ForecastPhase
from oracle.orchestration.local import DeterministicResearchEngine
from oracle.persistence.blob_store import BlobStore
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.research.source_cache import SourceCache, SourceDocument
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolPermissionError, ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


def test_tool_registry_loads_config_and_enforces_visibility() -> None:
    registry = ToolRegistry.from_toml(Path("config/tools.toml"))

    web_search = registry.get("web_search")
    price_tool = registry.get("kalshi_market_prices")

    assert web_search.is_allowed(ForecastPhase.BLIND)
    assert not price_tool.is_allowed(ForecastPhase.BLIND)
    assert price_tool.is_allowed(ForecastPhase.MARKET_AWARE)
    assert registry.allowed_for_domains(("web",), ForecastPhase.BLIND)[0].tool_id == "web_search"


async def test_tool_executor_caches_successful_results(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    tool = FakeTool(spec)
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(tool,),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )
    request = ToolRequest(
        request_id="request_1",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="What evidence matters?",
        task_id="task_1",
        dedup_key="dedup_1",
    )

    first = await executor.execute(request)
    second = await executor.execute(request)

    assert tool.calls == 1
    assert not first.cached
    assert second.cached
    assert first.cache_key == second.cache_key
    assert first.artifact_hash == second.artifact_hash
    assert second.payload.documents[0].content == "tool result 1: What evidence matters?"


async def test_tool_executor_rejects_blind_price_tool(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="kalshi_market_prices",
        domain="market",
        blind_allowed=False,
        market_visible_allowed=True,
        cache_ttl_seconds=15,
        price_bearing=True,
    )
    tool = FakeTool(spec)
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(tool,),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )

    with pytest.raises(ToolPermissionError):
        await executor.execute(
            ToolRequest(
                request_id="request_1",
                tool_id="kalshi_market_prices",
                phase=ForecastPhase.BLIND,
                query="Show market prices.",
            )
        )
    assert tool.calls == 0


async def test_research_engine_uses_tool_executor_cache(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(BootstrapResearchTool(spec),),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "tool-blobs"),
        ),
    )
    engine = DeterministicResearchEngine(
        source_cache=SourceCache(BlobStore(tmp_path / "source-blobs")),
        tool_executor=executor,
    )
    plan = ResearchPlan(
        market_ticker="KXABC-26DEC31-T1",
        tasks=(
            ResearchTask(
                task_id="task_1",
                question="Find current evidence.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("web",),
                dedup_key="KXABC-26DEC31-T1:current",
            ),
        ),
    )

    first = await engine.gather(plan)
    second = await engine.gather(plan)

    assert first.claims[0].text == (
        "Research task pending live tool integration: Find current evidence."
    )
    assert first.fetches[0].metadata["tool_cache_hit"] is False
    assert second.fetches[0].metadata["tool_cache_hit"] is True
    assert (
        first.fetches[0].metadata["tool_cache_key"]
        == second.fetches[0].metadata["tool_cache_key"]
    )


class FakeTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec
        self.calls = 0

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        self.calls += 1
        return ToolResultPayload(
            documents=(
                SourceDocument(
                    uri=f"local://fake/{request.request_id}",
                    content=f"tool result {self.calls}: {request.query}",
                    publisher="test",
                    credibility=0.7,
                    metadata={
                        "task_id": request.task_id,
                        "dedup_key": request.dedup_key,
                    },
                ),
            ),
            raw_output={"calls": self.calls},
        )
