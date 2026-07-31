from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from oracle.core.types import ForecastPhase, VisibilityPhase
from oracle.market.kalshi_client import KalshiClient
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.orchestration.local import DeterministicResearchEngine
from oracle.persistence.blob_store import BlobStore
from oracle.research.gathering import ResearchDocumentGatherer, ResearchGatheringError
from oracle.research.schemas import (
    ResearchPlan,
    ResearchTask,
    ResearchTaskStatus,
    SourcePriority,
)
from oracle.research.source_cache import SourceCache, SourceDocument
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache, ToolCacheIntegrityError
from oracle.tools.executor import ToolExecutor
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolPermissionError, ToolRegistry, ToolSpec
from oracle.tools.schemas import (
    ToolCacheEntry,
    ToolCostCeilingError,
    ToolRequest,
    ToolResultPayload,
)
from oracle.tools.web import FirecrawlScrapeTool, FirecrawlSearchTool, WebToolError


def test_tool_registry_loads_config_and_enforces_visibility() -> None:
    registry = ToolRegistry.from_toml(Path("config/tools.toml"))

    web_search = registry.get("web_search")
    price_tool = registry.get("kalshi_market_prices")

    assert web_search.is_allowed(ForecastPhase.BLIND)
    assert not price_tool.is_allowed(ForecastPhase.BLIND)
    assert price_tool.is_allowed(ForecastPhase.MARKET_AWARE)
    assert [
        spec.tool_id
        for spec in registry.allowed_for_domains(("web",), ForecastPhase.BLIND)
    ] == ["web_search"]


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


async def test_cache_write_failure_preserves_safe_firecrawl_spend(tmp_path: Path) -> None:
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
        tools=(FirecrawlPayloadTool(spec),),
        cache=FailingLocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )

    result = await executor.execute(
        ToolRequest(
            request_id="cache-write-failure",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="current evidence",
        )
    )

    assert not result.succeeded
    assert result.error == "ToolCacheWriteError: tool result could not be durably cached"
    assert result.payload.raw_output == {
        "provider": "firecrawl",
        "operation": "search",
        "credits_used": 2,
        "estimated_credits": 2,
        "credit_cost_kind": "reported",
        "error": "ToolCacheWriteError: tool result could not be durably cached",
        "tool_id": "web_search",
    }
    assert "test-secret" not in result.payload.model_dump_json()
    assert_price_blind(result.payload)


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


async def test_tool_executor_records_failed_tool_results(tmp_path: Path) -> None:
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
        tools=(FailingTool(spec),),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )

    result = await executor.execute(
        ToolRequest(
            request_id="request_1",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="current evidence",
        )
    )

    assert not result.succeeded
    assert not result.cached
    assert result.artifact_hash is None
    assert result.payload.documents == ()
    assert result.error == "RuntimeError: tool execution failed"
    assert result.payload.raw_output["error"] == "RuntimeError: tool execution failed"


async def test_tool_executor_redacts_price_bearing_failure_details(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(PriceLeakingFailureTool(spec),),
    )

    result = await executor.execute(
        ToolRequest(
            request_id="request_failure_leak",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="current evidence",
        )
    )

    assert result.error == "ValueError: tool execution failed"
    assert "test-secret" not in result.payload.model_dump_json()
    assert_price_blind(result.payload)


async def test_tool_cache_rejects_a_substituted_index_entry(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    cache_root = tmp_path / "tool-cache"
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(FakeTool(spec),),
        cache=LocalToolCache(
            root=cache_root,
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )
    first_request = ToolRequest(
        request_id="request_a",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="evidence A",
    )
    second_request = first_request.model_copy(
        update={"request_id": "request_b", "query": "evidence B"}
    )
    first = await executor.execute(first_request)
    second = await executor.execute(second_request)
    (cache_root / f"{first.cache_key}.json").write_bytes(
        (cache_root / f"{second.cache_key}.json").read_bytes()
    )

    with pytest.raises(ToolCacheIntegrityError, match="stored integrity"):
        await executor.execute(first_request)


async def test_tool_executor_rejects_semantic_price_leaks_from_generic_tools(
    tmp_path: Path,
) -> None:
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
        tools=(SemanticPriceLeakTool(spec),),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )

    with pytest.raises(PriceLeakageError, match="price-bearing fields or text"):
        await executor.execute(
            ToolRequest(
                request_id="request_1",
                tool_id="web_search",
                phase=ForecastPhase.BLIND,
                query="Find current evidence",
            )
        )


async def test_tool_executor_rechecks_blind_cache_hits_for_price_leaks(
    tmp_path: Path,
) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    cache = LocalToolCache(
        root=tmp_path / "tool-cache",
        blob_store=BlobStore(tmp_path / "blobs"),
    )
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(FakeTool(spec),),
        cache=cache,
    )
    request = ToolRequest(
        request_id="request_1",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="Find current evidence",
    )
    first = await executor.execute(request)
    cache.put(
        key=first.cache_key,
        namespace=spec.tool_id,
        visibility=VisibilityPhase.BLIND,
        payload=ToolResultPayload(raw_output={"body": '{"yes_bid": 63}'}),
        ttl_seconds=300,
    )

    with pytest.raises(PriceLeakageError, match="price-bearing fields or text"):
        await executor.execute(request)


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
        "Synthetic smoke-test evidence only; no live source was queried: Find current evidence."
    )
    assert first.fetches[0].metadata["tool_cache_hit"] is False
    assert second.fetches[0].metadata["tool_cache_hit"] is True
    assert (
        first.fetches[0].metadata["tool_cache_key"]
        == second.fetches[0].metadata["tool_cache_key"]
    )
    assert first.fetches[0].fetched_at == second.fetches[0].fetched_at


async def test_research_gatherer_reports_per_task_partial_coverage(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((spec,)),
            tools=(FakeTool(spec),),
            cache=LocalToolCache(
                root=tmp_path / "tool-cache",
                blob_store=BlobStore(tmp_path / "tool-blobs"),
            ),
        ),
        allow_bootstrap_fallback=False,
    )
    plan = ResearchPlan(
        market_ticker="KXABC-26DEC31-T1",
        tasks=(
            ResearchTask(
                task_id="covered",
                question="Find current evidence.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("web",),
                dedup_key="KXABC-26DEC31-T1:covered",
            ),
            ResearchTask(
                task_id="missing",
                question="Find unavailable records.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("unregistered-domain",),
                dedup_key="KXABC-26DEC31-T1:missing",
            ),
        ),
    )

    documents = await gatherer.gather_documents(plan)

    assert len(documents) == 1
    assert gatherer.coverage.degraded
    assert [task.status for task in gatherer.coverage.tasks] == [
        ResearchTaskStatus.COMPLETED,
        ResearchTaskStatus.FAILED,
    ]
    assert gatherer.coverage.tasks[1].errors == (
        "no registered blind-safe tools matched this task",
    )


async def test_research_gatherer_rejects_empty_live_research_without_bootstrap(
    tmp_path: Path,
) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((spec,)),
            tools=(EmptyTool(spec),),
            cache=LocalToolCache(
                root=tmp_path / "tool-cache",
                blob_store=BlobStore(tmp_path / "tool-blobs"),
            ),
        ),
        allow_bootstrap_fallback=False,
    )
    plan = ResearchPlan(
        market_ticker="KXABC-26DEC31-T1",
        tasks=(
            ResearchTask(
                task_id="task_1",
                question="Find live evidence.",
                priority=SourcePriority.PRIMARY,
                tool_domains=("web",),
                dedup_key="KXABC-26DEC31-T1:current",
            ),
        ),
    )

    with pytest.raises(ResearchGatheringError, match="no source documents"):
        await gatherer.gather_documents(plan)


async def test_firecrawl_scrape_tool_requires_targeted_url_and_whitelists_metadata() -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://firecrawl.test/v2/scrape"
        assert request.headers["authorization"] == "Bearer test-key"
        assert json.loads(request.content) == {
            "url": "https://example.test/report",
            "formats": ["markdown"],
            "onlyMainContent": True,
            "maxAge": 86_400_000,
            "timeout": 15_000,
            "removeBase64Images": True,
            "blockAds": True,
            "proxy": "basic",
            "parsers": [],
            "storeInCache": True,
        }
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": "# Result\n\nEvidence text.",
                    "metadata": {
                        "title": "Official Report",
                        "url": "https://example.test/report",
                        "statusCode": 200,
                        "contentType": "text/html",
                        "numPages": 25,
                        "product": {"price": {"amount": 99}},
                    },
                    "warning": None,
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            endpoint="https://firecrawl.test/v2/scrape",
            client=client,
        )
        result = await tool.run(
            ToolRequest(
                request_id="fetch_1",
                tool_id="web_fetch",
                phase=ForecastPhase.BLIND,
                query="Fetch official report",
                parameters={"url": "https://example.test/report"},
            )
        )
        with pytest.raises(WebToolError, match="explicit URL"):
            await tool.run(
                ToolRequest(
                    request_id="fetch_2",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query="Fetch official report",
                )
            )

    document = result.documents[0]
    assert document.uri == "https://example.test/report"
    assert document.title == "Official Report"
    assert document.publisher == "example.test"
    assert "Result" in document.content
    assert document.metadata["retrieval_kind"] == "page_content"
    assert document.metadata["provider_num_pages"] == 25
    assert "product" not in document.metadata
    assert result.raw_output["credits_used"] is None
    assert result.raw_output["estimated_credits"] == 1
    assert result.raw_output["credit_cost_kind"] == "estimate"


@pytest.mark.parametrize(
    ("response_credits", "data_credits", "error_type", "message"),
    (
        (2, None, ToolCostCeilingError, "2 > 1"),
        (1, 0, WebToolError, "conflicting creditsUsed"),
        ("1", None, WebToolError, "nonnegative integer"),
    ),
)
async def test_firecrawl_scrape_fails_closed_on_invalid_reported_cost(
    response_credits: object,
    data_credits: object,
    error_type: type[Exception],
    message: str,
) -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    data: dict[str, object] = {
        "markdown": "Evidence text.",
        "metadata": {"url": "https://example.test/report"},
    }
    if data_credits is not None:
        data["creditsUsed"] = data_credits
    response: dict[str, object] = {"success": True, "data": data}
    if response_credits is not None:
        response["creditsUsed"] = response_credits

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = FirecrawlScrapeTool(spec, api_key="test-key", client=client)
        with pytest.raises(error_type, match=message):
            await tool.run(
                ToolRequest(
                    request_id="fetch_cost",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query="Fetch evidence",
                    parameters={"url": "https://example.test/report"},
                )
            )


async def test_firecrawl_search_tool_maps_price_blind_results_and_costs() -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://firecrawl.test/v2/search"
        assert request.headers["authorization"] == "Bearer test-key"
        assert json.loads(request.content) == {
            "query": "current evidence",
            "limit": 4,
            "sources": ["web"],
            "country": "US",
            "highlights": True,
            "ignoreInvalidURLs": True,
            "excludeDomains": [
                "kalshi.com",
                "manifold.markets",
                "polymarket.com",
                "predictit.org",
            ],
            "timeout": 15_000,
        }
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "web": [
                        {
                            "url": "https://example.test/source",
                            "title": "Source",
                            "description": "Evidence snippet.",
                            "position": 1,
                            "metadata": {
                                "statusCode": 200,
                                "product": {"price": {"amount": 99}},
                            },
                        },
                        {
                            "url": "https://example.test/leak",
                            "title": "Leaked quote",
                            "description": "Kalshi market price is 63 cents.",
                        },
                        {
                            "url": "https://polymarket.com/event/example",
                            "title": "Blocked market",
                            "description": "Market discussion.",
                        },
                        {"title": "Missing URL", "description": "No source."},
                    ]
                },
                "warning": "One provider was unavailable.",
                "id": "search-job-1",
                "creditsUsed": 2,
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await FirecrawlSearchTool(
            spec,
            api_key="test-key",
            endpoint="https://firecrawl.test/v2/search",
            client=client,
        ).run(
            ToolRequest(
                request_id="search_1",
                tool_id="web_search",
                phase=ForecastPhase.BLIND,
                query="current evidence",
                parameters={"max_results": 4},
            )
        )

    assert len(result.documents) == 1
    assert result.documents[0].uri == "https://example.test/source"
    assert result.documents[0].content == "Evidence snippet."
    assert result.documents[0].metadata["rank"] == 1
    assert result.documents[0].metadata["search_id"] == "search-job-1"
    assert "raw_result" not in result.documents[0].metadata
    assert result.raw_output["credits_used"] == 2
    assert result.raw_output["price_rejected_result_count"] == 1
    assert result.raw_output["blocked_domain_result_count"] == 1
    assert result.raw_output["discarded_result_count"] == 1


async def test_firecrawl_search_tool_rejects_invalid_contracts() -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={"success": True, "data": {"web": []}, "creditsUsed": 2},
            )
        )
    ) as client:
        tool = FirecrawlSearchTool(spec, api_key="test-key", client=client)
        with pytest.raises(WebToolError, match="search id"):
            await tool.run(
                ToolRequest(
                    request_id="search_invalid",
                    tool_id="web_search",
                    phase=ForecastPhase.BLIND,
                    query="current evidence",
                )
            )
        with pytest.raises(WebToolError, match="between 1 and 10"):
            await tool.run(
                ToolRequest(
                    request_id="search_limit",
                    tool_id="web_search",
                    phase=ForecastPhase.BLIND,
                    query="current evidence",
                    parameters={"max_results": 11},
                )
            )


@pytest.mark.parametrize("tool_id", ("web_search", "web_fetch"))
async def test_firecrawl_executor_preserves_reported_spend_after_rejection(
    tool_id: str,
) -> None:
    spec = ToolSpec(
        tool_id=tool_id,
        domain="general" if tool_id == "web_search" else "retrieval",
        aliases=("web",) if tool_id == "web_search" else ("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    if tool_id == "web_search":
        response = {
            "success": True,
            "data": {
                "web": [
                    {
                        "url": "https://example.test/source",
                        "description": "Kalshi market price is 63 cents. test-secret",
                    }
                ]
            },
            "id": "search-rejected",
            "creditsUsed": 2,
        }
    else:
        response = {
            "success": True,
            "creditsUsed": 1,
            "data": {
                "markdown": "Kalshi market price is 63 cents. test-secret",
                "metadata": {"url": "https://example.test/source"},
            },
        }

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = (
            FirecrawlSearchTool(spec, api_key="test-key", client=client)
            if tool_id == "web_search"
            else FirecrawlScrapeTool(spec, api_key="test-key", client=client)
        )
        result = await ToolExecutor(
            registry=ToolRegistry((spec,)),
            tools=(tool,),
        ).execute(
            ToolRequest(
                request_id=f"rejected-{tool_id}",
                tool_id=tool_id,
                phase=ForecastPhase.BLIND,
                query="current evidence",
                parameters=(
                    {"url": "https://example.test/source"}
                    if tool_id == "web_fetch"
                    else {}
                ),
            )
        )

    assert not result.succeeded
    assert result.payload.raw_output["credits_used"] == (2 if tool_id == "web_search" else 1)
    serialized = result.payload.model_dump_json()
    assert "63" not in serialized
    assert "test-secret" not in serialized
    assert_price_blind(result.payload)


async def test_firecrawl_search_stops_on_reported_credit_overage() -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    response = {
        "success": True,
        "data": {
            "web": [
                {
                    "url": "https://example.test/source",
                    "title": "Source",
                    "description": "Evidence.",
                }
            ]
        },
        "id": "search-overage",
        "creditsUsed": 99,
    }
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = FirecrawlSearchTool(spec, api_key="test-key", client=client)
        executor = ToolExecutor(registry=ToolRegistry((spec,)), tools=(tool,))
        with pytest.raises(ToolCostCeilingError, match="99 > 2") as raised:
            await executor.execute(
                ToolRequest(
                    request_id="search_overage",
                    tool_id="web_search",
                    phase=ForecastPhase.BLIND,
                    query="current evidence",
                )
            )

    failed_result = raised.value.execution_result
    assert failed_result is not None
    assert not failed_result.succeeded
    assert failed_result.payload.raw_output["credits_used"] == 99


async def test_firecrawl_scrape_rejects_blocked_final_url() -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={
                    "success": True,
                    "data": {
                        "markdown": "Redirected content.",
                        "metadata": {"url": "https://polymarket.com/event/example"},
                    },
                },
            )
        )
    ) as client:
        tool = FirecrawlScrapeTool(spec, api_key="test-key", client=client)
        with pytest.raises(WebToolError, match="prediction-market domains"):
            await tool.run(
                ToolRequest(
                    request_id="fetch_redirect",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query="Fetch evidence",
                    parameters={"url": "https://example.test/report"},
                )
            )


async def test_kalshi_metadata_tool_redacts_price_fields() -> None:
    spec = ToolSpec(
        tool_id="kalshi_market_metadata",
        domain="market",
        aliases=("kalshi",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/markets/KXABC-26DEC31-T1")
        return httpx.Response(
            200,
            json={
                "market": {
                    "ticker": "KXABC-26DEC31-T1",
                    "title": "Will the event happen?",
                    "rules_primary": "Resolves Yes if the event happens.",
                    "status": "active",
                    "close_time": "2099-12-31T00:00:00Z",
                    "yes_bid": 42,
                    "yes_ask": 44,
                    "volume": 1000,
                }
            },
        )

    tool = KalshiMarketMetadataTool(
        spec,
        client=KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        ),
    )

    result = await tool.run(
        ToolRequest(
            request_id="kalshi_1",
            tool_id="kalshi_market_metadata",
            phase=ForecastPhase.BLIND,
            query="KXABC-26DEC31-T1",
        )
    )

    document = result.documents[0]
    assert document.uri == "kalshi://markets/KXABC-26DEC31-T1"
    assert "yes_bid" not in document.content
    assert "volume" not in document.content
    assert "Will the event happen?" in document.content
    assert document.metadata["blind_safety_applied"] is True
    assert_price_blind(result)


async def test_kalshi_metadata_tool_rejects_resolved_market_truth() -> None:
    spec = ToolSpec(
        tool_id="kalshi_market_metadata",
        domain="market",
        aliases=("kalshi",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "market": {
                    "ticker": "KXABC-26DEC31-T1",
                    "title": "Will the event happen?",
                    "status": "finalized",
                    "result": "yes",
                    "settlement_value_dollars": "1.0000",
                }
            },
        )

    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(
            KalshiMarketMetadataTool(
                spec,
                client=KalshiClient(
                    base_url="https://kalshi.test/trade-api/v2",
                    transport=httpx.MockTransport(handler),
                ),
            ),
        ),
    )
    result = await executor.execute(
        ToolRequest(
            request_id="kalshi_finalized",
            tool_id="kalshi_market_metadata",
            phase=ForecastPhase.BLIND,
            query="KXABC-26DEC31-T1",
        )
    )

    assert not result.succeeded
    assert "result" not in result.payload.model_dump_json()
    assert "settlement" not in result.payload.model_dump_json()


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


class FailingTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        raise RuntimeError("search unavailable")


class FirecrawlPayloadTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        return ToolResultPayload(
            raw_output={
                "provider": "firecrawl",
                "operation": "search",
                "credits_used": 2,
                "estimated_credits": 2,
                "provider_body": "test-secret",
            }
        )


class FailingLocalToolCache(LocalToolCache):
    def put(
        self,
        *,
        key: str,
        namespace: str,
        visibility: VisibilityPhase,
        payload: ToolResultPayload,
        ttl_seconds: int,
    ) -> ToolCacheEntry:
        del key, namespace, visibility, payload, ttl_seconds
        raise OSError("disk failure containing test-secret")


class PriceLeakingFailureTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        raise ValueError(
            "provider returned a Kalshi market price of 63 cents; api_key=test-secret"
        )


class EmptyTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        return ToolResultPayload()


class SemanticPriceLeakTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        return ToolResultPayload(raw_output={"body": '{"yes_bid": 63}'})
