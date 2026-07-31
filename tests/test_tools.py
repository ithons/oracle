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
from oracle.tools.cache import LocalToolCache
from oracle.tools.domain import (
    ArxivSearchTool,
    ESPNScoreboardTool,
    FederalRegisterSearchTool,
    GoogleNewsRssTool,
    OpenMeteoForecastTool,
    SECCompanyFactsTool,
    WikipediaSummaryTool,
)
from oracle.tools.executor import ToolExecutor
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolPermissionError, ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload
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
    assert result.error == "RuntimeError: search unavailable"
    assert result.payload.raw_output["error"] == "RuntimeError: search unavailable"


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
        "Research task pending live tool integration: Find current evidence."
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
    assert result.raw_output["estimated_credits"] == 1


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


async def test_wikipedia_summary_tool_maps_page_summary_to_document() -> None:
    spec = ToolSpec(
        tool_id="wikipedia_summary",
        domain="general",
        aliases=("wikipedia",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "en.wikipedia.org"
        assert str(request.url).endswith("/Albert%20Einstein")
        assert "oracle-forecasting" in request.headers["user-agent"]
        return httpx.Response(
            200,
            json={
                "title": "Albert Einstein",
                "extract": "Albert Einstein was a theoretical physicist.",
                "pageid": 736,
                "wikibase_item": "Q937",
                "content_urls": {
                    "desktop": {"page": "https://en.wikipedia.org/wiki/Albert_Einstein"}
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await WikipediaSummaryTool(spec, client=client).run(
            ToolRequest(
                request_id="wiki_1",
                tool_id="wikipedia_summary",
                phase=ForecastPhase.BLIND,
                query="Albert Einstein",
            )
        )

    document = result.documents[0]
    assert document.uri == "https://en.wikipedia.org/wiki/Albert_Einstein"
    assert document.title == "Albert Einstein"
    assert document.publisher == "wikipedia.org"
    assert "theoretical physicist" in document.content
    assert document.metadata["wikibase_item"] == "Q937"


async def test_wikipedia_summary_tool_infers_person_title_from_query() -> None:
    spec = ToolSpec(
        tool_id="wikipedia_summary",
        domain="general",
        aliases=("wikipedia",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url).endswith("/Gavin%20Newsom")
        return httpx.Response(
            200,
            json={
                "title": "Gavin Newsom",
                "extract": "Gavin Newsom is an American politician.",
                "pageid": 123,
                "content_urls": {
                    "desktop": {"page": "https://en.wikipedia.org/wiki/Gavin_Newsom"}
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await WikipediaSummaryTool(spec, client=client).run(
            ToolRequest(
                request_id="wiki_newsom",
                tool_id="wikipedia_summary",
                phase=ForecastPhase.BLIND,
                query="Find background on Gavin Newsom as a 2028 presidential candidate.",
            )
        )

    assert result.documents[0].title == "Gavin Newsom"


async def test_wikipedia_summary_tool_routes_2028_election_queries() -> None:
    spec = ToolSpec(
        tool_id="wikipedia_summary",
        domain="general",
        aliases=("wikipedia",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url).endswith("/2028%20United%20States%20presidential%20election")
        return httpx.Response(
            200,
            json={
                "title": "2028 United States presidential election",
                "extract": "The 2028 United States presidential election is scheduled.",
                "pageid": 456,
                "content_urls": {
                    "desktop": {
                        "page": (
                            "https://en.wikipedia.org/wiki/"
                            "2028_United_States_presidential_election"
                        )
                    }
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await WikipediaSummaryTool(spec, client=client).run(
            ToolRequest(
                request_id="wiki_2028",
                tool_id="wikipedia_summary",
                phase=ForecastPhase.BLIND,
                query="Find the 2028 presidential election candidate field.",
            )
        )

    assert result.documents[0].title == "2028 United States presidential election"


async def test_wikipedia_summary_tool_routes_democratic_primary_queries() -> None:
    spec = ToolSpec(
        tool_id="wikipedia_summary",
        domain="general",
        aliases=("wikipedia",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        title = str(request.url).rsplit("/", maxsplit=1)[-1]
        payloads = {
            "2028%20Democratic%20Party%20presidential%20primaries": {
                "title": "2028 Democratic Party presidential primaries",
                "extract": "The 2028 Democratic primaries will select delegates.",
                "pageid": 789,
                "content_urls": {
                    "desktop": {
                        "page": (
                            "https://en.wikipedia.org/wiki/"
                            "2028_Democratic_Party_presidential_primaries"
                        )
                    }
                },
            },
            "Gavin%20Newsom": {
                "title": "Gavin Newsom",
                "extract": "Gavin Newsom is a Democratic politician.",
                "pageid": 123,
                "content_urls": {
                    "desktop": {"page": "https://en.wikipedia.org/wiki/Gavin_Newsom"}
                },
            },
        }
        assert title in payloads
        return httpx.Response(
            200,
            json=payloads[title],
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await WikipediaSummaryTool(spec, client=client).run(
            ToolRequest(
                request_id="wiki_primary",
                tool_id="wikipedia_summary",
                phase=ForecastPhase.BLIND,
                query="Find Democratic primary nomination context for Gavin Newsom.",
            )
        )

    assert [document.title for document in result.documents] == [
        "2028 Democratic Party presidential primaries",
        "Gavin Newsom",
    ]


async def test_google_news_rss_tool_fetches_news_and_filters_market_sources() -> None:
    spec = ToolSpec(
        tool_id="google_news_rss",
        domain="news",
        aliases=("news",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=1800,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "news.google.com"
        assert request.url.params["q"].startswith("Gavin Newsom 2028")
        assert "oracle-forecasting" in request.headers["user-agent"]
        return httpx.Response(
            200,
            text="""
            <rss>
              <channel>
                <item>
                  <title>Newsom visits early primary state</title>
                  <link>https://example.com/newsom-primary</link>
                  <source url="https://example.com">Example News</source>
                  <pubDate>Sun, 05 Jul 2026 12:00:00 GMT</pubDate>
                  <description><![CDATA[Campaign travel increased this week.]]></description>
                </item>
                <item>
                  <title>Kalshi odds move on Newsom</title>
                  <link>https://kalshi.com/markets/example</link>
                  <source url="https://kalshi.com">Kalshi</source>
                  <description>Prediction market odds changed.</description>
                </item>
                <item>
                  <title>2028 Democratic Primary Polls and Odds</title>
                  <link>https://example.com/polls-odds</link>
                  <source url="https://example.com">Example Odds</source>
                  <description>Odds and betting context.</description>
                </item>
              </channel>
            </rss>
            """,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await GoogleNewsRssTool(spec, client=client).run(
            ToolRequest(
                request_id="news_1",
                tool_id="google_news_rss",
                phase=ForecastPhase.BLIND,
                query="Find current evidence about Gavin Newsom as a Democratic candidate.",
            )
        )

    assert [document.title for document in result.documents] == [
        "Newsom visits early primary state"
    ]
    assert result.documents[0].publisher == "Example News"
    assert "Campaign travel increased" in result.documents[0].content
    assert result.raw_output["query"] == (
        "Gavin Newsom 2028 Democratic presidential primary -Kalshi -Polymarket"
    )


async def test_open_meteo_weather_tool_fetches_forecast_json() -> None:
    spec = ToolSpec(
        tool_id="open_meteo_weather",
        domain="weather",
        aliases=("weather",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.open-meteo.com"
        assert request.url.params["latitude"] == "42.36"
        assert request.url.params["longitude"] == "-71.09"
        assert "temperature_2m_max" in request.url.params["daily"]
        return httpx.Response(
            200,
            json={
                "latitude": 42.36,
                "longitude": -71.09,
                "daily": {
                    "time": ["2026-06-30"],
                    "temperature_2m_max": [29.0],
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await OpenMeteoForecastTool(spec, client=client).run(
            ToolRequest(
                request_id="weather_1",
                tool_id="open_meteo_weather",
                phase=ForecastPhase.BLIND,
                query="Cambridge weather",
                parameters={
                    "latitude": 42.36,
                    "longitude": -71.09,
                    "forecast_days": 3,
                },
            )
        )

    document = result.documents[0]
    assert document.publisher == "open-meteo.com"
    assert document.content_type == "application/json"
    assert "temperature_2m_max" in document.content
    assert result.raw_output["parameters"] == {
        "latitude": 42.36,
        "longitude": -71.09,
        "timezone": "UTC",
        "daily": (
            "temperature_2m_max,temperature_2m_min,"
            "precipitation_probability_max,wind_speed_10m_max"
        ),
        "forecast_days": 3,
    }


async def test_open_meteo_weather_tool_infers_kalshi_weather_location() -> None:
    spec = ToolSpec(
        tool_id="open_meteo_weather",
        domain="weather",
        aliases=("weather",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params["latitude"] == "33.749"
        assert request.url.params["longitude"] == "-84.388"
        assert request.url.params["timezone"] == "America/New_York"
        return httpx.Response(
            200,
            json={
                "latitude": 33.749,
                "longitude": -84.388,
                "daily": {"time": ["2026-07-06"], "temperature_2m_min": [23.0]},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await OpenMeteoForecastTool(spec, client=client).run(
            ToolRequest(
                request_id="weather_1",
                tool_id="open_meteo_weather",
                phase=ForecastPhase.BLIND,
                query="Will Atlanta low temperature be below 73.5?",
                parameters={"market_ticker": "KXLOWTATL-26JUL06-B73.5"},
            )
        )

    assert result.documents
    parameters = result.raw_output["parameters"]
    assert isinstance(parameters, dict)
    assert parameters["latitude"] == 33.749
    assert parameters["longitude"] == -84.388


async def test_federal_register_search_tool_maps_results_to_documents() -> None:
    spec = ToolSpec(
        tool_id="federal_register_search",
        domain="government",
        aliases=("government",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "www.federalregister.gov"
        assert request.url.params["conditions[term]"] == "semiconductor export controls"
        assert request.url.params["per_page"] == "1"
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "title": "Export Administration Regulations",
                        "abstract": "Rulemaking notice for advanced semiconductors.",
                        "html_url": "https://www.federalregister.gov/documents/example",
                        "publication_date": "2026-06-30",
                        "document_number": "2026-12345",
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await FederalRegisterSearchTool(spec, client=client).run(
            ToolRequest(
                request_id="fr_1",
                tool_id="federal_register_search",
                phase=ForecastPhase.BLIND,
                query="semiconductor export controls",
                parameters={"max_results": 1},
            )
        )

    document = result.documents[0]
    assert document.uri == "https://www.federalregister.gov/documents/example"
    assert document.publisher == "federalregister.gov"
    assert "advanced semiconductors" in document.content
    assert document.metadata["document_number"] == "2026-12345"


async def test_arxiv_search_tool_maps_atom_entries_to_documents() -> None:
    spec = ToolSpec(
        tool_id="arxiv_search",
        domain="academic",
        aliases=("arxiv",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "export.arxiv.org"
        assert request.url.params["search_query"] == "all:forecasting calibration"
        assert request.url.params["max_results"] == "1"
        return httpx.Response(
            200,
            text="""
            <feed xmlns="http://www.w3.org/2005/Atom">
              <entry>
                <id>https://arxiv.org/abs/2601.00001</id>
                <title> Forecasting Calibration </title>
                <summary> A paper about calibration. </summary>
                <published>2026-01-01T00:00:00Z</published>
                <author><name>Ada Lovelace</name></author>
              </entry>
            </feed>
            """,
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await ArxivSearchTool(spec, client=client).run(
            ToolRequest(
                request_id="arxiv_1",
                tool_id="arxiv_search",
                phase=ForecastPhase.BLIND,
                query="forecasting calibration",
                parameters={"max_results": 1},
            )
        )

    document = result.documents[0]
    assert document.uri == "https://arxiv.org/abs/2601.00001"
    assert document.title == "Forecasting Calibration"
    assert document.publisher == "arxiv.org"
    assert document.published_at is not None
    assert document.metadata["authors"] == ["Ada Lovelace"]


async def test_sec_company_facts_tool_extracts_requested_concept() -> None:
    spec = ToolSpec(
        tool_id="sec_company_facts",
        domain="finance",
        aliases=("sec",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "data.sec.gov"
        assert request.url.path.endswith("/CIK0000320193.json")
        assert "oracle-forecasting" in request.headers["user-agent"]
        return httpx.Response(
            200,
            json={
                "cik": 320193,
                "entityName": "Apple Inc.",
                "facts": {
                    "us-gaap": {
                        "Revenues": {
                            "label": "Revenues",
                            "units": {"USD": [{"fy": 2025, "val": 100}]},
                        }
                    }
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await SECCompanyFactsTool(spec, client=client).run(
            ToolRequest(
                request_id="sec_1",
                tool_id="sec_company_facts",
                phase=ForecastPhase.BLIND,
                query="Apple CIK 320193",
                parameters={"concept": "Revenues"},
            )
        )

    document = result.documents[0]
    assert document.publisher == "sec.gov"
    assert document.metadata["cik"] == "0000320193"
    assert "Revenues" in document.content
    assert result.raw_output["cik"] == "0000320193"


async def test_espn_scoreboard_tool_summarizes_events() -> None:
    spec = ToolSpec(
        tool_id="espn_scoreboard",
        domain="sports",
        aliases=("espn",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "site.api.espn.com"
        assert request.url.path.endswith("/football/nfl/scoreboard")
        assert request.url.params["limit"] == "1"
        assert request.url.params["dates"] == "20260910"
        return httpx.Response(
            200,
            json={
                "events": [
                    {
                        "id": "401",
                        "name": "Example Team at Sample Team",
                        "date": "2026-09-10T00:00Z",
                        "status": {"type": {"description": "Scheduled"}},
                        "competitions": [
                            {
                                "competitors": [
                                    {
                                        "homeAway": "away",
                                        "score": "0",
                                        "team": {"displayName": "Example Team"},
                                    },
                                    {
                                        "homeAway": "home",
                                        "score": "0",
                                        "team": {"displayName": "Sample Team"},
                                    },
                                ]
                            }
                        ],
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await ESPNScoreboardTool(spec, client=client).run(
            ToolRequest(
                request_id="espn_1",
                tool_id="espn_scoreboard",
                phase=ForecastPhase.BLIND,
                query="NFL opening game",
                parameters={
                    "sport": "football",
                    "league": "nfl",
                    "dates": "20260910",
                    "max_events": 1,
                },
            )
        )

    document = result.documents[0]
    assert document.publisher == "espn.com"
    assert "Example Team" in document.content
    assert "Scheduled" in document.content
    assert result.raw_output["event_count"] == 1


async def test_espn_scoreboard_tool_infers_soccer_fifa_for_world_cup_query() -> None:
    spec = ToolSpec(
        tool_id="espn_scoreboard",
        domain="sports",
        aliases=("espn",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "site.api.espn.com"
        assert request.url.path.endswith("/soccer/fifa.world/scoreboard")
        assert request.url.params["dates"] == "20260701-20260719"
        return httpx.Response(
            200,
            json={
                "events": [
                    {
                        "id": "760510",
                        "name": "Morocco at France",
                        "date": "2026-07-09T20:00Z",
                        "altGameNote": "FIFA World Cup, Quarterfinals",
                        "status": {"type": {"description": "Scheduled"}},
                        "competitions": [
                            {
                                "competitors": [
                                    {
                                        "homeAway": "home",
                                        "score": "0",
                                        "winner": False,
                                        "advance": True,
                                        "team": {"displayName": "France"},
                                    },
                                    {
                                        "homeAway": "away",
                                        "score": "0",
                                        "winner": False,
                                        "advance": True,
                                        "team": {"displayName": "Morocco"},
                                    },
                                ]
                            }
                        ],
                    }
                ]
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await ESPNScoreboardTool(spec, client=client).run(
            ToolRequest(
                request_id="espn_world_cup",
                tool_id="espn_scoreboard",
                phase=ForecastPhase.BLIND,
                query="Find current FIFA World Cup evidence for France.",
            )
        )

    document = result.documents[0]
    assert document.title == "ESPN scoreboard for soccer/fifa.world"
    assert "Quarterfinals" in document.content
    assert "France" in document.content
    assert document.metadata["sport"] == "soccer"
    assert document.metadata["league"] == "fifa.world"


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
    assert_price_blind(result.raw_output)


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
