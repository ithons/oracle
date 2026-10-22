from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, VisibilityPhase
from oracle.evidence.schemas import ResearchCoverage, ResearchTaskCoverage
from oracle.market.kalshi_client import KalshiClient
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderDispatchStatus,
    ProviderErrorCode,
    ProviderName,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderStartMetadata,
    validate_provider_receipt_for_start,
)
from oracle.orchestration.local import DeterministicResearchEngine
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.provider_receipts import (
    FatalProviderJournalError,
    ProviderDispatchAuthority,
)
from oracle.providers.runtime import ProviderJournalRequiredError
from oracle.research.extraction import DeterministicEvidenceExtractor
from oracle.research.gathering import (
    InsufficientCleanEvidenceError,
    ResearchDocumentGatherer,
    ResearchGatheringError,
)
from oracle.research.quality import (
    ResearchQualityIssueCode,
    ResearchQualityStatus,
    evaluate_research_quality,
)
from oracle.research.schemas import (
    ResearchPlan,
    ResearchTask,
    ResearchTaskStatus,
    SourcePriority,
)
from oracle.research.source_cache import SourceCache, SourceDocument
from oracle.tools.cache import LocalToolCache, ToolCacheIntegrityError
from oracle.tools.executor import ToolExecutor, build_tool_cache_key
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolPermissionError, ToolRegistry, ToolSpec
from oracle.tools.schemas import (
    ToolCacheEntry,
    ToolCostCeilingError,
    ToolProviderResponseError,
    ToolRequest,
    ToolResultPayload,
)
from oracle.tools.web import FirecrawlScrapeTool, FirecrawlSearchTool, WebToolError
from tests.support.research_tool import SyntheticResearchTool


def test_web_fetch_cache_identity_reuses_canonical_url_across_markets() -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="general",
        aliases=("web_fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
        version="1",
    )
    first = ToolRequest(
        request_id="request-1",
        tool_id="web_fetch",
        phase=ForecastPhase.BLIND,
        query="Question one",
        parameters={"url": "https://EXAMPLE.com:443/report?utm_source=x", "market_ticker": "A"},
    )
    second = first.model_copy(
        update={
            "request_id": "request-2",
            "query": "Question two",
            "parameters": {"url": "https://example.com/report", "market_ticker": "B"},
        }
    )

    assert build_tool_cache_key(spec, first, VisibilityPhase.PRIVATE) == (
        build_tool_cache_key(spec, second, VisibilityPhase.PRIVATE)
    )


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
        tools=(SyntheticResearchTool(spec),),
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
        "Synthetic test evidence only; no live source was queried: Find current evidence."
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


async def test_firecrawl_requires_journal_before_network() -> None:
    spec = _firecrawl_search_spec()
    sends = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal sends
        sends += 1
        return httpx.Response(200, json=_firecrawl_search_success())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlSearchTool(spec, api_key="test-key", client=client)
        with pytest.raises(WebToolError, match="between 1 and 10"):
            await tool.run(
                _firecrawl_search_request("invalid-before-journal").model_copy(
                    update={"parameters": {"max_results": 11}}
                )
            )
        with pytest.raises(ProviderJournalRequiredError):
            await tool.run(_firecrawl_search_request("journal-required"))

    assert sends == 0


async def test_firecrawl_reserves_before_dispatch_and_correlates_success() -> None:
    events: list[str] = []
    journal = RecordingProviderJournal(events=events)

    def handler(request: httpx.Request) -> httpx.Response:
        events.append("send")
        return httpx.Response(200, json=_firecrawl_search_success())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await FirecrawlSearchTool(
            _firecrawl_search_spec(),
            api_key="test-key",
            client=client,
            provider_journal=journal,
        ).run(_firecrawl_search_request("journalled-success"))

    assert events == ["reserve", "send", "terminal"]
    assert result.provider_attempt_id == journal.starts[0].identity.attempt_id
    assert "provider_attempt_id" not in result.model_dump()
    receipt = journal.receipts[0]
    assert receipt.attempt_id == result.provider_attempt_id
    assert receipt.terminal_status is ProviderTerminalStatus.SUCCEEDED
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.request_count_min == 1
    assert receipt.observed_usage.request_count_max == 1
    assert receipt.observed_usage.firecrawl_reported_credits == 2
    assert receipt.metadata.provider_response_id_hash is not None


async def test_firecrawl_http_error_records_reported_spend_and_safe_code() -> None:
    journal = RecordingProviderJournal()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                403,
                json={"success": False, "creditsUsed": 2, "secret": "test-secret"},
            )
        )
    ) as client:
        tool = FirecrawlSearchTool(
            _firecrawl_search_spec(),
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
        with pytest.raises(ToolProviderResponseError) as raised:
            await tool.run(_firecrawl_search_request("http-error"))

    assert raised.value.provider_attempt_id == journal.starts[0].identity.attempt_id
    assert "test-secret" not in str(raised.value)
    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.ERROR
    assert receipt.terminal_error_code is ProviderErrorCode.AUTHORIZATION
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.firecrawl_reported_credits == 2


async def test_firecrawl_transport_error_preserves_open_request_range() -> None:
    journal = RecordingProviderJournal()

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("test-secret", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlSearchTool(
            _firecrawl_search_spec(),
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
        with pytest.raises(ToolProviderResponseError) as raised:
            await tool.run(_firecrawl_search_request("transport-error"))

    assert raised.value.provider_attempt_id == journal.starts[0].identity.attempt_id
    assert "test-secret" not in str(raised.value)
    receipt = journal.receipts[0]
    assert receipt.terminal_error_code is ProviderErrorCode.TRANSPORT
    assert receipt.usage_status is ProviderUsageStatus.INCOMPLETE
    assert receipt.observed_usage.request_count_min == 0
    assert receipt.observed_usage.request_count_max == 1
    assert receipt.observed_usage.firecrawl_unresolved_credits_max is None


async def test_firecrawl_cancellation_during_post_preserves_ambiguity() -> None:
    journal = RecordingProviderJournal()

    async def handler(request: httpx.Request) -> httpx.Response:
        del request
        raise asyncio.CancelledError

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlSearchTool(
            _firecrawl_search_spec(),
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
        with pytest.raises(asyncio.CancelledError):
            await tool.run(_firecrawl_search_request("cancel-during-post"))

    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.CANCELLED
    assert receipt.usage_status is ProviderUsageStatus.INCOMPLETE
    assert receipt.observed_usage.request_count_min == 0
    assert receipt.observed_usage.request_count_max == 1


async def test_firecrawl_cancellation_before_post_records_zero_dispatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    journal = RecordingProviderJournal()

    async def cancel_before_post(client_context: object) -> httpx.AsyncClient:
        del client_context
        raise asyncio.CancelledError

    monkeypatch.setattr(
        "oracle.tools.web._ManagedAsyncClient.__aenter__",
        cancel_before_post,
    )
    tool = FirecrawlSearchTool(
        _firecrawl_search_spec(),
        api_key="test-key",
        provider_journal=journal,
    )
    with pytest.raises(asyncio.CancelledError):
        await tool.run(_firecrawl_search_request("cancel-before-post"))

    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.CANCELLED
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.request_count_min == 0
    assert receipt.observed_usage.request_count_max == 0
    assert receipt.metadata.dispatch_status is ProviderDispatchStatus.NOT_DISPATCHED


async def test_firecrawl_terminal_write_failure_escapes_unchanged() -> None:
    class JournalWriteError(RuntimeError, FatalProviderJournalError):
        pass

    journal = RecordingProviderJournal(append_error=JournalWriteError("disk full"))
    sends = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal sends
        sends += 1
        return httpx.Response(200, json=_firecrawl_search_success())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        spec = _firecrawl_search_spec()
        tool = FirecrawlSearchTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
        executor = ToolExecutor(registry=ToolRegistry((spec,)), tools=(tool,))
        with pytest.raises(JournalWriteError, match="disk full"):
            await executor.execute(
                _firecrawl_search_request("terminal-write-failure")
            )

    assert sends == 1
    assert journal.receipts == []


async def test_firecrawl_scrape_tool_requires_targeted_url_and_whitelists_metadata() -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    journal = RecordingProviderJournal()

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://firecrawl.test/v2/scrape"
        assert request.headers["authorization"] == "Bearer test-key"
        assert json.loads(request.content) == {
            "url": "https://example.test/report",
            "formats": ["markdown"],
            "onlyMainContent": True,
            "maxAge": 3_600_000,
            "timeout": 15_000,
            "removeBase64Images": True,
            "blockAds": True,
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
                        "creditsUsed": 1,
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
            provider_journal=journal,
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
    assert_price_blind(result)
    assert document.uri == "https://example.test/report"
    assert document.title == "Official Report"
    assert document.publisher == "example.test"
    assert "Result" in document.content
    assert document.metadata["retrieval_kind"] == "page_content"
    assert document.metadata["provider_num_pages"] == 25
    assert "product" not in document.metadata
    assert result.raw_output["credits_used"] == 1
    assert result.raw_output["estimated_credits"] == 1
    assert result.raw_output["credit_cost_kind"] == "reported"
    assert result.provider_attempt_id == journal.starts[0].identity.attempt_id
    receipt = journal.receipts[0]
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.firecrawl_reported_credits == 1
    assert receipt.observed_usage.firecrawl_unresolved_credits_min == 0
    assert receipt.observed_usage.firecrawl_unresolved_credits_max == 0


_PUBLISHED_PAGE_METADATA: dict[str, dict[str, object]] = {
    "https://agency.example/report": {
        "publishedTime": "2026-07-29T14:00:00Z",
        "modifiedTime": "2026-07-30T09:00:00Z",
    },
    "https://newsroom.example/story": {
        "article:published_time": ["2026-07-28T08:00:00-04:00"],
    },
}


@pytest.mark.parametrize(
    ("metadata_by_url", "expected_status"),
    (
        (_PUBLISHED_PAGE_METADATA, ResearchQualityStatus.PASS),
        ({url: {} for url in _PUBLISHED_PAGE_METADATA}, ResearchQualityStatus.DEGRADED),
    ),
)
async def test_firecrawl_publication_metadata_makes_fresh_research_verifiable(
    tmp_path: Path,
    metadata_by_url: dict[str, dict[str, object]],
    expected_status: ResearchQualityStatus,
) -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        url = json.loads(request.content)["url"]
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": f"The official record at {url} documents the event state.",
                    "metadata": {
                        "title": "Record",
                        "url": url,
                        "statusCode": 200,
                        "contentType": "text/html",
                        **metadata_by_url[url],
                    },
                },
            },
        )

    tasks = tuple(
        ResearchTask(
            task_id=f"task-{index}",
            question=f"Find the current state for task {index}.",
            priority=SourcePriority.PRIMARY,
            tool_domains=("web",),
            freshness_required=True,
            dedup_key=f"market:task-{index}",
        )
        for index in range(len(metadata_by_url))
    )
    plan = ResearchPlan(market_ticker="KXDATE-26", tasks=tasks)
    documents: list[SourceDocument] = []
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            endpoint="https://firecrawl.test/v2/scrape",
            client=client,
            provider_journal=RecordingProviderJournal(),
        )
        for task, url in zip(tasks, metadata_by_url, strict=True):
            result = await tool.run(
                ToolRequest(
                    request_id=f"fetch-{task.task_id}",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query=task.question,
                    parameters={"url": url},
                )
            )
            assert_price_blind(result)
            documents.extend(
                document.model_copy(
                    update={"metadata": {**document.metadata, "task_id": task.task_id}}
                )
                for document in result.documents
            )

    cached = SourceCache(BlobStore(tmp_path)).put_many(tuple(documents))
    coverage = ResearchCoverage(
        tasks=tuple(
            ResearchTaskCoverage(
                task_id=task.task_id,
                status=ResearchTaskStatus.COMPLETED,
                attempted_tool_ids=("web_fetch",),
                successful_tool_ids=("web_fetch",),
                document_count=1,
            )
            for task in tasks
        ),
        degraded=False,
    )
    graph = DeterministicEvidenceExtractor().extract(
        plan=plan,
        documents=cached,
        coverage=coverage,
    )
    report = evaluate_research_quality(plan=plan, evidence=graph)

    assert report.status is expected_status
    if expected_status is ResearchQualityStatus.PASS:
        assert report.issues == ()
        assert {fetch.published_at for fetch in graph.fetches} == {
            datetime(2026, 7, 29, 14, 0, tzinfo=UTC),
            datetime(2026, 7, 28, 12, 0, tzinfo=UTC),
        }
        assert documents[0].metadata["published_at_source"] == "publishedTime"
        assert documents[0].metadata["provider_modified_at"] == "2026-07-30T09:00:00+00:00"
    else:
        assert {issue.code for issue in report.issues} == {
            ResearchQualityIssueCode.FRESHNESS_UNVERIFIED
        }


@pytest.mark.parametrize(
    "published",
    ("2999-01-01T00:00:00Z", "1970-01-01", "next Tuesday", 20260101),
)
async def test_firecrawl_scrape_ignores_implausible_publication_dates(published: object) -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": "Evidence text.",
                    "metadata": {"url": "https://example.test/report", "publishedTime": published},
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            endpoint="https://firecrawl.test/v2/scrape",
            client=client,
            provider_journal=RecordingProviderJournal(),
        ).run(
            ToolRequest(
                request_id="fetch_1",
                tool_id="web_fetch",
                phase=ForecastPhase.BLIND,
                query="Fetch report",
                parameters={"url": "https://example.test/report"},
            )
        )

    assert result.documents[0].published_at is None
    assert "published_at_source" not in result.documents[0].metadata


@pytest.mark.parametrize(
    (
        "response_credits",
        "data_credits",
        "metadata_credits",
        "error_type",
        "message",
    ),
    (
        (2, None, None, ToolCostCeilingError, "2 > 1"),
        (1, 0, None, WebToolError, "conflicting creditsUsed"),
        (None, None, 2, ToolCostCeilingError, "2 > 1"),
        (1, None, 0, WebToolError, "conflicting creditsUsed"),
        (None, None, "1", WebToolError, "nonnegative integer"),
    ),
)
async def test_firecrawl_scrape_fails_closed_on_invalid_reported_cost(
    response_credits: object,
    data_credits: object,
    metadata_credits: object,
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
    metadata: dict[str, object] = {"url": "https://example.test/report"}
    if metadata_credits is not None:
        metadata["creditsUsed"] = metadata_credits
    data: dict[str, object] = {
        "markdown": "Evidence text.",
        "metadata": metadata,
    }
    if data_credits is not None:
        data["creditsUsed"] = data_credits
    response: dict[str, object] = {"success": True, "data": data}
    if response_credits is not None:
        response["creditsUsed"] = response_credits
    journal = RecordingProviderJournal()

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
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

    receipt = journal.receipts[0]
    if 2 in {response_credits, data_credits, metadata_credits}:
        assert receipt.usage_status is ProviderUsageStatus.EXACT
        assert receipt.observed_usage.firecrawl_reported_credits == 2
    else:
        assert receipt.usage_status is ProviderUsageStatus.INCOMPLETE
        assert receipt.observed_usage.firecrawl_reported_credits is None
        assert receipt.observed_usage.firecrawl_unresolved_credits_max is None


async def test_firecrawl_search_executor_maps_blind_results_and_costs() -> None:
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
                "actionnetwork.com",
                "bet365.com",
                "betfair.com",
                "betmgm.com",
                "bovada.lv",
                "draftkings.com",
                "espnbet.com",
                "fanduel.com",
                "kalshi.com",
                "manifold.markets",
                "oddschecker.com",
                "pinnacle.com",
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
        execution = await ToolExecutor(
            registry=ToolRegistry((spec,)),
            tools=(
                FirecrawlSearchTool(
                    spec,
                    api_key="test-key",
                    endpoint="https://firecrawl.test/v2/search",
                    client=client,
                    provider_journal=RecordingProviderJournal(),
                ),
            ),
        ).execute(
            ToolRequest(
                request_id="search_1",
                tool_id="web_search",
                phase=ForecastPhase.BLIND,
                query="current evidence",
                parameters={"max_results": 4},
            )
        )

    assert execution.succeeded
    result = execution.payload
    assert_price_blind(result)
    assert len(result.documents) == 1
    assert result.documents[0].uri == "https://example.test/source"
    assert result.documents[0].content == "Evidence snippet."
    assert result.documents[0].metadata["rank"] == 1
    assert result.documents[0].metadata["search_id"] == "search-job-1"
    assert "raw_result" not in result.documents[0].metadata
    assert result.raw_output["credits_used"] == 2
    assert result.raw_output["blind_quarantine_rejected_result_count"] == 1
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
        tool = FirecrawlSearchTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=RecordingProviderJournal(),
        )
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

    journal = RecordingProviderJournal()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = (
            FirecrawlSearchTool(
                spec,
                api_key="test-key",
                client=client,
                provider_journal=journal,
            )
            if tool_id == "web_search"
            else FirecrawlScrapeTool(
                spec,
                api_key="test-key",
                client=client,
                provider_journal=journal,
            )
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
    assert result.error is not None
    assert result.error.startswith("InsufficientCleanEvidence: blind-safe source rejected")
    assert result.provider_attempt_id == journal.starts[0].identity.attempt_id
    assert journal.receipts[0].terminal_status is ProviderTerminalStatus.SUCCEEDED
    assert journal.receipts[0].terminal_error_code is None
    serialized = result.model_dump_json()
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
    journal = RecordingProviderJournal()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=response)
        )
    ) as client:
        tool = FirecrawlSearchTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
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
    assert failed_result.provider_attempt_id == journal.starts[0].identity.attempt_id
    receipt = journal.receipts[0]
    assert receipt.terminal_error_code is ProviderErrorCode.COST_CEILING
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.firecrawl_reported_credits == 99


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
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=RecordingProviderJournal(),
        )
        with pytest.raises(WebToolError, match="odds-bearing domain"):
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


def _firecrawl_search_spec() -> ToolSpec:
    return ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )


def _firecrawl_search_request(request_id: str) -> ToolRequest:
    return ToolRequest(
        request_id=request_id,
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="current evidence",
    )


def _firecrawl_search_success() -> dict[str, object]:
    return {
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
        "id": "search-test",
        "creditsUsed": 2,
    }


class RecordingProviderJournal:
    def __init__(
        self,
        *,
        events: list[str] | None = None,
        append_error: Exception | None = None,
    ) -> None:
        self.events = [] if events is None else events
        self.append_error = append_error
        self.starts: list[ProviderAttemptStart] = []
        self.receipts: list[ProviderAttemptReceipt] = []

    def reserve_vertex(self, *, logical_request_hash: str) -> ProviderDispatchAuthority:
        del logical_request_hash
        raise AssertionError("test journal does not support Vertex")

    def reserve_firecrawl(
        self,
        *,
        logical_request_hash: str,
        operation: ProviderOperation,
    ) -> ProviderDispatchAuthority:
        self.events.append("reserve")
        ordinal = len(self.starts) + 1
        estimate = 2 if operation is ProviderOperation.SEARCH else 1
        tool_id = "web_search" if operation is ProviderOperation.SEARCH else "web_fetch"
        timestamp = utc_now()
        start = ProviderAttemptStart(
            identity=ProviderAttemptIdentity.from_idempotency_key(
                f"test-firecrawl:{ordinal}:{logical_request_hash}"
            ),
            owner_operation_id="op_test_firecrawl",
            run_id="run_test_firecrawl",
            provider=ProviderName.FIRECRAWL,
            model=None,
            provider_operation=operation,
            authorization=ProviderAuthorization(
                scope_hash="a" * 64,
                request_limit=1,
                firecrawl_credit_estimate=estimate,
                firecrawl_credit_limit=estimate,
            ),
            authorized_at=timestamp,
            started_at=timestamp,
            recorded_at=timestamp,
            metadata=RedactedProviderStartMetadata(tool_id=tool_id),
        )
        self.starts.append(start)
        return ProviderDispatchAuthority(start=start)

    def append_terminal(self, receipt: ProviderAttemptReceipt) -> None:
        self.events.append("terminal")
        start = next(
            start
            for start in self.starts
            if start.identity.attempt_id == receipt.attempt_id
        )
        validate_provider_receipt_for_start(start, receipt)
        if self.append_error is not None:
            raise self.append_error
        self.receipts.append(receipt)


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


async def test_quarantined_firecrawl_search_reports_insufficient_clean_evidence() -> None:
    search_spec = ToolSpec(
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
                    "url": "https://example.test/odds",
                    "description": "Kalshi market price is 63 cents.",
                }
            ]
        },
        "id": "search-quarantined",
        "creditsUsed": 2,
    }
    journal = RecordingProviderJournal()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=response))
    ) as client:
        gatherer = ResearchDocumentGatherer(
            ToolExecutor(
                registry=ToolRegistry((search_spec,)),
                tools=(
                    FirecrawlSearchTool(
                        search_spec,
                        api_key="test-key",
                        client=client,
                        provider_journal=journal,
                    ),
                ),
            ),
            allow_bootstrap_fallback=False,
        )
        plan = ResearchPlan(
            market_ticker="KXCLEAN-26",
            tasks=(
                ResearchTask(
                    task_id="task",
                    question="Find current evidence.",
                    priority=SourcePriority.PRIMARY,
                    tool_domains=("web",),
                    dedup_key="KXCLEAN-26:task",
                ),
            ),
        )
        with pytest.raises(InsufficientCleanEvidenceError):
            await gatherer.gather_documents(plan)

    (result,) = gatherer.tool_results
    assert result.payload.raw_output["credits_used"] == 2
    assert journal.receipts[0].terminal_status is ProviderTerminalStatus.SUCCEEDED
    assert journal.receipts[0].usage_status is ProviderUsageStatus.EXACT


async def test_tool_executor_keeps_redacted_web_tool_error_detail() -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    tool = FirecrawlSearchTool(
        spec,
        api_key="test-key",
        provider_journal=RecordingProviderJournal(),
    )

    result = await ToolExecutor(registry=ToolRegistry((spec,)), tools=(tool,)).execute(
        ToolRequest(
            request_id="search_too_long",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="x" * 501,
        )
    )

    assert result.error == (
        "WebToolError: tool execution failed: "
        "Firecrawl search query must not exceed 500 characters"
    )
    assert result.payload.raw_output["error"] == result.error


@pytest.mark.parametrize(
    ("content_type", "markdown"),
    (
        ("application/pdf", "Readable text."),
        ("text/html", "JVBERi0xLjcKJeLjz9MK"),
        ("text/html", "A" * 1_200),
    ),
)
async def test_firecrawl_scrape_refuses_binary_content_from_any_url(
    content_type: str,
    markdown: str,
) -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    journal = RecordingProviderJournal()

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": markdown,
                    "metadata": {
                        "url": "https://agency.example/memo",
                        "contentType": content_type,
                    },
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=journal,
        )
        with pytest.raises(WebToolError, match="refuses"):
            await tool.run(
                ToolRequest(
                    request_id="fetch_memo",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query="Fetch memo",
                    parameters={"url": "https://agency.example/memo"},
                )
            )

    assert journal.receipts[0].terminal_status is ProviderTerminalStatus.ERROR


async def test_firecrawl_scrape_max_age_follows_freshness_requirement() -> None:
    spec = ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    max_ages: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        max_ages.append(json.loads(request.content)["maxAge"])
        return httpx.Response(
            200,
            json={
                "success": True,
                "data": {
                    "markdown": "Evidence text.",
                    "metadata": {"url": "https://example.test/report"},
                },
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        tool = FirecrawlScrapeTool(
            spec,
            api_key="test-key",
            client=client,
            provider_journal=RecordingProviderJournal(),
        )
        for fresh in (True, False):
            await tool.run(
                ToolRequest(
                    request_id=f"fetch_{fresh}",
                    tool_id="web_fetch",
                    phase=ForecastPhase.BLIND,
                    query="Fetch report",
                    freshness_required=fresh,
                    parameters={"url": "https://example.test/report"},
                )
            )

    assert max_ages == [3_600_000, 86_400_000]


async def test_tool_executor_shortens_cache_ttl_for_fresh_requests(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=86_400,
        fresh_cache_ttl_seconds=3_600,
    )
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(SyntheticResearchTool(spec),),
        cache=LocalToolCache(
            root=tmp_path / "tool-cache",
            blob_store=BlobStore(tmp_path / "blobs"),
        ),
    )

    lifetimes = []
    for fresh in (True, False):
        result = await executor.execute(
            ToolRequest(
                request_id=f"search_{fresh}",
                tool_id="web_search",
                phase=ForecastPhase.BLIND,
                query="current evidence",
                freshness_required=fresh,
            )
        )
        assert result.cache_created_at is not None and result.cache_expires_at is not None
        lifetimes.append((result.cache_expires_at - result.cache_created_at).total_seconds())

    assert lifetimes == [3_600, 86_400]


async def test_tool_cache_quarantines_a_truncated_index_entry(tmp_path: Path) -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
    cache_root = tmp_path / "tool-cache"
    tool = SyntheticResearchTool(spec)
    executor = ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(tool,),
        cache=LocalToolCache(root=cache_root, blob_store=BlobStore(tmp_path / "blobs")),
    )
    request = ToolRequest(
        request_id="search_cached",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="current evidence",
    )
    first = await executor.execute(request)
    entry_path = cache_root / f"{first.cache_key}.json"
    content = entry_path.read_bytes()
    entry_path.write_bytes(content[: len(content) // 2])

    refetched = await executor.execute(request)

    assert refetched.succeeded and not refetched.cached
    assert (cache_root / f"{first.cache_key}.json.corrupt").exists()
    assert (await executor.execute(request)).cached
    assert sorted(path.name for path in cache_root.iterdir()) == [
        f"{first.cache_key}.json",
        f"{first.cache_key}.json.corrupt",
    ]


class _PriceBearingWebToolError:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        raise WebToolError("Kalshi yes price is 63 cents")


async def test_tool_executor_drops_price_bearing_web_tool_error_detail() -> None:
    spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )

    result = await ToolExecutor(
        registry=ToolRegistry((spec,)),
        tools=(_PriceBearingWebToolError(spec),),
    ).execute(
        ToolRequest(
            request_id="price_detail",
            tool_id="web_search",
            phase=ForecastPhase.BLIND,
            query="current evidence",
        )
    )

    assert result.error == "WebToolError: tool execution failed"
    assert "63" not in result.model_dump_json()
