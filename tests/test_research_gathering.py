from __future__ import annotations

from collections.abc import Callable

import pytest

from oracle.research import gathering
from oracle.research.gathering import (
    InsufficientCleanEvidenceError,
    ResearchDocumentGatherer,
    ResearchGatheringError,
)
from oracle.research.schemas import (
    ResearchPlan,
    ResearchTask,
    ResearchTaskStatus,
    SourcePriority,
)
from oracle.research.source_cache import SourceDocument
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload
from oracle.tools.web import FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS, CleanEvidenceRejectedError


async def test_gatherer_fetches_ranked_urls_without_exposing_search_excerpts() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            "primary": (
                _search_excerpt("https://third.example/report", rank=3),
                _search_excerpt("https://www.shared.example/report", rank=1),
                _search_excerpt("https://second.example/report", rank=2),
            ),
            "secondary": (
                _search_excerpt("https://shared.example/other", rank=1),
                _search_excerpt("https://fourth.example/report", rank=2),
                _search_excerpt("https://fifth.example/report", rank=3),
            ),
            "background": (
                _search_excerpt("https://sixth.example/report", rank=1),
                _search_excerpt("https://seventh.example/report", rank=2),
            ),
        },
    )
    fetch_tool = _FetchTool(fetch_spec)
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, fetch_tool),
        ),
        allow_bootstrap_fallback=False,
    )
    plan = _plan(
        _task("primary", SourcePriority.PRIMARY),
        _task("secondary", SourcePriority.SECONDARY),
        _task("background", SourcePriority.BACKGROUND),
    )

    documents = await gatherer.gather_documents(plan)
    first_request_ids = tuple(result.request.request_id for result in gatherer.tool_results)

    assert [request.parameters["url"] for request in fetch_tool.requests] == [
        "https://www.shared.example/report",
        "https://second.example/report",
        "https://fourth.example/report",
        "https://sixth.example/report",
    ]
    assert len(first_request_ids) == len(set(first_request_ids)) == 7
    assert all(document.metadata["retrieval_kind"] == "page_content" for document in documents)
    assert all("search excerpt" not in document.content for document in documents)
    assert [result.request.tool_id for result in gatherer.tool_results] == [
        "web_search",
        "web_fetch",
        "web_fetch",
        "web_search",
        "web_fetch",
        "web_search",
        "web_fetch",
    ]
    assert [result.payload.raw_output["estimated_credits"] for result in gatherer.tool_results] == [
        2,
        1,
        1,
        2,
        1,
        2,
        1,
    ]
    assert all(task.status is ResearchTaskStatus.COMPLETED for task in gatherer.coverage.tasks)
    assert all(
        task.attempted_tool_ids == ("web_search", "web_fetch") for task in gatherer.coverage.tasks
    )

    await gatherer.gather_documents(plan)

    assert tuple(result.request.request_id for result in gatherer.tool_results) == first_request_ids


async def test_gatherer_keeps_direct_documents_when_fetch_is_unavailable() -> None:
    search_spec = _search_spec()
    direct_spec = ToolSpec(
        tool_id="official_record",
        domain="official",
        aliases=("record",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, direct_spec)),
            tools=(
                _DiscoveryTool(
                    search_spec,
                    {"task": (_search_excerpt("https://example.test/report", rank=1),)},
                ),
                _DirectTool(direct_spec),
            ),
        ),
        allow_bootstrap_fallback=False,
    )
    plan = _plan(
        _task(
            "task",
            SourcePriority.PRIMARY,
            tool_domains=("web", "official"),
        )
    )

    documents = await gatherer.gather_documents(plan)

    assert [document.uri for document in documents] == ["official://task"]
    assert [result.request.tool_id for result in gatherer.tool_results] == [
        "web_search",
        "official_record",
    ]
    coverage = gatherer.coverage.tasks[0]
    assert coverage.status is ResearchTaskStatus.DEGRADED
    assert coverage.document_count == 1
    assert coverage.errors == (
        "web_search returned discovery candidates but web_fetch is unavailable",
    )


async def test_gatherer_compiles_bounded_search_query_from_full_market_context() -> None:
    search_spec = _search_spec()
    direct_spec = ToolSpec(
        tool_id="official_record",
        domain="official",
        aliases=("record",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    discovery_tool = _DiscoveryTool(search_spec, {"task": ()})
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, direct_spec)),
            tools=(discovery_tool, _DirectTool(direct_spec)),
        ),
        allow_bootstrap_fallback=False,
    )
    task_intent = "Find the current progress of federal appropriations legislation."
    market_title = "Will the US government be shut down on October 1, 2026?"
    full_question = (
        f"{task_intent} Market title: {market_title}. "
        "Proposition: The government is shut down. Resolution criteria: "
        + "A detailed settlement condition. "
        * 60
    )
    plan = ResearchPlan(
        market_ticker="KXGOVTSHUTDOWN-26OCT01",
        tasks=(
            ResearchTask(
                task_id="task",
                question=full_question,
                priority=SourcePriority.PRIMARY,
                tool_domains=("web", "official"),
                dedup_key="KXGOVTSHUTDOWN-26OCT01:task",
            ),
        ),
    )

    await gatherer.gather_documents(plan)

    request = discovery_tool.requests[0]
    assert len(request.query) <= FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS
    assert task_intent in request.query
    assert market_title in request.query
    assert plan.market_ticker in request.query
    assert "Resolution criteria" not in request.query
    assert plan.tasks[0].question == full_question.strip()


async def test_gatherer_caps_scrapes_at_six_and_preserves_search_results() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = tuple(_task(f"task-{index}", SourcePriority.PRIMARY) for index in range(4))
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: tuple(
                _search_excerpt(f"https://host-{index}-{rank}.example/report", rank=rank)
                for rank in (1, 2)
            )
            for index, task in enumerate(tasks)
        },
    )
    fetch_tool = _FetchTool(fetch_spec)
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, fetch_tool),
        ),
        allow_bootstrap_fallback=False,
    )

    documents = await gatherer.gather_documents(_plan(*tasks))

    assert len(documents) == 6
    assert len(fetch_tool.requests) == 6
    assert sum(1 for result in gatherer.tool_results if result.request.tool_id == "web_search") == 4
    assert sum(1 for result in gatherer.tool_results if result.request.tool_id == "web_fetch") == 6
    assert [coverage.document_count for coverage in gatherer.coverage.tasks] == [2, 2, 1, 1]
    assert gatherer.coverage.tasks[2].errors == (
        "web_fetch skipped: remaining scrapes are reserved for later research tasks",
    )
    final_coverage = gatherer.coverage.tasks[-1]
    assert final_coverage.status is ResearchTaskStatus.DEGRADED
    assert final_coverage.attempted_tool_ids == ("web_search", "web_fetch")
    assert final_coverage.errors == ("web_fetch skipped: run scrape limit of 6 reached",)


async def test_gatherer_caps_searches_at_four() -> None:
    search_spec = _search_spec()
    direct_spec = ToolSpec(
        tool_id="official_record",
        domain="official",
        aliases=("record",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )
    tasks = tuple(_task(f"task-{index}", SourcePriority.SECONDARY) for index in range(5))
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: (_search_excerpt(f"https://host-{index}.example/report", rank=1),)
            for index, task in enumerate(tasks)
        },
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, direct_spec)),
            tools=(discovery_tool, _DirectTool(direct_spec)),
        ),
        allow_bootstrap_fallback=False,
    )

    documents = await gatherer.gather_documents(
        _plan(*(task.model_copy(update={"tool_domains": ("web", "official")}) for task in tasks))
    )

    assert len(documents) == 5
    assert len(gatherer.tool_results) == 9
    assert sum(result.request.tool_id == "web_search" for result in gatherer.tool_results) == 4
    final_coverage = gatherer.coverage.tasks[-1]
    assert final_coverage.status is ResearchTaskStatus.DEGRADED
    assert final_coverage.attempted_tool_ids == ("official_record",)
    assert final_coverage.errors == ("web_search skipped: run search limit of 4 reached",)


async def test_gatherer_preserves_failed_fetch_and_reports_failed_coverage() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(
                _DiscoveryTool(
                    search_spec,
                    {"task": (_search_excerpt("https://example.test/report", rank=1),)},
                ),
                _FailingFetchTool(fetch_spec),
            ),
        ),
        allow_bootstrap_fallback=False,
    )

    with pytest.raises(ResearchGatheringError, match="no source documents"):
        await gatherer.gather_documents(_plan(_task("task", SourcePriority.SECONDARY)))

    assert [result.request.tool_id for result in gatherer.tool_results] == [
        "web_search",
        "web_fetch",
    ]
    assert not gatherer.tool_results[-1].succeeded
    coverage = gatherer.coverage.tasks[0]
    assert coverage.status is ResearchTaskStatus.FAILED
    assert coverage.attempted_tool_ids == ("web_search", "web_fetch")
    assert coverage.successful_tool_ids == ("web_search",)
    assert coverage.errors == ("web_fetch failed with RuntimeError: tool execution failed",)


async def test_gatherer_reports_exhausted_price_blind_evidence() -> None:
    search_spec = _search_spec()
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec,)),
            tools=(_RejectedCleanEvidenceTool(search_spec),),
        ),
        allow_bootstrap_fallback=False,
    )

    with pytest.raises(InsufficientCleanEvidenceError, match="insufficient_clean_evidence"):
        await gatherer.gather_documents(_plan(_task("task", SourcePriority.PRIMARY)))


async def test_gatherer_reserves_character_share_for_later_tasks() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = tuple(_task(f"task-{index}", SourcePriority.SECONDARY) for index in range(4))
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: (
                _search_excerpt(
                    f"https://content-{index}.example/report",
                    rank=1,
                ),
            )
            for index, task in enumerate(tasks)
        },
    )
    fetch_tool = _FetchTool(fetch_spec, content=lambda url: (url * 2_000)[:35_000])
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, fetch_tool),
        ),
        allow_bootstrap_fallback=False,
    )

    documents = await gatherer.gather_documents(_plan(*tasks))

    assert len(fetch_tool.requests) == 4
    assert [len(document.content) for document in documents] == [20_000] * 4
    assert sum(len(document.content) for document in documents) == 80_000
    assert all(document.metadata["gathering_truncated"] is True for document in documents)
    fetch_results = tuple(
        result for result in gatherer.tool_results if result.request.tool_id == "web_fetch"
    )
    assert len(fetch_results[-1].payload.documents[0].content) == 35_000
    assert all(
        coverage.errors == ("web_fetch page content truncated at the run document character limit",)
        for coverage in gatherer.coverage.tasks
    )


async def test_last_task_gets_evidence_when_every_page_fills_the_page_cap() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = (
        _task("resolution", SourcePriority.PRIMARY),
        _task("base_rates", SourcePriority.SECONDARY),
        _task("current_state", SourcePriority.PRIMARY),
        _task("counterevidence", SourcePriority.SECONDARY),
    )
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: tuple(
                _search_excerpt(f"https://{task.task_id}-{rank}.example/page", rank=rank)
                for rank in (1, 2)
            )
            for task in tasks
        },
    )
    fetch_tool = _FetchTool(fetch_spec, content=lambda url: (url * 1_000)[:20_000])
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, fetch_tool),
        ),
        allow_bootstrap_fallback=False,
    )

    documents = await gatherer.gather_documents(_plan(*tasks))

    coverage = {entry.task_id: entry for entry in gatherer.coverage.tasks}
    assert all(entry.document_count == 1 for entry in coverage.values())
    assert [len(document.content) for document in documents] == [20_000] * 4
    assert coverage["counterevidence"].status is ResearchTaskStatus.COMPLETED
    assert coverage["base_rates"].status is ResearchTaskStatus.COMPLETED
    assert coverage["resolution"].errors == (
        "web_fetch page content omitted because the run document character limit was reached",
    )
    assert len(fetch_tool.requests) == 6
    assert [entry.task_id for entry in gatherer.coverage.tasks] == [task.task_id for task in tasks]


def _default_plan_tasks() -> tuple[ResearchTask, ...]:
    return (
        _task("resolution", SourcePriority.PRIMARY),
        _task("base_rates", SourcePriority.SECONDARY),
        _task("current_state", SourcePriority.PRIMARY),
        _task("counterevidence", SourcePriority.SECONDARY),
    )


async def _gather_sized_pages(
    sizes: dict[str, int],
) -> tuple[tuple[SourceDocument, ...], ResearchDocumentGatherer]:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = _default_plan_tasks()
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: tuple(
                _search_excerpt(f"https://{task.task_id}-{rank}.example/page", rank=rank)
                for rank in (1, 2)
            )
            for task in tasks
        },
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(
                discovery_tool,
                _FetchTool(
                    fetch_spec,
                    content=lambda url: (url * 2_000)[: sizes[url.split("//")[1].split(".")[0]]],
                ),
            ),
        ),
        allow_bootstrap_fallback=False,
    )
    return await gatherer.gather_documents(_plan(*tasks)), gatherer


@pytest.mark.parametrize(
    "sizes",
    (
        dict.fromkeys(
            (
                "resolution-1",
                "resolution-2",
                "current_state-1",
                "current_state-2",
                "base_rates-1",
                "counterevidence-1",
            ),
            12_000,
        ),
        {
            "resolution-1": 15_000,
            "resolution-2": 10_000,
            "current_state-1": 10_000,
            "current_state-2": 10_000,
            "base_rates-1": 10_000,
            "counterevidence-1": 10_000,
        },
        {
            "resolution-1": 20_000,
            "resolution-2": 20_000,
            "current_state-1": 20_000,
            "current_state-2": 12_000,
            "base_rates-1": 4_000,
            "counterevidence-1": 4_000,
        },
    ),
)
async def test_pages_that_fit_the_run_budget_are_admitted_whole(sizes: dict[str, int]) -> None:
    documents, gatherer = await _gather_sized_pages(sizes)

    assert sorted(len(document.content) for document in documents) == sorted(sizes.values())
    assert not any(document.metadata.get("gathering_truncated") for document in documents)
    assert all(entry.status is ResearchTaskStatus.COMPLETED for entry in gatherer.coverage.tasks)


async def test_overflowing_run_secures_every_task_first_page() -> None:
    sizes = dict.fromkeys(
        (
            "resolution-1",
            "resolution-2",
            "current_state-1",
            "current_state-2",
            "base_rates-1",
            "counterevidence-1",
        ),
        18_000,
    )

    documents, gatherer = await _gather_sized_pages(sizes)

    assert sum(len(document.content) for document in documents) == 80_000
    coverage = {entry.task_id: entry for entry in gatherer.coverage.tasks}
    assert coverage["counterevidence"].status is ResearchTaskStatus.COMPLETED
    assert coverage["base_rates"].status is ResearchTaskStatus.COMPLETED
    assert coverage["resolution"].document_count == 2
    assert coverage["resolution"].errors == (
        "web_fetch page content truncated at the run document character limit",
    )
    assert coverage["current_state"].document_count == 1
    assert coverage["current_state"].errors == (
        "web_fetch page content omitted because the run document character limit was reached",
    )


async def test_search_is_skipped_when_no_fetch_capacity_remains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gathering, "MAX_SCRAPE_REQUESTS_PER_RUN", 1)
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = tuple(_task(f"task-{index}", SourcePriority.PRIMARY) for index in range(2))
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: (_search_excerpt(f"https://{task.task_id}.example/page", rank=1),)
            for task in tasks
        },
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, _FetchTool(fetch_spec)),
        ),
        allow_bootstrap_fallback=False,
    )

    await gatherer.gather_documents(_plan(*tasks))

    assert [request.task_id for request in discovery_tool.requests] == ["task-0"]
    assert gatherer.coverage.tasks[1].status is ResearchTaskStatus.FAILED
    assert gatherer.coverage.tasks[1].errors == (
        "web_search skipped: run scrape limit of 1 reached",
    )


async def test_primary_tasks_run_before_secondary_tasks_exhaust_searches() -> None:
    search_spec = _search_spec()
    fetch_spec = _fetch_spec()
    tasks = (
        *(_task(f"secondary-{index}", SourcePriority.SECONDARY) for index in range(4)),
        _task("primary-last", SourcePriority.PRIMARY),
    )
    discovery_tool = _DiscoveryTool(
        search_spec,
        {
            task.task_id: (_search_excerpt(f"https://{task.task_id}.example/page", rank=1),)
            for task in tasks
        },
    )
    gatherer = ResearchDocumentGatherer(
        ToolExecutor(
            registry=ToolRegistry((search_spec, fetch_spec)),
            tools=(discovery_tool, _FetchTool(fetch_spec)),
        ),
        allow_bootstrap_fallback=False,
    )

    await gatherer.gather_documents(_plan(*tasks))

    assert discovery_tool.requests[0].task_id == "primary-last"
    coverage = {entry.task_id: entry for entry in gatherer.coverage.tasks}
    assert coverage["primary-last"].status is ResearchTaskStatus.COMPLETED
    assert coverage["secondary-3"].errors == ("web_search skipped: run search limit of 4 reached",)
    assert gatherer.coverage.tasks[-1].task_id == "primary-last"


class _DiscoveryTool:
    def __init__(
        self,
        spec: ToolSpec,
        documents_by_task: dict[str, tuple[SourceDocument, ...]],
    ) -> None:
        self.spec = spec
        self._documents_by_task = documents_by_task
        self.requests: list[ToolRequest] = []

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        self.requests.append(request)
        task_id = request.task_id or ""
        return ToolResultPayload(
            documents=self._documents_by_task[task_id],
            raw_output={"provider": "firecrawl", "estimated_credits": 2},
        )


class _FetchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        content: Callable[[str], str] | None = None,
    ) -> None:
        self.spec = spec
        self.requests: list[ToolRequest] = []
        self._content = content or (lambda url: f"page content from {url}")

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        self.requests.append(request)
        url = request.parameters.get("url")
        if not isinstance(url, str):
            raise ValueError("fetch test request requires a URL")
        return ToolResultPayload(
            documents=(
                SourceDocument(
                    uri=url,
                    content=self._content(url),
                    publisher="example",
                    metadata={"retrieval_kind": "page_content"},
                ),
            ),
            raw_output={"provider": "firecrawl", "estimated_credits": 1},
        )


class _DirectTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        return ToolResultPayload(
            documents=(
                SourceDocument(
                    uri=f"official://{request.task_id}",
                    content="structured official record",
                    publisher="official",
                ),
            ),
            raw_output={"provider": "official"},
        )


class _FailingFetchTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        raise RuntimeError("scrape unavailable")


class _RejectedCleanEvidenceTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        raise CleanEvidenceRejectedError("provider returned market odds")


def _search_excerpt(url: str, *, rank: int) -> SourceDocument:
    return SourceDocument(
        uri=url,
        content=f"search excerpt for {url}",
        publisher="search",
        metadata={"retrieval_kind": "search_excerpt", "rank": rank},
    )


def _search_spec() -> ToolSpec:
    return ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web", "search"),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )


def _fetch_spec() -> ToolSpec:
    return ToolSpec(
        tool_id="web_fetch",
        domain="retrieval",
        aliases=("fetch", "document"),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=0,
    )


def _task(
    task_id: str,
    priority: SourcePriority,
    *,
    tool_domains: tuple[str, ...] = ("web",),
) -> ResearchTask:
    return ResearchTask(
        task_id=task_id,
        question=f"Research {task_id}",
        priority=priority,
        tool_domains=tool_domains,
        dedup_key=f"market:{task_id}",
    )


def _plan(*tasks: ResearchTask) -> ResearchPlan:
    return ResearchPlan(market_ticker="MARKET", tasks=tasks)
