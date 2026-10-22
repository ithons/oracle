from __future__ import annotations

from dataclasses import dataclass, field
from urllib.parse import urlparse

from oracle.core.hashing import sha256_text
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase
from oracle.evidence.schemas import (
    ResearchCoverage,
    ResearchTaskCoverage,
    ResearchTaskStatus,
)
from oracle.market.quarantine import assert_price_blind
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.research.source_cache import SourceDocument
from oracle.tools.executor import PostReceiptPriceLeakageError, ToolExecutor
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolCostCeilingError, ToolExecutionResult, ToolRequest
from oracle.tools.web import FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS

_WEB_FETCH_TOOL_ID = "web_fetch"
_SEARCH_EXCERPT_KIND = "search_excerpt"
_MARKET_TITLE_CONTEXT_MARKER = " Market title: "
_PROPOSITION_CONTEXT_MARKER = ". Proposition: "
MAX_SEARCH_REQUESTS_PER_RUN = 4
MAX_SCRAPE_REQUESTS_PER_RUN = 6
MAX_SCRAPED_CHARACTERS_PER_RUN = 80_000


class ResearchGatheringError(RuntimeError):
    pass


class InsufficientCleanEvidenceError(ResearchGatheringError):
    pass


@dataclass
class _RetrievalBudget:
    """Run-wide scrape budget with one scrape reserved for each later task.

    Characters are not budgeted here: page sizes are unknown until a page is
    scraped, so _allocate_scraped_characters applies the character budget once
    every scrape has finished.
    """

    seen_hosts: set[str] = field(default_factory=set)
    search_count: int = 0
    scrape_count: int = 0
    task_scrape_ceiling: int = MAX_SCRAPE_REQUESTS_PER_RUN

    def begin_task(self, *, later_task_count: int) -> None:
        searches_left_after = max(MAX_SEARCH_REQUESTS_PER_RUN - self.search_count - 1, 0)
        scrapes_left_after = max(MAX_SCRAPE_REQUESTS_PER_RUN - self.scrape_count - 1, 0)
        reserved_tasks = min(later_task_count, searches_left_after, scrapes_left_after)
        self.task_scrape_ceiling = MAX_SCRAPE_REQUESTS_PER_RUN - reserved_tasks

    def fetch_capacity_error(self) -> str | None:
        if self.scrape_count >= MAX_SCRAPE_REQUESTS_PER_RUN:
            return f"run scrape limit of {MAX_SCRAPE_REQUESTS_PER_RUN} reached"
        if self.scrape_count >= self.task_scrape_ceiling:
            return "remaining scrapes are reserved for later research tasks"
        return None


@dataclass
class _GatheredDocument:
    document: SourceDocument
    scraped: bool
    admitted: bool = True


@dataclass
class _GatheredTask:
    task_id: str
    entries: list[_GatheredDocument]
    attempted_tool_ids: tuple[str, ...]
    successful_tool_ids: list[str]
    errors: list[str]
    bootstrap_used: bool

    def documents(self) -> list[SourceDocument]:
        return [entry.document for entry in self.entries if entry.admitted]

    def coverage(self) -> ResearchTaskCoverage:
        documents = self.documents()
        successful_tool_ids = tuple(
            tool_id
            for tool_id in self.successful_tool_ids
            if tool_id != _WEB_FETCH_TOOL_ID
            or any(entry.scraped and entry.admitted for entry in self.entries)
        )
        return ResearchTaskCoverage(
            task_id=self.task_id,
            status=(
                ResearchTaskStatus.DEGRADED
                if documents and (self.bootstrap_used or self.errors)
                else ResearchTaskStatus.COMPLETED
                if documents
                else ResearchTaskStatus.FAILED
            ),
            attempted_tool_ids=self.attempted_tool_ids,
            successful_tool_ids=successful_tool_ids,
            document_count=len(documents),
            errors=tuple(self.errors),
            bootstrap_used=self.bootstrap_used,
        )


class ResearchDocumentGatherer:
    def __init__(
        self,
        tool_executor: ToolExecutor | None = None,
        *,
        allow_bootstrap_fallback: bool = True,
    ) -> None:
        self._tool_executor = tool_executor
        self._allow_bootstrap_fallback = allow_bootstrap_fallback
        self._tool_results: list[ToolExecutionResult] = []
        self._coverage: ResearchCoverage | None = None

    @property
    def tool_results(self) -> tuple[ToolExecutionResult, ...]:
        return tuple(self._tool_results)

    @property
    def coverage(self) -> ResearchCoverage:
        if self._coverage is None:
            raise ResearchGatheringError("research coverage is unavailable before gathering")
        return self._coverage

    async def gather_documents(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        self._tool_results = []
        self._coverage = None
        if self._tool_executor is None:
            return self._bootstrap_or_raise(plan)

        gathered: list[_GatheredTask] = []
        retrieval_budget = _RetrievalBudget()
        fetch_spec = _available_web_fetch_spec(self._tool_executor)
        ordered_tasks = _execution_order(plan.tasks)
        for index, task in enumerate(ordered_tasks):
            retrieval_budget.begin_task(later_task_count=len(ordered_tasks) - index - 1)
            gathered.append(
                await self._gather_task(
                    plan=plan,
                    task=task,
                    fetch_spec=fetch_spec,
                    retrieval_budget=retrieval_budget,
                )
            )
        _allocate_scraped_characters(gathered)
        documents = [document for task in gathered for document in task.documents()]
        task_coverage = [task.coverage() for task in gathered]
        self._coverage = _coverage(_in_plan_order(plan.tasks, task_coverage))
        if documents:
            deduplicated = _deduplicate_documents(tuple(documents))
            assert_price_blind(deduplicated)
            return deduplicated
        return self._bootstrap_or_raise(plan)

    async def _gather_task(
        self,
        *,
        plan: ResearchPlan,
        task: ResearchTask,
        fetch_spec: ToolSpec | None,
        retrieval_budget: _RetrievalBudget,
    ) -> _GatheredTask:
        if self._tool_executor is None:
            raise ResearchGatheringError("research tool executor is unavailable")
        matched_specs = self._tool_executor.available_for_domains(
            task.tool_domains,
            ForecastPhase.BLIND,
        )
        specs = tuple(spec for spec in matched_specs if spec.tool_id != _WEB_FETCH_TOOL_ID)
        attempted_tool_ids: list[str] = []
        successful_tool_ids: list[str] = []
        task_documents: list[_GatheredDocument] = []
        errors: list[str] = []
        bootstrap_used = False
        retrieval_slots = _retrieval_limit(task.priority)

        if not matched_specs:
            errors.append("no registered blind-safe tools matched this task")
        elif not specs:
            errors.append("web_fetch requires a ranked web_search discovery result")

        for spec in specs:
            if (
                spec.tool_id == "web_search"
                and retrieval_budget.search_count >= MAX_SEARCH_REQUESTS_PER_RUN
            ):
                errors.append(
                    "web_search skipped: run search limit of "
                    f"{MAX_SEARCH_REQUESTS_PER_RUN} reached"
                )
                continue
            if spec.tool_id == "web_search" and (
                capacity_error := retrieval_budget.fetch_capacity_error()
            ) is not None:
                errors.append(f"web_search skipped: {capacity_error}")
                continue
            if spec.tool_id == "web_search":
                retrieval_budget.search_count += 1
            _append_unique(attempted_tool_ids, spec.tool_id)
            result = await self._execute_tool(
                _task_tool_request(plan=plan, task=task, spec=spec)
            )
            if not result.succeeded or not result.payload.documents:
                errors.append(_tool_failure_summary(result))
                continue

            _append_unique(successful_tool_ids, spec.tool_id)
            result_is_bootstrap = result.payload.raw_output.get("mode") == "bootstrap"
            bootstrap_used = bootstrap_used or result_is_bootstrap
            discovery_documents, direct_documents = _partition_discovery_documents(
                result.payload.documents
            )
            task_documents.extend(
                _GatheredDocument(
                    _with_execution_metadata(document, task=task, spec=spec, result=result),
                    scraped=False,
                )
                for document in direct_documents
            )
            if not discovery_documents or retrieval_slots == 0:
                continue

            (
                fetched_documents,
                fetch_errors,
                attempted_fetches,
                successful_fetches,
            ) = await self._retrieve_discovery_documents(
                plan=plan,
                task=task,
                discovery_result=result,
                discovery_documents=discovery_documents,
                fetch_spec=fetch_spec,
                retrieval_budget=retrieval_budget,
                retrieval_slots=retrieval_slots,
            )
            task_documents.extend(
                _GatheredDocument(document, scraped=True) for document in fetched_documents
            )
            errors.extend(fetch_errors)
            if attempted_fetches:
                _append_unique(attempted_tool_ids, _WEB_FETCH_TOOL_ID)
                retrieval_slots -= attempted_fetches
            if successful_fetches:
                _append_unique(successful_tool_ids, _WEB_FETCH_TOOL_ID)

        return _GatheredTask(
            task_id=task.task_id,
            entries=task_documents,
            attempted_tool_ids=tuple(attempted_tool_ids),
            successful_tool_ids=successful_tool_ids,
            errors=errors,
            bootstrap_used=bootstrap_used,
        )

    async def _retrieve_discovery_documents(
        self,
        *,
        plan: ResearchPlan,
        task: ResearchTask,
        discovery_result: ToolExecutionResult,
        discovery_documents: tuple[SourceDocument, ...],
        fetch_spec: ToolSpec | None,
        retrieval_budget: _RetrievalBudget,
        retrieval_slots: int,
    ) -> tuple[list[SourceDocument], list[str], int, int]:
        if self._tool_executor is None:
            raise ResearchGatheringError("research tool executor is unavailable")
        if fetch_spec is None:
            return (
                [],
                ["web_search returned discovery candidates but web_fetch is unavailable"],
                0,
                0,
            )

        documents: list[SourceDocument] = []
        errors: list[str] = []
        attempted_fetches = 0
        successful_fetches = 0
        duplicate_hosts = 0
        invalid_hosts = 0
        budget_error: str | None = None

        for rank, discovery_document in _ranked_discovery_documents(discovery_documents):
            if attempted_fetches >= retrieval_slots:
                break
            host = _normalized_http_host(discovery_document.uri)
            if host is None:
                invalid_hosts += 1
                continue
            if host in retrieval_budget.seen_hosts:
                duplicate_hosts += 1
                continue
            capacity_error = retrieval_budget.fetch_capacity_error()
            if capacity_error is not None:
                budget_error = f"web_fetch skipped: {capacity_error}"
                break

            retrieval_budget.seen_hosts.add(host)
            retrieval_budget.scrape_count += 1
            attempted_fetches += 1
            fetch_result = await self._execute_tool(
                _fetch_tool_request(
                    plan=plan,
                    task=task,
                    spec=fetch_spec,
                    discovery_result=discovery_result,
                    discovery_document=discovery_document,
                    rank=rank,
                )
            )
            if not fetch_result.succeeded or not fetch_result.payload.documents:
                errors.append(_tool_failure_summary(fetch_result))
                continue

            fetched_evidence = tuple(
                document
                for document in fetch_result.payload.documents
                if not _is_search_excerpt(document)
            )
            if not fetched_evidence:
                errors.append("web_fetch returned discovery excerpts instead of page content")
                continue
            admitted = tuple(document for document in fetched_evidence if document.content)
            if len(admitted) < len(fetched_evidence):
                errors.append("web_fetch returned an empty page document")
            if admitted:
                successful_fetches += 1
            documents.extend(
                _with_execution_metadata(
                    document,
                    task=task,
                    spec=fetch_spec,
                    result=fetch_result,
                )
                for document in admitted
            )

        if invalid_hosts:
            errors.append(
                f"web_search discarded {invalid_hosts} candidate(s) without a valid HTTP host"
            )
        if budget_error is not None:
            errors.append(budget_error)
        elif attempted_fetches == 0 and duplicate_hosts:
            errors.append("web_search candidates reused hosts already retrieved during this run")
        return documents, errors, attempted_fetches, successful_fetches

    async def _execute_tool(self, request: ToolRequest) -> ToolExecutionResult:
        if self._tool_executor is None:
            raise ResearchGatheringError("research tool executor is unavailable")
        try:
            result = await self._tool_executor.execute(request)
        except ToolCostCeilingError as exc:
            if exc.execution_result is not None:
                self._tool_results.append(exc.execution_result)
            raise
        except PostReceiptPriceLeakageError as exc:
            self._tool_results.append(exc.execution_result)
            raise
        self._tool_results.append(result)
        return result

    def _bootstrap_or_raise(self, plan: ResearchPlan) -> tuple[SourceDocument, ...]:
        if self._allow_bootstrap_fallback:
            fetched_at = utc_now()
            documents = tuple(
                document.model_copy(update={"fetched_at": fetched_at})
                for document in bootstrap_documents(plan)
            )
            prior_by_task = (
                {task.task_id: task for task in self._coverage.tasks}
                if self._coverage is not None
                else {}
            )
            self._coverage = _coverage(
                tuple(
                    _bootstrap_task_coverage(
                        task.task_id,
                        prior_by_task.get(task.task_id),
                    )
                    for task in plan.tasks
                )
            )
            assert_price_blind(documents)
            return documents
        if self._coverage is None:
            self._coverage = _coverage(
                tuple(
                    ResearchTaskCoverage(
                        task_id=task.task_id,
                        status=ResearchTaskStatus.FAILED,
                        document_count=0,
                        errors=("no research tool executor is configured",),
                    )
                    for task in plan.tasks
                )
            )
        failures = tuple(
            result
            for result in self._tool_results
            if not result.succeeded or not result.payload.documents
        )
        failure_summary = "; ".join(_tool_failure_summary(result) for result in failures[:8])
        if _clean_evidence_exhausted(failures):
            raise InsufficientCleanEvidenceError(
                "insufficient_clean_evidence: blind-safe alternatives were exhausted"
            )
        raise ResearchGatheringError(
            "live research produced no source documents"
            + (f": {failure_summary}" if failure_summary else "")
        )


def _clean_evidence_exhausted(failures: tuple[ToolExecutionResult, ...]) -> bool:
    markers = (
        "insufficientcleanevidence",
        "blind price quarantine",
        "no usable price-blind web results",
        "odds-bearing domains",
    )
    return any(
        result.error is not None
        and any(marker in result.error.lower() for marker in markers)
        for result in failures
    )


def bootstrap_documents(plan: ResearchPlan) -> tuple[SourceDocument, ...]:
    return tuple(
        SourceDocument(
            uri=f"local://research/{plan.market_ticker}/{task.dedup_key}",
            title=f"Synthetic smoke-test research for {task.dedup_key}",
            publisher="oracle",
            content=(
                "Synthetic smoke-test evidence only; no live source was queried: "
                f"{task.question}"
            ),
            credibility=0.45,
            metadata={"task_id": task.task_id, "dedup_key": task.dedup_key},
        )
        for task in plan.tasks
    )


def _deduplicate_documents(
    documents: tuple[SourceDocument, ...],
) -> tuple[SourceDocument, ...]:
    by_content: dict[str, SourceDocument] = {}
    aliases: dict[str, list[str]] = {}
    for document in documents:
        content_hash = sha256_text(document.content)
        scheme = urlparse(document.uri).scheme.lower()
        dedup_key = (
            content_hash
            if scheme in {"http", "https"}
            else f"{content_hash}:{document.uri}"
        )
        existing = by_content.get(dedup_key)
        if existing is None:
            by_content[dedup_key] = document
            aliases[dedup_key] = [document.uri]
            continue
        if document.uri not in aliases[dedup_key]:
            aliases[dedup_key].append(document.uri)
    return tuple(
        document.model_copy(
            update={
                "metadata": {
                    **document.metadata,
                    "content_hash": content_hash,
                    "source_aliases": aliases[dedup_key],
                }
            }
        )
        for dedup_key, document in by_content.items()
        for content_hash in (sha256_text(document.content),)
    )


def _available_web_fetch_spec(executor: ToolExecutor) -> ToolSpec | None:
    return next(
        (
            spec
            for spec in executor.available_for_domains(
                (_WEB_FETCH_TOOL_ID,),
                ForecastPhase.BLIND,
            )
            if spec.tool_id == _WEB_FETCH_TOOL_ID
        ),
        None,
    )


def _task_tool_request(
    *,
    plan: ResearchPlan,
    task: ResearchTask,
    spec: ToolSpec,
) -> ToolRequest:
    query = (
        _compiled_web_search_query(task.question, plan.market_ticker)
        if spec.tool_id == "web_search"
        else task.question
    )
    return ToolRequest(
        request_id=_tool_request_id(task.task_id, spec.tool_id),
        tool_id=spec.tool_id,
        phase=ForecastPhase.BLIND,
        query=query,
        task_id=task.task_id,
        dedup_key=task.dedup_key,
        freshness_required=task.freshness_required,
        parameters={
            "market_ticker": plan.market_ticker,
            "priority": task.priority.value,
        },
    )


def _compiled_web_search_query(task_question: str, market_ticker: str) -> str:
    normalized_question = " ".join(task_question.split())
    task_intent, marker, contextualized = normalized_question.partition(
        _MARKET_TITLE_CONTEXT_MARKER
    )
    if not marker:
        return _truncate_search_query(
            normalized_question,
            FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS,
        )
    market_title = ""
    market_title, _, _ = contextualized.partition(_PROPOSITION_CONTEXT_MARKER)

    query_base = task_intent
    if market_title and market_title.casefold() not in query_base.casefold():
        query_base = f"{query_base} {market_title}".strip()

    normalized_ticker = " ".join(market_ticker.split())
    ticker_is_redundant = normalized_ticker.casefold() in query_base.casefold()
    suffix = "" if ticker_is_redundant else normalized_ticker
    if not suffix:
        return _truncate_search_query(query_base, FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS)

    prefix_limit = FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS - len(suffix) - 1
    if prefix_limit <= 0:
        return _truncate_search_query(suffix, FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS)
    prefix = _truncate_search_query(query_base, prefix_limit)
    return f"{prefix} {suffix}".strip()


def _truncate_search_query(value: str, limit: int) -> str:
    if len(value) <= limit:
        return value
    candidate = value[:limit]
    word_boundary = candidate.rfind(" ")
    if word_boundary > 0:
        return candidate[:word_boundary]
    return candidate


def _fetch_tool_request(
    *,
    plan: ResearchPlan,
    task: ResearchTask,
    spec: ToolSpec,
    discovery_result: ToolExecutionResult,
    discovery_document: SourceDocument,
    rank: int,
) -> ToolRequest:
    return ToolRequest(
        request_id=_tool_request_id(
            task.task_id,
            spec.tool_id,
            discriminator=discovery_document.uri,
        ),
        tool_id=spec.tool_id,
        phase=ForecastPhase.BLIND,
        query=task.question,
        task_id=task.task_id,
        dedup_key=task.dedup_key,
        freshness_required=task.freshness_required,
        parameters={
            "url": discovery_document.uri,
            "market_ticker": plan.market_ticker,
            "priority": task.priority.value,
            "discovery_request_id": discovery_result.request.request_id,
            "discovery_rank": rank,
        },
    )


def _partition_discovery_documents(
    documents: tuple[SourceDocument, ...],
) -> tuple[tuple[SourceDocument, ...], tuple[SourceDocument, ...]]:
    discovery = tuple(document for document in documents if _is_search_excerpt(document))
    direct = tuple(document for document in documents if not _is_search_excerpt(document))
    return discovery, direct


def _is_search_excerpt(document: SourceDocument) -> bool:
    return document.metadata.get("retrieval_kind") == _SEARCH_EXCERPT_KIND


def _with_execution_metadata(
    document: SourceDocument,
    *,
    task: ResearchTask,
    spec: ToolSpec,
    result: ToolExecutionResult,
) -> SourceDocument:
    fetched_at = result.cache_created_at or utc_now()
    return document.model_copy(
        update={
            "fetched_at": document.fetched_at or fetched_at,
            "metadata": {
                **document.metadata,
                "task_id": task.task_id,
                "dedup_key": task.dedup_key,
                "tool_id": spec.tool_id,
                "tool_request_id": result.request.request_id,
                "tool_cache_key": result.cache_key,
                "tool_cache_hit": result.cached,
                "tool_cache_created_at": (
                    result.cache_created_at.isoformat()
                    if result.cache_created_at is not None
                    else None
                ),
                "tool_cache_expires_at": (
                    result.cache_expires_at.isoformat()
                    if result.cache_expires_at is not None
                    else None
                ),
            },
        }
    )


def _ranked_discovery_documents(
    documents: tuple[SourceDocument, ...],
) -> tuple[tuple[int, SourceDocument], ...]:
    ranked = (
        (_discovery_rank(document, fallback=index), index, document)
        for index, document in enumerate(documents, start=1)
    )
    return tuple((rank, document) for rank, _, document in sorted(ranked))


def _discovery_rank(document: SourceDocument, *, fallback: int) -> int:
    rank = document.metadata.get("rank")
    if isinstance(rank, int) and not isinstance(rank, bool) and rank > 0:
        return rank
    return fallback


def _normalized_http_host(uri: str) -> str | None:
    parsed = urlparse(uri)
    if parsed.scheme not in {"http", "https"} or parsed.hostname is None:
        return None
    host = parsed.hostname.lower().rstrip(".")
    return host.removeprefix("www.")


def _execution_order(tasks: tuple[ResearchTask, ...]) -> tuple[ResearchTask, ...]:
    """Run primary tasks first so the search budget cannot skip a primary task."""
    return tuple(
        sorted(tasks, key=lambda task: task.priority is not SourcePriority.PRIMARY)
    )


def _in_plan_order(
    tasks: tuple[ResearchTask, ...],
    coverage: list[ResearchTaskCoverage],
) -> tuple[ResearchTaskCoverage, ...]:
    by_task = {entry.task_id: entry for entry in coverage}
    return tuple(by_task[task.task_id] for task in tasks)


def _retrieval_limit(priority: SourcePriority) -> int:
    return 2 if priority is SourcePriority.PRIMARY else 1


def _allocate_scraped_characters(tasks: list[_GatheredTask]) -> None:
    """Apply the run character budget once every page size is known.

    A run whose pages fit keeps every page whole. An overflowing run first gives
    each task's first page up to an equal share, so plan order cannot starve a
    later task, then spends what remains on pages in execution order.
    """
    scraped = [entry for task in tasks for entry in task.entries if entry.scraped]
    if sum(len(entry.document.content) for entry in scraped) <= MAX_SCRAPED_CHARACTERS_PER_RUN:
        return
    leading = [
        first
        for task in tasks
        if (first := next((entry for entry in task.entries if entry.scraped), None))
        is not None
    ]
    share = MAX_SCRAPED_CHARACTERS_PER_RUN // len(leading)
    grants = {id(entry): min(len(entry.document.content), share) for entry in leading}
    remaining = MAX_SCRAPED_CHARACTERS_PER_RUN - sum(grants.values())
    for entry in scraped:
        granted = grants.get(id(entry), 0)
        extra = min(len(entry.document.content) - granted, remaining)
        grants[id(entry)] = granted + extra
        remaining -= extra
    for task in tasks:
        for entry in task.entries:
            if entry.scraped:
                _apply_character_grant(task, entry, grants[id(entry)])


def _apply_character_grant(task: _GatheredTask, entry: _GatheredDocument, grant: int) -> None:
    document = entry.document
    if grant >= len(document.content):
        return
    if grant == 0:
        entry.admitted = False
        _append_unique(
            task.errors,
            "web_fetch page content omitted because the run document character limit "
            "was reached",
        )
        return
    entry.document = document.model_copy(
        update={
            "content": document.content[:grant],
            "metadata": {
                **document.metadata,
                "gathering_truncated": True,
                "gathering_original_characters": len(document.content),
                "gathering_character_limit": MAX_SCRAPED_CHARACTERS_PER_RUN,
            },
        }
    )
    _append_unique(
        task.errors,
        "web_fetch page content truncated at the run document character limit",
    )


def _tool_request_id(
    task_id: str,
    tool_id: str,
    *,
    discriminator: str | None = None,
) -> str:
    identity = f"{task_id}:{tool_id}"
    if discriminator is not None:
        identity = f"{identity}:{discriminator}"
    return f"toolreq_{sha256_text(identity)[:24]}"


def _append_unique(values: list[str], value: str) -> None:
    if value not in values:
        values.append(value)


def _tool_failure_summary(result: ToolExecutionResult) -> str:
    if result.error is not None:
        return f"{result.request.tool_id} failed with {result.error}"
    return f"{result.request.tool_id} returned no documents"


def _coverage(tasks: tuple[ResearchTaskCoverage, ...]) -> ResearchCoverage:
    return ResearchCoverage(
        tasks=tasks,
        degraded=any(task.status is not ResearchTaskStatus.COMPLETED for task in tasks),
    )


def _bootstrap_task_coverage(
    task_id: str,
    prior: ResearchTaskCoverage | None,
) -> ResearchTaskCoverage:
    return ResearchTaskCoverage(
        task_id=task_id,
        status=ResearchTaskStatus.DEGRADED,
        attempted_tool_ids=prior.attempted_tool_ids if prior is not None else (),
        successful_tool_ids=(),
        document_count=1,
        errors=(
            prior.errors if prior is not None else ("no research tool executor is configured",)
        ),
        bootstrap_used=True,
    )
