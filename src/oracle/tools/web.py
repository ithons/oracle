from __future__ import annotations

import asyncio
import ipaddress
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import TracebackType
from urllib.parse import urlparse

import httpx

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.observability.provider_receipts import (
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderErrorCode,
    ProviderObservedUsage,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderTerminalMetadata,
    build_firecrawl_zero_dispatch_cancellation_receipt,
    provider_attempt_start_hash,
)
from oracle.providers.runtime import ProviderAttemptJournal, require_provider_journal
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import (
    CleanEvidenceRejectedError as CleanEvidenceRejectedMarker,
)
from oracle.tools.schemas import (
    ToolCostCeilingError,
    ToolProviderResponseError,
    ToolRequest,
    ToolResultPayload,
)

FIRECRAWL_SEARCH_ENDPOINT = "https://api.firecrawl.dev/v2/search"
FIRECRAWL_SCRAPE_ENDPOINT = "https://api.firecrawl.dev/v2/scrape"
FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS = 500
FIRECRAWL_DEFAULT_SEARCH_RESULTS = 5
FIRECRAWL_MAX_SEARCH_RESULTS = 10
FIRECRAWL_SEARCH_CREDIT_ESTIMATE = 2
FIRECRAWL_SCRAPE_CREDIT_ESTIMATE = 1

_FIRECRAWL_SERVER_TIMEOUT_MS = 15_000
_FIRECRAWL_SCRAPE_MAX_AGE_MS = 86_400_000
_FIRECRAWL_FRESH_SCRAPE_MAX_AGE_MS = 3_600_000
_BINARY_CONTENT_TYPE_PREFIXES = (
    "application/pdf",
    "application/octet-stream",
    "image/",
    "audio/",
    "video/",
)
_BASE64_RUN = re.compile(r"[A-Za-z0-9+/=]{1000,}")
_MAX_SCRAPE_CHARACTERS = 20_000
_PREDICTION_MARKET_DOMAINS = (
    "kalshi.com",
    "manifold.markets",
    "polymarket.com",
    "predictit.org",
)
_BOOKMAKER_AND_ODDS_DOMAINS = (
    "actionnetwork.com",
    "bet365.com",
    "betfair.com",
    "betmgm.com",
    "bovada.lv",
    "draftkings.com",
    "espnbet.com",
    "fanduel.com",
    "oddschecker.com",
    "pinnacle.com",
)
_BLIND_RESEARCH_BLOCKED_DOMAINS = tuple(
    sorted((*_PREDICTION_MARKET_DOMAINS, *_BOOKMAKER_AND_ODDS_DOMAINS))
)
# Firecrawl copies article:published_time into publishedTime and Dublin Core
# dates into dc* keys, and passes every other <meta> tag through under its own
# name, property or itemprop. Only tags that declare publication are trusted;
# modification times are recorded separately and never treated as publication.
_PUBLICATION_DATE_KEYS = (
    "publishedTime",
    "article:published_time",
    "og:article:published_time",
    "datePublished",
    "dcTermsCreated",
    "dcterms.created",
    "dcterms.issued",
    "dcDateCreated",
    "dc.date.created",
    "dc.date.issued",
    "dcDate",
    "dc.date",
    "citation_publication_date",
    "parsely-pub-date",
    "sailthru.date",
    "pubdate",
)
_MODIFICATION_DATE_KEYS = ("modifiedTime", "article:modified_time", "dateModified")
_PUBLICATION_CLOCK_SKEW = timedelta(minutes=5)
_EARLIEST_PUBLICATION_YEAR = 1990


class WebToolError(ValueError):
    pass


class CleanEvidenceRejectedError(CleanEvidenceRejectedMarker, WebToolError):
    pass


class FirecrawlResponseError(ToolProviderResponseError, WebToolError):
    """A safely redacted Firecrawl rejection with observed spend metadata."""


class FirecrawlCleanEvidenceRejectedError(ToolProviderResponseError, CleanEvidenceRejectedError):
    """Firecrawl answered correctly, but the blind quarantine refused the content."""


class FirecrawlSearchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        api_key: str,
        endpoint: str = FIRECRAWL_SEARCH_ENDPOINT,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        provider_journal: ProviderAttemptJournal | None = None,
    ) -> None:
        self.spec = spec
        self._api_key = _required_api_key(api_key)
        self._endpoint = endpoint
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._provider_journal = provider_journal

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        query = _search_query(request.query)
        limit = _search_result_limit(request.parameters.get("max_results"))
        body: dict[str, JsonValue] = {
            "query": query,
            "limit": limit,
            "sources": ["web"],
            "country": "US",
            "highlights": True,
            "ignoreInvalidURLs": True,
            "excludeDomains": list(_BLIND_RESEARCH_BLOCKED_DOMAINS),
            "timeout": _FIRECRAWL_SERVER_TIMEOUT_MS,
        }
        journal = require_provider_journal(self._provider_journal)
        return await _run_firecrawl(
            journal=journal,
            provider_operation=ProviderOperation.SEARCH,
            body=body,
            endpoint=self._endpoint,
            api_key=self._api_key,
            client=self._client,
            timeout_seconds=self._timeout_seconds,
            estimated_credits=FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
            credit_hint=lambda payload: _reported_credit_hint(payload),
            transform=lambda response, payload: _search_result_from_payload(
                response=response,
                payload=payload,
                limit=limit,
                endpoint=self._endpoint,
            ),
        )


class FirecrawlScrapeTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        api_key: str,
        endpoint: str = FIRECRAWL_SCRAPE_ENDPOINT,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        provider_journal: ProviderAttemptJournal | None = None,
    ) -> None:
        self.spec = spec
        self._api_key = _required_api_key(api_key)
        self._endpoint = endpoint
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._provider_journal = provider_journal

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        source_url = _targeted_scrape_url(request)
        body: dict[str, JsonValue] = {
            "url": source_url,
            "formats": ["markdown"],
            "onlyMainContent": True,
            "maxAge": (
                _FIRECRAWL_FRESH_SCRAPE_MAX_AGE_MS
                if request.freshness_required
                else _FIRECRAWL_SCRAPE_MAX_AGE_MS
            ),
            "timeout": _FIRECRAWL_SERVER_TIMEOUT_MS,
            "removeBase64Images": True,
            "blockAds": True,
            "parsers": [],
            "storeInCache": True,
        }
        journal = require_provider_journal(self._provider_journal)
        return await _run_firecrawl(
            journal=journal,
            provider_operation=ProviderOperation.SCRAPE,
            body=body,
            endpoint=self._endpoint,
            api_key=self._api_key,
            client=self._client,
            timeout_seconds=self._timeout_seconds,
            estimated_credits=FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
            credit_hint=_reported_scrape_credit_hint,
            transform=lambda response, payload: _scrape_result_from_payload(
                response=response,
                payload=payload,
                source_url=source_url,
                endpoint=self._endpoint,
            ),
        )


async def _run_firecrawl(
    *,
    journal: ProviderAttemptJournal,
    provider_operation: ProviderOperation,
    body: dict[str, JsonValue],
    endpoint: str,
    api_key: str,
    client: httpx.AsyncClient | None,
    timeout_seconds: float,
    estimated_credits: int,
    credit_hint: Callable[[dict[object, object]], int | None],
    transform: Callable[
        [httpx.Response, dict[object, object]],
        ToolResultPayload,
    ],
) -> ToolResultPayload:
    operation = provider_operation.value
    logical_request: JsonValue = {
        "provider": "firecrawl",
        "operation": operation,
        "request": body,
    }
    authority = journal.reserve_firecrawl(
        logical_request_hash=sha256_json(logical_request),
        operation=provider_operation,
    )
    start = authority.start
    attempt_id = start.identity.attempt_id
    response: httpx.Response | None = None
    reported_credits: int | None = None
    dispatch_started = False
    credit_signal_incomplete = True

    try:
        async with _client_context(client, timeout_seconds=timeout_seconds) as active_client:
            dispatch_started = True
            response = await active_client.post(
                endpoint,
                json=body,
                headers=_authorization_headers(api_key),
            )
        payload = _firecrawl_payload(
            response,
            operation=operation,
            estimated_credits=estimated_credits,
        )
        credit_signal_incomplete = _credit_signal_is_incomplete(
            payload,
            operation=provider_operation,
        )
        reported_credits = credit_hint(payload)
        _raise_if_credit_ceiling_exceeded(
            operation=operation,
            credits_used=reported_credits,
            estimated_credits=estimated_credits,
        )
        result = transform(response, payload)
    except asyncio.CancelledError:
        receipt = _firecrawl_cancellation_receipt(
            start,
            response=response,
            dispatch_started=dispatch_started,
            estimated_credits=estimated_credits,
        )
        journal.append_terminal(receipt)
        raise
    except CleanEvidenceRejectedError as exc:
        if response is None:
            raise
        journal.append_terminal(
            _firecrawl_response_receipt(
                start,
                terminal_status=ProviderTerminalStatus.SUCCEEDED,
                response=response,
                reported_credits=reported_credits,
                estimated_credits=estimated_credits,
                credit_signal_incomplete=credit_signal_incomplete,
            )
        )
        raise FirecrawlCleanEvidenceRejectedError(
            str(exc),
            provider="firecrawl",
            operation=operation,
            credits_used=reported_credits,
            estimated_credits=estimated_credits,
            provider_attempt_id=attempt_id,
        ) from exc
    except Exception as exc:
        error, error_code = _safe_firecrawl_error(
            exc,
            operation=operation,
            attempt_id=attempt_id,
            response=response,
            reported_credits=reported_credits,
            estimated_credits=estimated_credits,
        )
        receipt = _firecrawl_error_receipt(
            start,
            response=response,
            reported_credits=error.credits_used,
            estimated_credits=estimated_credits,
            error_code=error_code,
            credit_signal_incomplete=credit_signal_incomplete,
        )
        journal.append_terminal(receipt)
        raise error from exc

    result_credits = _optional_nonnegative_int(result.raw_output.get("credits_used"))
    receipt = _firecrawl_response_receipt(
        start,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        response=response,
        reported_credits=result_credits,
        estimated_credits=estimated_credits,
        provider_response_id_hash=_provider_response_id_hash(result),
    )
    journal.append_terminal(receipt)
    return result.model_copy(update={"provider_attempt_id": attempt_id})


def _firecrawl_cancellation_receipt(
    start: ProviderAttemptStart,
    *,
    response: httpx.Response | None,
    dispatch_started: bool,
    estimated_credits: int,
) -> ProviderAttemptReceipt:
    timestamp = _provider_terminal_timestamp(start)
    if not dispatch_started:
        return build_firecrawl_zero_dispatch_cancellation_receipt(
            start,
            cancelled_at=timestamp,
        )
    if response is not None:
        return _firecrawl_response_receipt(
            start,
            terminal_status=ProviderTerminalStatus.CANCELLED,
            response=response,
            reported_credits=None,
            estimated_credits=estimated_credits,
        )
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.CANCELLED,
        usage_status=ProviderUsageStatus.INCOMPLETE,
        observed_usage=ProviderObservedUsage(
            request_count_min=0,
            request_count_max=1,
            firecrawl_estimated_credits=estimated_credits,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=None,
        ),
        finished_at=timestamp,
        recorded_at=timestamp,
    )


def _firecrawl_error_receipt(
    start: ProviderAttemptStart,
    *,
    response: httpx.Response | None,
    reported_credits: int | None,
    estimated_credits: int,
    error_code: ProviderErrorCode,
    credit_signal_incomplete: bool,
) -> ProviderAttemptReceipt:
    if response is not None:
        return _firecrawl_response_receipt(
            start,
            terminal_status=ProviderTerminalStatus.ERROR,
            response=response,
            reported_credits=reported_credits,
            estimated_credits=estimated_credits,
            error_code=error_code,
            credit_signal_incomplete=credit_signal_incomplete,
        )
    timestamp = _provider_terminal_timestamp(start)
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.ERROR,
        usage_status=ProviderUsageStatus.INCOMPLETE,
        observed_usage=ProviderObservedUsage(
            request_count_min=0,
            request_count_max=1,
            firecrawl_estimated_credits=estimated_credits,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=None,
        ),
        finished_at=timestamp,
        recorded_at=timestamp,
        terminal_error_code=error_code,
    )


def _firecrawl_response_receipt(
    start: ProviderAttemptStart,
    *,
    terminal_status: ProviderTerminalStatus,
    response: httpx.Response,
    reported_credits: int | None,
    estimated_credits: int,
    error_code: ProviderErrorCode | None = None,
    provider_response_id_hash: str | None = None,
    credit_signal_incomplete: bool = False,
) -> ProviderAttemptReceipt:
    if credit_signal_incomplete:
        usage_status = ProviderUsageStatus.INCOMPLETE
        usage = ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_estimated_credits=estimated_credits,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=None,
        )
    elif reported_credits is None:
        usage_status = ProviderUsageStatus.ESTIMATED
        usage = ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_estimated_credits=estimated_credits,
            firecrawl_unresolved_credits_min=estimated_credits,
            firecrawl_unresolved_credits_max=estimated_credits,
        )
    else:
        usage_status = ProviderUsageStatus.EXACT
        usage = ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_reported_credits=reported_credits,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=0,
        )
    timestamp = _provider_terminal_timestamp(start)
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=terminal_status,
        usage_status=usage_status,
        observed_usage=usage,
        finished_at=timestamp,
        recorded_at=timestamp,
        terminal_error_code=error_code,
        metadata=RedactedProviderTerminalMetadata(
            http_status=response.status_code,
            provider_response_id_hash=provider_response_id_hash,
        ),
    )


def _credit_signal_is_incomplete(
    payload: dict[object, object],
    *,
    operation: ProviderOperation,
) -> bool:
    if operation is ProviderOperation.SEARCH:
        return _optional_nonnegative_int(payload.get("creditsUsed")) is None
    observed = [
        source.get("creditsUsed")
        for source, _ in _scrape_credit_sources(payload)
        if "creditsUsed" in source
    ]
    if not observed:
        return False
    parsed = [_optional_nonnegative_int(value) for value in observed]
    return any(value is None for value in parsed) or len(set(parsed)) != 1


def _provider_terminal_timestamp(start: ProviderAttemptStart) -> datetime:
    return max(utc_now(), start.recorded_at)


def _provider_response_id_hash(result: ToolResultPayload) -> str | None:
    response_id = result.raw_output.get("search_id")
    if not isinstance(response_id, str) or not response_id:
        return None
    return sha256_json({"provider": "firecrawl", "response_id": response_id})


def _safe_firecrawl_error(
    exc: Exception,
    *,
    operation: str,
    attempt_id: str,
    response: httpx.Response | None,
    reported_credits: int | None,
    estimated_credits: int,
) -> tuple[ToolProviderResponseError, ProviderErrorCode]:
    if isinstance(exc, ToolCostCeilingError):
        return (
            ToolCostCeilingError(
                str(exc),
                provider="firecrawl",
                operation=operation,
                credits_used=exc.credits_used,
                estimated_credits=estimated_credits,
                provider_attempt_id=attempt_id,
            ),
            ProviderErrorCode.COST_CEILING,
        )

    credits_used = (
        exc.credits_used
        if isinstance(exc, ToolProviderResponseError)
        else reported_credits
    )
    if isinstance(exc, httpx.HTTPError):
        message = f"Firecrawl {operation} request failed during transport"
        error_code = ProviderErrorCode.TRANSPORT
    elif isinstance(exc, (ToolProviderResponseError, WebToolError)):
        message = str(exc)
        error_code = _response_error_code(response)
    else:
        message = (
            f"Firecrawl {operation} response could not be safely processed"
            if response is not None
            else f"Firecrawl {operation} request failed before a response was observed"
        )
        error_code = (
            ProviderErrorCode.INTERNAL
            if response is None
            else ProviderErrorCode.INVALID_RESPONSE
        )
    return (
        FirecrawlResponseError(
            message,
            provider="firecrawl",
            operation=operation,
            credits_used=credits_used,
            estimated_credits=estimated_credits,
            provider_attempt_id=attempt_id,
        ),
        error_code,
    )


def _response_error_code(response: httpx.Response | None) -> ProviderErrorCode:
    if response is None:
        return ProviderErrorCode.INTERNAL
    if response.status_code == 401:
        return ProviderErrorCode.AUTHENTICATION
    if response.status_code == 403:
        return ProviderErrorCode.AUTHORIZATION
    if response.status_code == 429:
        return ProviderErrorCode.RATE_LIMIT
    if response.is_error:
        return ProviderErrorCode.HTTP
    return ProviderErrorCode.INVALID_RESPONSE


def _search_result_from_payload(
    *,
    response: httpx.Response,
    payload: dict[object, object],
    limit: int,
    endpoint: str,
) -> ToolResultPayload:
    _validate_firecrawl_response(response, payload, operation="search")
    data = _required_object(payload.get("data"), "Firecrawl search data")
    raw_results = data.get("web")
    if not isinstance(raw_results, list):
        raise WebToolError("Firecrawl search data.web must be a list")
    search_id = _required_text(payload.get("id"), "Firecrawl search id")
    credits_used = _required_nonnegative_int(
        payload.get("creditsUsed"),
        "Firecrawl search creditsUsed",
    )
    if credits_used > FIRECRAWL_SEARCH_CREDIT_ESTIMATE:
        raise ToolCostCeilingError(
            "Firecrawl search exceeded its authorized credit ceiling: "
            f"{credits_used} > {FIRECRAWL_SEARCH_CREDIT_ESTIMATE}",
            provider="firecrawl",
            operation="search",
            credits_used=credits_used,
            estimated_credits=FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
        )

    documents: list[SourceDocument] = []
    discarded_count = 0
    price_rejected_count = 0
    blocked_domain_count = 0
    for rank, raw_result in enumerate(raw_results[:limit], start=1):
        document, reason = _search_document(raw_result, rank=rank, search_id=search_id)
        if document is not None:
            documents.append(document)
        elif reason == "price_quarantine":
            price_rejected_count += 1
        elif reason == "prediction_market_domain":
            blocked_domain_count += 1
        else:
            discarded_count += 1
    if not documents:
        raise CleanEvidenceRejectedError("no usable price-blind web results")

    warning, warning_redacted = _safe_provider_warning(payload.get("warning"))
    fetched_at = utc_now().isoformat()
    return ToolResultPayload(
        documents=tuple(documents),
        raw_output={
            "provider": "firecrawl",
            "operation": "search",
            "endpoint": endpoint,
            "status_code": response.status_code,
            "search_id": search_id,
            "credits_used": credits_used,
            "estimated_credits": FIRECRAWL_SEARCH_CREDIT_ESTIMATE,
            "credit_cost_kind": "reported",
            "returned_result_count": len(raw_results),
            "usable_result_count": len(documents),
            "discarded_result_count": discarded_count,
            "blind_quarantine_rejected_result_count": price_rejected_count,
            "blocked_domain_result_count": blocked_domain_count,
            "warning": warning,
            "warning_redacted": warning_redacted,
            "fetched_at": fetched_at,
        },
    )


def _scrape_result_from_payload(
    *,
    response: httpx.Response,
    payload: dict[object, object],
    source_url: str,
    endpoint: str,
) -> ToolResultPayload:
    _validate_firecrawl_response(response, payload, operation="scrape")
    data = _required_object(payload.get("data"), "Firecrawl scrape data")
    credits_used = _reported_scrape_credits(payload, data)
    markdown = _required_text(data.get("markdown"), "Firecrawl scrape markdown")
    metadata = _optional_object(data.get("metadata"))
    final_url = _scrape_final_url(metadata, fallback=source_url)
    _reject_binary_scrape(metadata, markdown)
    truncated = len(markdown) > _MAX_SCRAPE_CHARACTERS
    content = markdown[:_MAX_SCRAPE_CHARACTERS]
    warning, warning_redacted = _safe_provider_warning(data.get("warning"))
    document_metadata = _scrape_metadata(
        metadata,
        source_url=source_url,
        final_url=final_url,
        truncated=truncated,
        warning=warning,
        warning_redacted=warning_redacted,
    )
    fetched_at = utc_now()
    published = _metadata_datetime(metadata, _PUBLICATION_DATE_KEYS, not_after=fetched_at)
    modified = _metadata_datetime(metadata, _MODIFICATION_DATE_KEYS, not_after=fetched_at)
    if published is not None:
        document_metadata["published_at_source"] = published[0]
    if modified is not None:
        document_metadata["provider_modified_at"] = modified[1].isoformat()
    document = SourceDocument(
        uri=final_url,
        title=_first_text(metadata, ("title",)),
        publisher=_hostname(final_url),
        content=content,
        content_type="text/markdown",
        published_at=published[1] if published is not None else None,
        fetched_at=fetched_at,
        credibility=0.5,
        metadata=document_metadata,
    )
    try:
        assert_price_blind(document)
    except PriceLeakageError as exc:
        raise CleanEvidenceRejectedError("blind price quarantine rejected page content") from exc

    return ToolResultPayload(
        documents=(document,),
        raw_output={
            "provider": "firecrawl",
            "operation": "scrape",
            "endpoint": endpoint,
            "status_code": response.status_code,
            "source_url": source_url,
            "final_url": final_url,
            "credits_used": credits_used,
            "estimated_credits": FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
            "credit_cost_kind": "reported" if credits_used is not None else "estimate",
            "warning": warning,
            "warning_redacted": warning_redacted,
            "truncated": truncated,
            "fetched_at": fetched_at.isoformat(),
        },
    )


class _ManagedAsyncClient:
    def __init__(self, client: httpx.AsyncClient | None, *, timeout_seconds: float) -> None:
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._owned: httpx.AsyncClient | None = None

    async def __aenter__(self) -> httpx.AsyncClient:
        if self._client is not None:
            return self._client
        self._owned = httpx.AsyncClient(
            timeout=self._timeout_seconds,
            trust_env=False,
        )
        return self._owned

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._owned is not None:
            await self._owned.aclose()


def _client_context(
    client: httpx.AsyncClient | None,
    *,
    timeout_seconds: float,
) -> _ManagedAsyncClient:
    return _ManagedAsyncClient(client, timeout_seconds=timeout_seconds)


def _authorization_headers(api_key: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }


def _required_api_key(value: str) -> str:
    key = value.strip()
    if not key:
        raise WebToolError("Firecrawl API key must not be empty")
    return key


def _search_query(value: str) -> str:
    query = value.strip()
    if not query:
        raise WebToolError("Firecrawl search query must not be empty")
    if len(query) > FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS:
        raise WebToolError(
            "Firecrawl search query must not exceed "
            f"{FIRECRAWL_SEARCH_QUERY_MAX_CHARACTERS} characters"
        )
    return query


def _search_result_limit(value: JsonValue) -> int:
    if value is None:
        return FIRECRAWL_DEFAULT_SEARCH_RESULTS
    if isinstance(value, bool) or not isinstance(value, int):
        raise WebToolError("Firecrawl max_results must be an integer")
    if not 1 <= value <= FIRECRAWL_MAX_SEARCH_RESULTS:
        raise WebToolError(
            f"Firecrawl max_results must be between 1 and {FIRECRAWL_MAX_SEARCH_RESULTS}"
        )
    return value


def _targeted_scrape_url(request: ToolRequest) -> str:
    value = request.parameters.get("url")
    if not isinstance(value, str):
        raise WebToolError("Firecrawl scrape requires an explicit URL parameter")
    return _validate_scrape_url(value)


def _validate_scrape_url(value: str) -> str:
    url = _validate_public_http_url(value)
    parsed = urlparse(url)
    host = parsed.hostname or ""
    if _blocked_research_host_reason(host) is not None:
        raise CleanEvidenceRejectedError("blocked odds-bearing domain")
    if parsed.path.lower().endswith(".pdf"):
        raise WebToolError("Firecrawl scrape refuses automatic PDF retrieval")
    return url


def _firecrawl_payload(
    response: httpx.Response,
    *,
    operation: str,
    estimated_credits: int,
) -> dict[object, object]:
    try:
        payload: object = response.json()
    except ValueError as exc:
        raise FirecrawlResponseError(
            f"Firecrawl {operation} returned invalid JSON with HTTP {response.status_code}",
            provider="firecrawl",
            operation=operation,
            credits_used=None,
            estimated_credits=estimated_credits,
        ) from exc
    if not isinstance(payload, dict):
        raise FirecrawlResponseError(
            f"Firecrawl {operation} response must be a JSON object",
            provider="firecrawl",
            operation=operation,
            credits_used=None,
            estimated_credits=estimated_credits,
        )
    return payload


def _validate_firecrawl_response(
    response: httpx.Response,
    payload: dict[object, object],
    *,
    operation: str,
) -> None:
    if response.is_error:
        raise WebToolError(
            f"Firecrawl {operation} failed with HTTP {response.status_code}"
        )
    if payload.get("success") is not True:
        raise WebToolError(f"Firecrawl {operation} response reported failure")


def _safe_provider_warning(value: object) -> tuple[str | None, bool]:
    text = _safe_provider_text(value)
    if text is None:
        return None, False
    try:
        assert_price_blind(text)
    except PriceLeakageError:
        return None, True
    return text, False


def _safe_provider_text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = " ".join(value.split())[:240]
    if not text:
        return None
    try:
        assert_price_blind(text)
    except PriceLeakageError:
        return None
    return text


def _search_document(
    raw_result: object,
    *,
    rank: int,
    search_id: str,
) -> tuple[SourceDocument | None, str | None]:
    if not isinstance(raw_result, dict):
        return None, "malformed"
    url_value = raw_result.get("url")
    if not isinstance(url_value, str):
        return None, "missing_url"
    try:
        url = _validate_public_http_url(url_value)
    except WebToolError:
        return None, "invalid_url"
    host = _hostname(url)
    blocked_reason = _blocked_research_host_reason(host)
    if blocked_reason is not None:
        return None, blocked_reason
    provider_metadata = _optional_object(raw_result.get("metadata"))
    description = _first_text(raw_result, ("description",)) or _first_text(
        provider_metadata,
        ("description",),
    )
    if description is None:
        return None, "missing_content"
    metadata: dict[str, JsonValue] = {
        "fetched_by": "firecrawl_search",
        "provider": "firecrawl",
        "retrieval_kind": "search_excerpt",
        "search_id": search_id,
        "rank": rank,
    }
    _copy_text(metadata, "category", raw_result.get("category"))
    _copy_int(metadata, "provider_position", raw_result.get("position"))
    _copy_int(metadata, "provider_status_code", provider_metadata.get("statusCode"))
    document = SourceDocument(
        uri=url,
        title=_first_text(raw_result, ("title",))
        or _first_text(provider_metadata, ("title",)),
        publisher=host,
        content=description,
        content_type="text/plain",
        credibility=0.5,
        metadata=metadata,
    )
    try:
        assert_price_blind(document)
    except PriceLeakageError:
        return None, "price_quarantine"
    return document, None


def _reject_binary_scrape(metadata: dict[object, object], markdown: str) -> None:
    """PDFs are refused by URL suffix before dispatch; this catches the rest.

    With parsers disabled, Firecrawl returns PDFs as base64, which is noise to
    extraction and would spend the task's character share.
    """
    content_type = (_first_text(metadata, ("contentType",)) or "").lower()
    if content_type.startswith(_BINARY_CONTENT_TYPE_PREFIXES):
        raise WebToolError("Firecrawl scrape refuses non-text page content")
    if markdown.startswith(("JVBERi0", "data:application/pdf")) or _BASE64_RUN.search(markdown):
        raise WebToolError("Firecrawl scrape refuses base64-encoded page content")


def _scrape_final_url(metadata: dict[object, object], *, fallback: str) -> str:
    for key in ("url", "sourceURL"):
        value = metadata.get(key)
        if not isinstance(value, str):
            continue
        return _validate_scrape_url(value)
    return fallback


def _scrape_metadata(
    provider_metadata: dict[object, object],
    *,
    source_url: str,
    final_url: str,
    truncated: bool,
    warning: str | None,
    warning_redacted: bool,
) -> dict[str, JsonValue]:
    metadata: dict[str, JsonValue] = {
        "fetched_by": "firecrawl_scrape",
        "provider": "firecrawl",
        "retrieval_kind": "page_content",
        "source_url": source_url,
        "final_url": final_url,
        "truncated": truncated,
        "warning": warning,
        "warning_redacted": warning_redacted,
    }
    _copy_text(metadata, "language", provider_metadata.get("language"))
    _copy_text(metadata, "provider_content_type", provider_metadata.get("contentType"))
    _copy_int(metadata, "provider_status_code", provider_metadata.get("statusCode"))
    _copy_int(metadata, "provider_num_pages", provider_metadata.get("numPages"))
    _copy_int(metadata, "provider_total_pages", provider_metadata.get("totalPages"))
    return metadata


def _metadata_datetime(
    metadata: dict[object, object],
    keys: tuple[str, ...],
    *,
    not_after: datetime,
) -> tuple[str, datetime] | None:
    for key in keys:
        for candidate in _metadata_text_values(metadata.get(key)):
            parsed = _parse_metadata_datetime(candidate)
            if parsed is not None and _plausible_publication_time(parsed, not_after=not_after):
                return key, parsed
    return None


def _metadata_text_values(value: object) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if isinstance(value, list):
        return tuple(item for item in value if isinstance(item, str))
    return ()


def _parse_metadata_datetime(value: str) -> datetime | None:
    text = value.strip()
    if not text or len(text) > 64:
        return None
    if len(text) == 10 and text[4] == "/" and text[7] == "/":
        text = text.replace("/", "-")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    # A date without an offset carries no zone; UTC is the documented reading.
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _plausible_publication_time(value: datetime, *, not_after: datetime) -> bool:
    return (
        value.year >= _EARLIEST_PUBLICATION_YEAR
        and value <= not_after + _PUBLICATION_CLOCK_SKEW
    )


def _validate_public_http_url(value: str) -> str:
    url = value.strip()
    parsed = urlparse(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise WebToolError("Firecrawl source URL must use HTTP or HTTPS")
    if parsed.username is not None or parsed.password is not None:
        raise WebToolError("Firecrawl source URL must not contain credentials")
    host = parsed.hostname
    if host is None:
        raise WebToolError("Firecrawl source URL must contain a hostname")
    normalized_host = host.lower().rstrip(".")
    if normalized_host == "localhost" or normalized_host.endswith((".localhost", ".local")):
        raise WebToolError("Firecrawl source URL must be publicly routable")
    try:
        address = ipaddress.ip_address(normalized_host)
    except ValueError:
        address = None
    if address is not None and not address.is_global:
        raise WebToolError("Firecrawl source URL must be publicly routable")
    try:
        port = parsed.port
    except ValueError as exc:
        raise WebToolError("Firecrawl source URL contains an invalid port") from exc
    if port not in {None, 80, 443}:
        raise WebToolError("Firecrawl source URL must use a standard web port")
    return url


def _hostname(url: str) -> str:
    return (urlparse(url).hostname or "").lower().rstrip(".")


def _blocked_research_host_reason(host: str) -> str | None:
    normalized = host.lower().rstrip(".")
    if any(
        normalized == domain or normalized.endswith(f".{domain}")
        for domain in _PREDICTION_MARKET_DOMAINS
    ):
        return "prediction_market_domain"
    if any(
        normalized == domain or normalized.endswith(f".{domain}")
        for domain in _BOOKMAKER_AND_ODDS_DOMAINS
    ):
        return "bookmaker_or_odds_domain"
    return None


def _required_object(value: object, name: str) -> dict[object, object]:
    if not isinstance(value, dict):
        raise WebToolError(f"{name} must be an object")
    return value


def _optional_object(value: object) -> dict[object, object]:
    return value if isinstance(value, dict) else {}


def _required_text(value: object, name: str) -> str:
    text = _optional_text(value)
    if text is None:
        raise WebToolError(f"{name} must be a nonempty string")
    return text


def _optional_text(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    return text or None


def _first_text(payload: dict[object, object], keys: tuple[str, ...]) -> str | None:
    for key in keys:
        text = _optional_text(payload.get(key))
        if text is not None:
            return text
    return None


def _required_nonnegative_int(value: object, name: str) -> int:
    parsed = _optional_nonnegative_int(value)
    if parsed is None:
        raise WebToolError(f"{name} must be a nonnegative integer")
    return parsed


def _optional_nonnegative_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _reported_credit_hint(*sources: dict[object, object]) -> int | None:
    reported = tuple(
        parsed
        for source in sources
        if "creditsUsed" in source
        if (parsed := _optional_nonnegative_int(source.get("creditsUsed"))) is not None
    )
    return max(reported) if reported else None


def _reported_scrape_credit_hint(payload: dict[object, object]) -> int | None:
    return _reported_credit_hint(
        *(source for source, _ in _scrape_credit_sources(payload))
    )


def _scrape_credit_sources(
    payload: dict[object, object],
    data: dict[object, object] | None = None,
) -> tuple[tuple[dict[object, object], str], ...]:
    scrape_data = data if data is not None else _optional_object(payload.get("data"))
    metadata = _optional_object(scrape_data.get("metadata"))
    return (
        (payload, "Firecrawl scrape creditsUsed"),
        (scrape_data, "Firecrawl scrape data.creditsUsed"),
        (metadata, "Firecrawl scrape data.metadata.creditsUsed"),
    )


def _raise_if_credit_ceiling_exceeded(
    *,
    operation: str,
    credits_used: int | None,
    estimated_credits: int,
) -> None:
    if credits_used is None or credits_used <= estimated_credits:
        return
    raise ToolCostCeilingError(
        f"Firecrawl {operation} exceeded its authorized credit ceiling: "
        f"{credits_used} > {estimated_credits}",
        provider="firecrawl",
        operation=operation,
        credits_used=credits_used,
        estimated_credits=estimated_credits,
    )


def _reported_scrape_credits(
    payload: dict[object, object],
    data: dict[object, object],
) -> int | None:
    reported: list[int] = []
    invalid_label: str | None = None
    for source, label in _scrape_credit_sources(payload, data):
        if "creditsUsed" not in source:
            continue
        parsed = _optional_nonnegative_int(source.get("creditsUsed"))
        if parsed is None:
            invalid_label = invalid_label or label
        else:
            reported.append(parsed)
    if not reported:
        if invalid_label is not None:
            raise WebToolError(f"{invalid_label} must be a nonnegative integer")
        return None
    credits_used = max(reported)
    if credits_used > FIRECRAWL_SCRAPE_CREDIT_ESTIMATE:
        raise ToolCostCeilingError(
            "Firecrawl scrape exceeded its authorized credit ceiling: "
            f"{credits_used} > {FIRECRAWL_SCRAPE_CREDIT_ESTIMATE}",
            provider="firecrawl",
            operation="scrape",
            credits_used=credits_used,
            estimated_credits=FIRECRAWL_SCRAPE_CREDIT_ESTIMATE,
        )
    if invalid_label is not None:
        raise WebToolError(f"{invalid_label} must be a nonnegative integer")
    if len(set(reported)) != 1:
        raise WebToolError("Firecrawl scrape returned conflicting creditsUsed values")
    return credits_used


def _copy_text(target: dict[str, JsonValue], key: str, value: object) -> None:
    text = _safe_provider_text(value)
    if text is not None:
        target[key] = text


def _copy_int(target: dict[str, JsonValue], key: str, value: object) -> None:
    parsed = _optional_nonnegative_int(value)
    if parsed is not None:
        target[key] = parsed
