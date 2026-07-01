from __future__ import annotations

import json
import re
from html.parser import HTMLParser
from types import TracebackType
from urllib.parse import urlparse

import httpx

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class WebToolError(ValueError):
    pass


class WebFetchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        url = _request_url(request)
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(url, follow_redirects=True)
        response.raise_for_status()
        document = _document_from_response(response)
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "url": str(response.url),
                "status_code": response.status_code,
                "content_type": response.headers.get("content-type"),
                "fetched_at": utc_now().isoformat(),
            },
        )


class JsonWebSearchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        endpoint: str,
        api_key: str | None = None,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.spec = spec
        self._endpoint = endpoint
        self._api_key = api_key
        self._client = client
        self._timeout_seconds = timeout_seconds

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        max_results = _int_parameter(request.parameters.get("max_results"), default=5)
        headers = {"Authorization": f"Bearer {self._api_key}"} if self._api_key else {}
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(
                self._endpoint,
                params={"q": request.query, "max_results": max_results},
                headers=headers,
                follow_redirects=True,
            )
        response.raise_for_status()
        payload = response.json()
        documents = _documents_from_search_payload(payload, max_results=max_results)
        return ToolResultPayload(
            documents=documents,
            raw_output={
                "endpoint": self._endpoint,
                "status_code": response.status_code,
                "result_count": len(documents),
                "fetched_at": utc_now().isoformat(),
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
        self._owned = httpx.AsyncClient(timeout=self._timeout_seconds)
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


def _request_url(request: ToolRequest) -> str:
    explicit_url = request.parameters.get("url")
    if isinstance(explicit_url, str):
        return _validate_http_url(explicit_url)
    match = re.search(r"https?://\S+", request.query)
    if match is None:
        raise WebToolError("web_fetch requires a URL in request parameters or query")
    return _validate_http_url(match.group(0).rstrip(".,);]"))


def _validate_http_url(value: str) -> str:
    parsed = urlparse(value.strip())
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise WebToolError(f"unsupported web URL: {value}")
    return value.strip()


def _document_from_response(response: httpx.Response) -> SourceDocument:
    content_type = response.headers.get("content-type", "application/octet-stream").split(";")[0]
    publisher = response.url.host
    if "html" in content_type:
        parsed = _html_to_text(response.text)
        content = parsed.text
        title = parsed.title
    elif "json" in content_type:
        content = json.dumps(response.json(), sort_keys=True)
        title = str(response.url)
    else:
        content = response.text
        title = str(response.url)
    return SourceDocument(
        uri=str(response.url),
        title=title,
        publisher=publisher,
        content=content,
        content_type=content_type,
        credibility=0.65,
        metadata={
            "http_status": response.status_code,
            "fetched_by": "web_fetch",
        },
    )


def _documents_from_search_payload(
    payload: object,
    *,
    max_results: int,
) -> tuple[SourceDocument, ...]:
    if not isinstance(payload, dict):
        raise WebToolError("web_search response must be a JSON object")
    raw_results = payload.get("results")
    if not isinstance(raw_results, list):
        raise WebToolError("web_search response must contain a results list")
    documents: list[SourceDocument] = []
    for raw_result in raw_results[:max_results]:
        if not isinstance(raw_result, dict):
            continue
        uri = _first_str(raw_result, ("url", "link", "uri"))
        if uri is None:
            continue
        documents.append(
            SourceDocument(
                uri=_validate_http_url(uri),
                title=_first_str(raw_result, ("title", "name")),
                publisher=_first_str(raw_result, ("publisher", "source")),
                content=_first_str(raw_result, ("content", "snippet", "description")) or "",
                content_type="text/plain",
                credibility=0.6,
                metadata={
                    "fetched_by": "web_search",
                    "rank": len(documents) + 1,
                    "raw_result": _json_object(raw_result),
                },
            )
        )
    return tuple(documents)


def _first_str(payload: dict[object, object], keys: tuple[str, ...]) -> str | None:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _json_object(payload: dict[object, object]) -> dict[str, JsonValue]:
    return {str(key): _json_value(value) for key, value in payload.items()}


def _json_value(value: object) -> JsonValue:
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    return str(value)


def _int_parameter(value: JsonValue, *, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        return int(value)
    raise WebToolError(f"expected integer parameter, got {type(value).__name__}")


class _ParsedHtml:
    def __init__(self) -> None:
        self.title: str | None = None
        self.text = ""


class _HtmlTextParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._parts: list[str] = []
        self._title_parts: list[str] = []
        self._ignored_depth = 0
        self._in_title = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        del attrs
        if tag in {"script", "style", "noscript"}:
            self._ignored_depth += 1
        if tag == "title":
            self._in_title = True

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style", "noscript"} and self._ignored_depth:
            self._ignored_depth -= 1
        if tag == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        stripped = " ".join(data.split())
        if not stripped:
            return
        if self._in_title:
            self._title_parts.append(stripped)
        if self._ignored_depth == 0:
            self._parts.append(stripped)

    def parsed(self) -> _ParsedHtml:
        parsed = _ParsedHtml()
        parsed.title = " ".join(self._title_parts) or None
        parsed.text = "\n".join(self._parts)
        return parsed


def _html_to_text(html: str) -> _ParsedHtml:
    parser = _HtmlTextParser()
    parser.feed(html)
    return parser.parsed()
