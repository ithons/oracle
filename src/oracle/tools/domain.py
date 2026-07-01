from __future__ import annotations

import json
from types import TracebackType
from urllib.parse import quote

import httpx

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class DomainToolError(ValueError):
    pass


class WikipediaSummaryTool:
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
        title = _str_parameter(request.parameters.get("title"), default=request.query)
        lang = _str_parameter(request.parameters.get("lang"), default="en")
        url = f"https://{lang}.wikipedia.org/api/rest_v1/page/summary/{quote(title, safe='')}"
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(url, follow_redirects=True)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise DomainToolError("wikipedia_summary response must be a JSON object")
        document = _wikipedia_document(payload, api_url=str(response.url))
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "api_url": str(response.url),
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "title": title,
                "lang": lang,
            },
        )


class OpenMeteoForecastTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint: str = "https://api.open-meteo.com/v1/forecast",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint = endpoint

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        params = _open_meteo_params(request.parameters)
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(self._endpoint, params=params, follow_redirects=True)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise DomainToolError("open_meteo_weather response must be a JSON object")
        document = SourceDocument(
            uri=str(response.url),
            title=f"Open-Meteo forecast for {params['latitude']}, {params['longitude']}",
            publisher="open-meteo.com",
            content=json.dumps(payload, sort_keys=True),
            content_type="application/json",
            credibility=0.75,
            metadata={
                "fetched_by": "open_meteo_weather",
                "latitude": params["latitude"],
                "longitude": params["longitude"],
                "timezone": params.get("timezone", "UTC"),
            },
        )
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "endpoint": self._endpoint,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "parameters": _json_object(params),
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
        del exc_type, exc, traceback
        if self._owned is not None:
            await self._owned.aclose()


def _client_context(
    client: httpx.AsyncClient | None,
    *,
    timeout_seconds: float,
) -> _ManagedAsyncClient:
    return _ManagedAsyncClient(client, timeout_seconds=timeout_seconds)


def _wikipedia_document(payload: dict[object, object], *, api_url: str) -> SourceDocument:
    title = _first_str(payload, ("title", "displaytitle")) or "Wikipedia summary"
    extract = _first_str(payload, ("extract", "description")) or json.dumps(payload, sort_keys=True)
    page_url = _wikipedia_page_url(payload) or api_url
    return SourceDocument(
        uri=page_url,
        title=title,
        publisher="wikipedia.org",
        content=extract,
        content_type="text/plain",
        credibility=0.65,
        metadata={
            "fetched_by": "wikipedia_summary",
            "api_url": api_url,
            "page_id": _json_value(payload.get("pageid")),
            "wikibase_item": _json_value(payload.get("wikibase_item")),
        },
    )


def _wikipedia_page_url(payload: dict[object, object]) -> str | None:
    raw_urls = payload.get("content_urls")
    if not isinstance(raw_urls, dict):
        return None
    desktop = raw_urls.get("desktop")
    if not isinstance(desktop, dict):
        return None
    page = desktop.get("page")
    return page if isinstance(page, str) and page.strip() else None


def _open_meteo_params(parameters: dict[str, JsonValue]) -> dict[str, str | int | float]:
    params: dict[str, str | int | float] = {
        "latitude": _float_parameter(parameters.get("latitude"), name="latitude"),
        "longitude": _float_parameter(parameters.get("longitude"), name="longitude"),
        "timezone": _str_parameter(parameters.get("timezone"), default="UTC"),
    }
    current = _series_parameter(parameters.get("current"), name="current")
    hourly = _series_parameter(parameters.get("hourly"), name="hourly")
    daily = _series_parameter(parameters.get("daily"), name="daily")
    if current is not None:
        params["current"] = current
    if hourly is not None:
        params["hourly"] = hourly
    params["daily"] = daily or (
        "temperature_2m_max,temperature_2m_min,"
        "precipitation_probability_max,wind_speed_10m_max"
    )
    forecast_days = parameters.get("forecast_days")
    if forecast_days is not None:
        params["forecast_days"] = _int_parameter(forecast_days, name="forecast_days")
    return params


def _str_parameter(value: JsonValue, *, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str) and value.strip():
        return value.strip()
    raise DomainToolError(f"expected string parameter, got {type(value).__name__}")


def _float_parameter(value: JsonValue, *, name: str) -> float:
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError as exc:
            raise DomainToolError(f"invalid numeric parameter: {name}") from exc
    raise DomainToolError(f"missing numeric parameter: {name}")


def _int_parameter(value: JsonValue, *, name: str) -> int:
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError as exc:
            raise DomainToolError(f"invalid integer parameter: {name}") from exc
    raise DomainToolError(f"missing integer parameter: {name}")


def _series_parameter(value: JsonValue, *, name: str) -> str | None:
    if value is None:
        return None
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, list):
        parts = [item.strip() for item in value if isinstance(item, str) and item.strip()]
        if parts:
            return ",".join(parts)
    raise DomainToolError(f"expected string or string list parameter: {name}")


def _first_str(payload: dict[object, object], keys: tuple[str, ...]) -> str | None:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _json_object(payload: dict[str, str | int | float]) -> dict[str, JsonValue]:
    return {key: _json_value(value) for key, value in payload.items()}


def _json_value(value: object) -> JsonValue:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    return str(value)
