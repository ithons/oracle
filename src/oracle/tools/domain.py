from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime
from email.utils import parsedate_to_datetime
from html import unescape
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
        titles = _wikipedia_titles(request)
        lang = _str_parameter(request.parameters.get("lang"), default="en")
        documents: list[SourceDocument] = []
        status_codes: dict[str, int] = {}
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            for title in titles:
                url = (
                    f"https://{lang}.wikipedia.org/api/rest_v1/page/summary/"
                    f"{quote(title, safe='')}"
                )
                response = await client.get(
                    url,
                    headers={"User-Agent": "oracle-forecasting personal research"},
                    follow_redirects=True,
                )
                response.raise_for_status()
                status_codes[title] = response.status_code
                payload = response.json()
                if not isinstance(payload, dict):
                    raise DomainToolError("wikipedia_summary response must be a JSON object")
                documents.append(_wikipedia_document(payload, api_url=str(response.url)))
        return ToolResultPayload(
            documents=tuple(documents),
            raw_output={
                "api_url": documents[0].metadata.get("api_url") if documents else None,
                "status_code": next(iter(status_codes.values())) if status_codes else None,
                "status_codes": status_codes,
                "fetched_at": utc_now().isoformat(),
                "title": titles[0],
                "titles": list(titles),
                "lang": lang,
            },
        )


def _wikipedia_titles(request: ToolRequest) -> tuple[str, ...]:
    explicit_title = request.parameters.get("title")
    if isinstance(explicit_title, str) and explicit_title.strip():
        return (explicit_title.strip(),)
    return _default_wikipedia_titles(request.query)


def _default_wikipedia_titles(query: str) -> tuple[str, ...]:
    primary = _default_wikipedia_title(query)
    normalized = query.lower()
    titles = [primary]
    if "gavin newsom" in normalized:
        titles.append("Gavin Newsom")
    if (
        "democratic" in normalized
        and (
            "primary" in normalized
            or "nomination" in normalized
            or ("gavin newsom" in normalized and "presidential" in normalized)
        )
    ):
        titles.append("2028 Democratic Party presidential primaries")
    if (
        "presidential election" in normalized
        and ("2028" in normalized or "next presidential election" in normalized)
    ):
        titles.append("2028 United States presidential election")
    return tuple(dict.fromkeys(titles))


class GoogleNewsRssTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint: str = "https://news.google.com/rss/search",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint = endpoint

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        max_results = _bounded_int_parameter(
            request.parameters.get("max_results"),
            default=5,
            min_value=1,
            max_value=20,
            name="max_results",
        )
        query = _google_news_query(request.query)
        params = {
            "q": query,
            "hl": "en-US",
            "gl": "US",
            "ceid": "US:en",
        }
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(
                self._endpoint,
                params=params,
                headers={"User-Agent": "oracle-forecasting personal research"},
                follow_redirects=True,
            )
        response.raise_for_status()
        documents = _google_news_documents(response.text, max_results=max_results)
        return ToolResultPayload(
            documents=documents,
            raw_output={
                "endpoint": self._endpoint,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "query": query,
                "result_count": len(documents),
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
        params = _open_meteo_params(request)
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


class FederalRegisterSearchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint: str = "https://www.federalregister.gov/api/v1/documents.json",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint = endpoint

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        max_results = _bounded_int_parameter(
            request.parameters.get("max_results"),
            default=5,
            min_value=1,
            max_value=20,
            name="max_results",
        )
        params: dict[str, str | int] = {
            "conditions[term]": request.query,
            "per_page": max_results,
            "order": "newest",
        }
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(self._endpoint, params=params, follow_redirects=True)
        response.raise_for_status()
        payload = response.json()
        documents = _federal_register_documents(payload, max_results=max_results)
        return ToolResultPayload(
            documents=documents,
            raw_output={
                "endpoint": self._endpoint,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "result_count": len(documents),
            },
        )


class ArxivSearchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint: str = "https://export.arxiv.org/api/query",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint = endpoint

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        max_results = _bounded_int_parameter(
            request.parameters.get("max_results"),
            default=5,
            min_value=1,
            max_value=20,
            name="max_results",
        )
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(
                self._endpoint,
                params={
                    "search_query": f"all:{request.query}",
                    "start": 0,
                    "max_results": max_results,
                    "sortBy": "submittedDate",
                    "sortOrder": "descending",
                },
                follow_redirects=True,
            )
        response.raise_for_status()
        documents = _arxiv_documents(response.text, max_results=max_results)
        return ToolResultPayload(
            documents=documents,
            raw_output={
                "endpoint": self._endpoint,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "result_count": len(documents),
            },
        )


class SECCompanyFactsTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint_base: str = "https://data.sec.gov/api/xbrl/companyfacts",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint_base = endpoint_base.rstrip("/")

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        cik = _cik_parameter(request)
        concept = _optional_str_parameter(request.parameters.get("concept"))
        url = f"{self._endpoint_base}/CIK{cik}.json"
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(
                url,
                headers={"User-Agent": "oracle-forecasting personal research"},
                follow_redirects=True,
            )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise DomainToolError("sec_company_facts response must be a JSON object")
        return ToolResultPayload(
            documents=(
                _sec_company_facts_document(
                    payload,
                    api_url=str(response.url),
                    cik=cik,
                    requested_concept=concept,
                ),
            ),
            raw_output={
                "endpoint": self._endpoint_base,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "cik": cik,
                "concept": concept,
            },
        )


class ESPNScoreboardTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 20.0,
        endpoint_base: str = "https://site.api.espn.com/apis/site/v2/sports",
    ) -> None:
        self.spec = spec
        self._client = client
        self._timeout_seconds = timeout_seconds
        self._endpoint_base = endpoint_base.rstrip("/")

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        default_sport, default_league = _default_espn_sport_league(request.query)
        sport = _str_parameter(request.parameters.get("sport"), default=default_sport)
        league = _str_parameter(request.parameters.get("league"), default=default_league)
        max_events = _bounded_int_parameter(
            request.parameters.get("max_events"),
            default=25,
            min_value=1,
            max_value=100,
            name="max_events",
        )
        params: dict[str, str | int] = {"limit": max_events}
        dates = _optional_str_parameter(request.parameters.get("dates")) or _default_espn_dates(
            request.query
        )
        if dates is not None:
            params["dates"] = dates
        endpoint = f"{self._endpoint_base}/{sport}/{league}/scoreboard"
        async with _client_context(self._client, timeout_seconds=self._timeout_seconds) as client:
            response = await client.get(endpoint, params=params, follow_redirects=True)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict):
            raise DomainToolError("espn_scoreboard response must be a JSON object")
        document = SourceDocument(
            uri=str(response.url),
            title=f"ESPN scoreboard for {sport}/{league}",
            publisher="espn.com",
            content=json.dumps(
                _espn_scoreboard_summary(payload, max_events=max_events),
                sort_keys=True,
            ),
            content_type="application/json",
            credibility=0.65,
            metadata={
                "fetched_by": "espn_scoreboard",
                "sport": sport,
                "league": league,
                "dates": dates,
            },
        )
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "endpoint": endpoint,
                "status_code": response.status_code,
                "fetched_at": utc_now().isoformat(),
                "event_count": _espn_event_count(payload),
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


def _default_wikipedia_title(query: str) -> str:
    normalized = query.lower()
    if "gavin newsom" in normalized and (
        "background" in normalized or "biography" in normalized or "bio" in normalized
    ):
        return "Gavin Newsom"
    if "democratic" in normalized and (
        "primary" in normalized or "nomination" in normalized
    ):
        return "2028 Democratic Party presidential primaries"
    if (
        "presidential election" in normalized
        and ("2028" in normalized or "next presidential election" in normalized)
    ):
        return "2028 United States presidential election"
    if "gavin newsom" in normalized:
        return "Gavin Newsom"
    name_match = re.search(r"\b([A-Z][a-z]+(?:\s+[A-Z][a-z]+){1,3})\b", query)
    if name_match is not None:
        candidate = name_match.group(1)
        if candidate not in {"Market title", "Resolution criteria", "United States"}:
            return candidate
    return query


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


def _federal_register_documents(
    payload: object,
    *,
    max_results: int,
) -> tuple[SourceDocument, ...]:
    if not isinstance(payload, dict):
        raise DomainToolError("federal_register_search response must be a JSON object")
    raw_results = payload.get("results")
    if not isinstance(raw_results, list):
        return ()
    documents: list[SourceDocument] = []
    for raw_result in raw_results[:max_results]:
        if not isinstance(raw_result, dict):
            continue
        uri = _first_str(raw_result, ("html_url", "pdf_url"))
        title = _first_str(raw_result, ("title",))
        if uri is None or title is None:
            continue
        abstract = _first_str(raw_result, ("abstract", "type")) or ""
        documents.append(
            SourceDocument(
                uri=uri,
                title=title,
                publisher="federalregister.gov",
                content="\n".join(part for part in (title, abstract) if part),
                content_type="text/plain",
                credibility=0.8,
                metadata={
                    "fetched_by": "federal_register_search",
                    "rank": len(documents) + 1,
                    "publication_date": _json_value(raw_result.get("publication_date")),
                    "document_number": _json_value(raw_result.get("document_number")),
                    "agencies": _json_value(raw_result.get("agencies")),
                },
            )
        )
    return tuple(documents)


def _google_news_query(query: str) -> str:
    normalized = query.lower()
    if "gavin newsom" in normalized and "democratic" in normalized:
        return "Gavin Newsom 2028 Democratic presidential primary -Kalshi -Polymarket"
    if "gavin newsom" in normalized and "presidential" in normalized:
        return "Gavin Newsom 2028 presidential election -Kalshi -Polymarket"
    compact = " ".join(query.split())
    suffix = " -Kalshi -Polymarket -odds -betting"
    return f"{compact[:180]}{suffix}"


def _google_news_documents(feed_xml: str, *, max_results: int) -> tuple[SourceDocument, ...]:
    try:
        root = ET.fromstring(feed_xml)
    except ET.ParseError as exc:
        raise DomainToolError("google_news_rss response must be valid RSS XML") from exc

    channel = root.find("channel")
    if channel is None:
        raise DomainToolError("google_news_rss response must contain an RSS channel")

    documents: list[SourceDocument] = []
    for item in channel.findall("item"):
        title = _child_text(item, "title")
        uri = _child_text(item, "link")
        if title is None or uri is None:
            continue
        source = item.find("source")
        publisher = _element_text(source) or "Google News"
        description = _strip_markup(_child_text(item, "description") or "")
        content = "\n".join(part for part in (title, description) if part)
        if _contains_price_like_market_signal(uri, title, content, publisher):
            continue
        documents.append(
            SourceDocument(
                uri=uri,
                title=title,
                publisher=publisher,
                content=content,
                content_type="text/plain",
                published_at=_parse_rss_datetime(_child_text(item, "pubDate")),
                credibility=0.6,
                metadata={
                    "fetched_by": "google_news_rss",
                    "rank": len(documents) + 1,
                    "google_news_source_url": _source_url(source),
                },
            )
        )
        if len(documents) >= max_results:
            break
    return tuple(documents)


def _contains_price_like_market_signal(*parts: str | None) -> bool:
    text = " ".join(part.lower() for part in parts if part)
    blocked_terms = (
        "kalshi",
        "polymarket",
        "predictit",
        "manifold.markets",
        "odds",
        "sportsbook",
        "betting",
        "prediction market",
    )
    return any(term in text for term in blocked_terms)


def _strip_markup(value: str) -> str:
    return " ".join(unescape(re.sub(r"<[^>]+>", " ", value)).split())


def _child_text(element: ET.Element, child_name: str) -> str | None:
    child = element.find(child_name)
    return _element_text(child)


def _element_text(element: ET.Element | None) -> str | None:
    if element is None or element.text is None:
        return None
    stripped = element.text.strip()
    return stripped or None


def _source_url(source: ET.Element | None) -> JsonValue:
    if source is None:
        return None
    return _json_value(source.attrib.get("url"))


def _parse_rss_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None


def _arxiv_documents(feed_xml: str, *, max_results: int) -> tuple[SourceDocument, ...]:
    try:
        root = ET.fromstring(feed_xml)
    except ET.ParseError as exc:
        raise DomainToolError("arxiv_search response must be valid Atom XML") from exc
    namespace = {"atom": "http://www.w3.org/2005/Atom"}
    documents: list[SourceDocument] = []
    for entry in root.findall("atom:entry", namespace)[:max_results]:
        uri = _xml_text(entry, "atom:id", namespace)
        title = _xml_text(entry, "atom:title", namespace)
        summary = _xml_text(entry, "atom:summary", namespace)
        if uri is None or title is None:
            continue
        authors = tuple(
            name
            for author in entry.findall("atom:author", namespace)
            if (name := _xml_text(author, "atom:name", namespace)) is not None
        )
        published = _xml_text(entry, "atom:published", namespace)
        documents.append(
            SourceDocument(
                uri=uri,
                title=" ".join(title.split()),
                publisher="arxiv.org",
                content="\n".join(
                    part
                    for part in (
                        " ".join(title.split()),
                        " ".join(summary.split()) if summary else None,
                    )
                    if part
                ),
                content_type="text/plain",
                published_at=_parse_datetime(published),
                credibility=0.7,
                metadata={
                    "fetched_by": "arxiv_search",
                    "rank": len(documents) + 1,
                    "authors": list(authors),
                    "published": published,
                },
            )
        )
    return tuple(documents)


def _sec_company_facts_document(
    payload: dict[object, object],
    *,
    api_url: str,
    cik: str,
    requested_concept: str | None,
) -> SourceDocument:
    entity_name = _first_str(payload, ("entityName",)) or f"CIK {cik}"
    content_payload = _sec_content_payload(payload, requested_concept=requested_concept)
    return SourceDocument(
        uri=api_url,
        title=f"SEC company facts for {entity_name}",
        publisher="sec.gov",
        content=json.dumps(content_payload, sort_keys=True),
        content_type="application/json",
        credibility=0.85,
        metadata={
            "fetched_by": "sec_company_facts",
            "cik": cik,
            "entity_name": entity_name,
            "requested_concept": requested_concept,
        },
    )


def _sec_content_payload(
    payload: dict[object, object],
    *,
    requested_concept: str | None,
) -> JsonValue:
    if requested_concept is not None:
        concept_payload = _sec_concept_payload(payload, requested_concept)
        if concept_payload is not None:
            return concept_payload
        return {
            "entityName": _json_value(payload.get("entityName")),
            "requested_concept": requested_concept,
            "found": False,
        }
    facts = payload.get("facts")
    taxonomy_counts: dict[str, JsonValue] = {}
    if isinstance(facts, dict):
        taxonomy_counts = {
            str(taxonomy): len(concepts) if isinstance(concepts, dict) else 0
            for taxonomy, concepts in facts.items()
        }
    return {
        "cik": _json_value(payload.get("cik")),
        "entityName": _json_value(payload.get("entityName")),
        "fact_taxonomies": taxonomy_counts,
    }


def _sec_concept_payload(
    payload: dict[object, object],
    requested_concept: str,
) -> JsonValue | None:
    facts = payload.get("facts")
    if not isinstance(facts, dict):
        return None
    normalized_requested = requested_concept.lower()
    for taxonomy, concepts in facts.items():
        if not isinstance(concepts, dict):
            continue
        for concept_name, concept_payload in concepts.items():
            if str(concept_name).lower() == normalized_requested:
                return {
                    "taxonomy": str(taxonomy),
                    "concept": str(concept_name),
                    "fact": _json_value(concept_payload),
                }
    return None


def _espn_scoreboard_summary(
    payload: dict[object, object],
    *,
    max_events: int,
) -> JsonValue:
    raw_events = payload.get("events")
    if not isinstance(raw_events, list):
        return {"events": []}
    events: list[JsonValue] = []
    for raw_event in raw_events[:max_events]:
        if not isinstance(raw_event, dict):
            continue
        events.append(
            {
                "id": _json_value(raw_event.get("id")),
                "name": _json_value(raw_event.get("name")),
                "date": _json_value(raw_event.get("date")),
                "stage": _json_value(_event_stage(raw_event)),
                "status": _json_value(_event_status(raw_event)),
                "competitors": _json_value(_event_competitors(raw_event)),
            }
        )
    return {"events": events}


def _default_espn_sport_league(query: str) -> tuple[str, str]:
    normalized = query.lower()
    if any(
        term in normalized
        for term in (
            "world cup",
            "fifa",
            "soccer",
            "uefa",
            "euro",
            "champions league",
            "premier league",
            "la liga",
            "ligue 1",
            "serie a",
            "bundesliga",
            "france national team",
        )
    ):
        return "soccer", "fifa.world"
    if "nba" in normalized or "basketball" in normalized:
        return "basketball", "nba"
    if "mlb" in normalized or "baseball" in normalized:
        return "baseball", "mlb"
    if "nhl" in normalized or "hockey" in normalized:
        return "hockey", "nhl"
    if re.search(r"\bncaaf\b|college football", normalized):
        return "football", "college-football"
    return "football", "nfl"


def _default_espn_dates(query: str) -> str | None:
    normalized = query.lower()
    if "world cup" in normalized or "fifa" in normalized:
        return "20260701-20260719"
    return None


def _event_stage(raw_event: dict[object, object]) -> str | None:
    note = _first_str(raw_event, ("altGameNote",))
    if note is not None:
        return note
    season = raw_event.get("season")
    if isinstance(season, dict):
        return _first_str(season, ("slug",))
    return None


def _event_status(raw_event: dict[object, object]) -> str | None:
    raw_status = raw_event.get("status")
    if not isinstance(raw_status, dict):
        return None
    raw_type = raw_status.get("type")
    if not isinstance(raw_type, dict):
        return None
    return _first_str(raw_type, ("description", "name", "state"))


def _event_competitors(raw_event: dict[object, object]) -> list[JsonValue]:
    raw_competitions = raw_event.get("competitions")
    if not isinstance(raw_competitions, list) or not raw_competitions:
        return []
    first_competition = raw_competitions[0]
    if not isinstance(first_competition, dict):
        return []
    raw_competitors = first_competition.get("competitors")
    if not isinstance(raw_competitors, list):
        return []
    competitors: list[JsonValue] = []
    for raw_competitor in raw_competitors:
        if not isinstance(raw_competitor, dict):
            continue
        team = raw_competitor.get("team")
        competitors.append(
            {
                "home_away": _json_value(raw_competitor.get("homeAway")),
                "winner": _json_value(raw_competitor.get("winner")),
                "advance": _json_value(raw_competitor.get("advance")),
                "score": _json_value(raw_competitor.get("score")),
                "team": _json_value(team.get("displayName") if isinstance(team, dict) else None),
            }
        )
    return competitors


def _espn_event_count(payload: dict[object, object]) -> int:
    events = payload.get("events")
    return len(events) if isinstance(events, list) else 0


def _xml_text(
    element: ET.Element,
    path: str,
    namespace: dict[str, str],
) -> str | None:
    child = element.find(path, namespace)
    if child is None or child.text is None:
        return None
    stripped = child.text.strip()
    return stripped or None


def _parse_datetime(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _cik_parameter(request: ToolRequest) -> str:
    explicit = request.parameters.get("cik")
    if explicit is not None:
        raw = str(explicit)
    else:
        match = re.search(r"\bCIK\s*([0-9]{1,10})\b|\b([0-9]{1,10})\b", request.query, re.I)
        if match is None:
            raise DomainToolError("sec_company_facts requires a CIK parameter or query token")
        raw = next(group for group in match.groups() if group is not None)
    digits = "".join(char for char in raw if char.isdigit())
    if not 1 <= len(digits) <= 10:
        raise DomainToolError("sec_company_facts CIK must contain 1 to 10 digits")
    return digits.zfill(10)


def _open_meteo_params(request: ToolRequest) -> dict[str, str | int | float]:
    parameters = request.parameters
    inferred_location = _weather_location_from_request(request)
    timezone_default = "UTC"
    if parameters.get("latitude") is None and inferred_location is not None:
        latitude = inferred_location[0]
    else:
        latitude = _float_parameter(parameters.get("latitude"), name="latitude")
    if parameters.get("longitude") is None and inferred_location is not None:
        longitude = inferred_location[1]
    else:
        longitude = _float_parameter(parameters.get("longitude"), name="longitude")
    if inferred_location is not None:
        timezone_default = inferred_location[2]
    params: dict[str, str | int | float] = {
        "latitude": latitude,
        "longitude": longitude,
        "timezone": _str_parameter(parameters.get("timezone"), default=timezone_default),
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


_WEATHER_LOCATIONS: dict[str, tuple[float, float, str]] = {
    "ATL": (33.749, -84.388, "America/New_York"),
}


def _weather_location_from_request(request: ToolRequest) -> tuple[float, float, str] | None:
    ticker = request.parameters.get("market_ticker")
    if isinstance(ticker, str):
        series = ticker.split("-", maxsplit=1)[0].upper()
        for code, location in _WEATHER_LOCATIONS.items():
            if series.endswith(code):
                return location
    normalized_query = request.query.lower()
    if "atlanta" in normalized_query:
        return _WEATHER_LOCATIONS["ATL"]
    return None


def _str_parameter(value: JsonValue, *, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str) and value.strip():
        return value.strip()
    raise DomainToolError(f"expected string parameter, got {type(value).__name__}")


def _optional_str_parameter(value: JsonValue) -> str | None:
    if value is None:
        return None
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


def _bounded_int_parameter(
    value: JsonValue,
    *,
    default: int,
    min_value: int,
    max_value: int,
    name: str,
) -> int:
    parsed = default if value is None else _int_parameter(value, name=name)
    return max(min_value, min(max_value, parsed))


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
