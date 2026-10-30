from __future__ import annotations

from datetime import datetime
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, StorageSettings, load_settings
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.forecasting.profile import ForecastProfile
from oracle.llm.gemini import ADCCredentialBinding
from oracle.market.ingestion import MarketIngestionService
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.session import create_schema, create_session_factory
from oracle.services.preflight import (
    ForecastPreflightService,
    forecast_gemini_call_ceiling,
    forecast_gemini_call_floor,
    forecast_question_from_preflight,
)
from oracle.services.readiness import ReadinessCheck, ReadinessReport, ReadinessService
from oracle.venue.kalshi.rest import KalshiClient, KalshiClientError
from tests.support.kalshi_fixtures import BASE_URL, RecordedKalshi

_CSRF_TOKEN = "preflight-test-token"


async def test_preflight_reads_one_market_without_exposing_prices(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    market_client = FakeMarketMetadataClient(_market_payload())
    service = ForecastPreflightService(settings, market_client=market_client)

    result = await service.inspect("https://kalshi.com/markets/example-market/KXABC-26DEC31-T1")
    payload = result.model_dump(mode="json")

    assert market_client.calls == ["KXABC-26DEC31-T1"]
    assert result.market_ticker == "KXABC-26DEC31-T1"
    assert result.ready
    assert result.blockers == ()
    assert result.provider == "vertex"
    assert result.config_fingerprint is not None
    assert result.authorization_fingerprint is not None
    # The roster file's profile: 3 agents, full stages, triage.
    assert result.agent_count == 3
    assert result.forecast_profile == ForecastProfile()
    assert result.agent_roster_fingerprint is not None
    assert result.max_retries == 2
    assert result.gemini_call_ceiling == 25
    assert result.gemini_provider_request_ceiling == 75
    assert result.firecrawl_search_request_ceiling == 4
    assert result.firecrawl_scrape_request_ceiling == 6
    assert result.firecrawl_credit_ceiling == 14
    assert "25 Gemini logical generation calls" in result.confirmation_text
    assert "75 provider HTTP attempts" in result.confirmation_text
    assert "14 Firecrawl credits" in result.confirmation_text
    assert not {"price_snapshot", "yes_bid", "yes_ask", "no_bid", "no_ask"} & payload.keys()
    assert "0.73" not in result.model_dump_json()


async def test_preflight_rejects_a_mismatched_market_response(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    payload = _market_payload()
    market = payload["market"]
    assert isinstance(market, dict)
    market["ticker"] = "KXOTHER-26DEC31-T1"
    service = ForecastPreflightService(
        settings,
        market_client=FakeMarketMetadataClient(payload),
    )

    with pytest.raises(
        ValueError,
        match=("Kalshi returned market KXOTHER-26DEC31-T1 for requested KXABC-26DEC31-T1"),
    ):
        await service.inspect("KXABC-26DEC31-T1")


async def test_preflight_rejects_regional_vertex_environment_before_adc_capture(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    capture_calls = 0

    def capture_credentials() -> ADCCredentialBinding:
        nonlocal capture_calls
        capture_calls += 1
        return _test_adc_binding(tmp_path)

    monkeypatch.setattr(
        "oracle.runtime_inputs.capture_adc_credential_binding",
        capture_credentials,
    )
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", "us-central1")
    service = ForecastPreflightService(
        settings,
        market_client=FakeMarketMetadataClient(_market_payload()),
    )

    result = await service.inspect("KXABC-26DEC31-T1")

    assert not result.ready
    assert result.blockers == (
        "forecast configuration: gemini-3.8-flash requires Vertex location 'global'",
    )
    assert capture_calls == 0


async def test_preflight_blocks_a_non_active_market(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    payload = _market_payload()
    market = payload["market"]
    assert isinstance(market, dict)
    market["status"] = "closed"
    service = ForecastPreflightService(
        settings,
        market_client=FakeMarketMetadataClient(payload),
    )

    result = await service.inspect("KXABC-26DEC31-T1")

    assert not result.ready
    assert result.authorization_fingerprint is None
    assert result.gemini_call_ceiling == 25
    assert "current status is closed" in result.blockers[0]
    assert "0.73" not in result.model_dump_json()


async def test_preflight_blocks_an_active_market_past_its_close_time(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    payload = _market_payload()
    market = payload["market"]
    assert isinstance(market, dict)
    market["close_time"] = "2000-01-01T00:00:00Z"
    service = ForecastPreflightService(
        settings,
        market_client=FakeMarketMetadataClient(payload),
    )

    result = await service.inspect("KXABC-26DEC31-T1")

    assert not result.ready
    assert result.authorization_fingerprint is None
    assert "past its close time" in result.blockers[0]


def test_paid_readiness_blocks_failures_but_not_warnings(
    monkeypatch: MonkeyPatch,
) -> None:
    service = ReadinessService(load_settings())
    monkeypatch.setattr(
        ReadinessService,
        "real_forecast_blockers",
        lambda self, **kwargs: (),
    )
    monkeypatch.setattr(
        ReadinessService,
        "inspect",
        lambda self: ReadinessReport(
            checks=(
                ReadinessCheck("credentials", "warn", "token not exercised"),
                ReadinessCheck("database", "fail", "schema is stale"),
                ReadinessCheck("prompts", "ok", "prompts"),
            )
        ),
    )

    blockers = service.paid_forecast_blockers()

    assert blockers == ("database: schema is stale",)


def test_preflight_api_is_csrf_protected_and_creates_no_operation(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    market_client = FakeMarketMetadataClient(_market_payload())
    service = ForecastPreflightService(settings, market_client=market_client)
    factory = _sqlite_memory_factory()
    app = create_app(
        factory,
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        preflight_service=service,
    )

    with TestClient(app, base_url="http://testserver") as client:
        forbidden = client.post(
            "/api/v1/forecasts/preflight",
            json={"market": "KXABC-26DEC31-T1"},
        )
        response = client.post(
            "/api/v1/forecasts/preflight",
            json={"market": "KXABC-26DEC31-T1"},
            headers=_mutation_headers(),
        )
        operations = client.get("/api/v1/operations")

    assert forbidden.status_code == 403
    assert response.status_code == 200
    assert response.json()["resolution_criteria"] == (
        "Resolves Yes if the official condition is met."
    )
    assert operations.status_code == 200
    assert response.json()["preflight_hash"] == sha256_json(
        {key: value for key, value in response.json().items() if key != "preflight_hash"}
    )
    operation_payload = operations.json()
    assert {key: operation_payload[key] for key in ("operations", "total", "limit", "offset")} == {
        "operations": [],
        "total": 0,
        "limit": 100,
        "offset": 0,
    }
    assert datetime.fromisoformat(operation_payload["snapshot_at"]).tzinfo is not None
    assert market_client.calls == ["KXABC-26DEC31-T1"]


def test_preflight_api_maps_invalid_and_upstream_markets(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    market_client = FailingMarketMetadataClient()
    app = create_app(
        _sqlite_memory_factory(),
        settings=settings,
        security=BrowserSecurity(
            allowed_hosts=("testserver",),
            csrf_token=_CSRF_TOKEN,
        ),
        preflight_service=ForecastPreflightService(
            settings,
            market_client=market_client,
        ),
    )

    with TestClient(app, base_url="http://testserver") as client:
        invalid = client.post(
            "/api/v1/forecasts/preflight",
            json={"market": "https://example.com/not-kalshi"},
            headers=_mutation_headers(),
        )
        missing = client.post(
            "/api/v1/forecasts/preflight",
            json={"market": "KXMISSING-26DEC31-T1"},
            headers=_mutation_headers(),
        )

    assert invalid.status_code == 422
    assert missing.status_code == 404
    assert "Kalshi request failed with 404" in missing.json()["detail"]
    assert market_client.calls == ["KXMISSING-26DEC31-T1"]


class FakeMarketMetadataClient:
    def __init__(self, payload: dict[str, JsonValue]) -> None:
        self._payload = payload
        self.calls: list[str] = []

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        self.calls.append(ticker)
        return self._payload


class FailingMarketMetadataClient:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        self.calls.append(ticker)
        raise KalshiClientError(
            f"Kalshi request failed with 404: market {ticker}",
            status_code=404,
        )


def _ready_settings(tmp_path: Path, monkeypatch: MonkeyPatch) -> Settings:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    monkeypatch.setattr(
        "oracle.runtime_inputs.capture_adc_credential_binding",
        lambda: _test_adc_binding(tmp_path),
    )
    monkeypatch.setattr(
        ReadinessService,
        "paid_forecast_blockers",
        lambda self, **kwargs: (),
    )
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
            "tools": settings.tools.model_copy(
                update={
                    "live_api_enabled": True,
                    "live_web_enabled": True,
                }
            ),
            "llm": settings.llm.model_copy(update={"vertex_project": "test-project"}),
        }
    )


def _test_adc_binding(tmp_path: Path) -> ADCCredentialBinding:
    source = tmp_path / "test-adc-source"
    return ADCCredentialBinding(
        gcloud_path=tmp_path / "gcloud",
        gcloud_content_hash="a" * 64,
        adc_locator_kind="environment",
        adc_path=source,
        adc_source_fingerprint="b" * 64,
        routing_environment=(),
        routing_environment_fingerprint="c" * 64,
        principal_fingerprint="d" * 64,
        initial_access_token="test-access-token",
        initial_cache_seconds=3000.0,
    )


def _market_payload() -> dict[str, JsonValue]:
    return {
        "market": {
            "ticker": "KXABC-26DEC31-T1",
            "event_ticker": "KXABC-26DEC31",
            "title": "Will the official condition be met?",
            "subtitle": "The official condition is met by December 31, 2026.",
            "rules_primary": "Resolves Yes if the official condition is met.",
            "settlement_sources": "Official source",
            "close_time": "2099-12-31T23:00:00Z",
            "expected_expiration_time": "2100-01-01T00:00:00Z",
            "status": "active",
            "yes_bid_dollars": "0.72",
            "yes_ask_dollars": "0.73",
            "no_bid_dollars": "0.27",
            "no_ask_dollars": "0.28",
        }
    }


def _mutation_headers() -> dict[str, str]:
    return {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }


def _sqlite_memory_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def test_call_ceiling_covers_one_reask_per_forecast_output() -> None:
    # Blind, blind-revision and market-aware outputs may each be re-asked once;
    # a ceiling without that headroom fails the run on the last paid call.
    for agents in (1, 2, 6):
        assert forecast_gemini_call_ceiling(agents) - forecast_gemini_call_floor(agents) == (
            3 * agents
        )
    assert forecast_gemini_call_floor(6) == 26
    assert forecast_gemini_call_ceiling(6) == 44
    assert forecast_gemini_call_ceiling(0) == 0


async def test_authorized_question_equals_the_question_execution_compiles(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    # Preflight once compiled from the raw market while execution compiled from the
    # event-enriched one, so every live forecast failed its contract check.
    settings = _ready_settings(tmp_path, monkeypatch)
    ticker = "KXNBAGAME-26OCT22CLEPHI-CLE"
    client = KalshiClient(BASE_URL, transport=RecordedKalshi().transport)
    preflight = await ForecastPreflightService(settings, market_client=client).inspect(ticker)
    executed = MarketIngestionService(blob_store=BlobStore(tmp_path / "blobs")).ingest_payload(
        raw_market=await client.get_market_payload(ticker)
    )

    assert forecast_question_from_preflight(preflight) == executed.question
    assert executed.question.category == "Sports"
    assert executed.question.settlement_sources
