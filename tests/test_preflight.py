from __future__ import annotations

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
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import KalshiClientError
from oracle.persistence.session import create_schema, create_session_factory
from oracle.services.preflight import ForecastPreflightService

_CSRF_TOKEN = "preflight-test-token"


async def test_preflight_reads_one_market_without_exposing_prices(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    market_client = FakeMarketMetadataClient(_market_payload())
    service = ForecastPreflightService(settings, market_client=market_client)

    result = await service.inspect(
        "https://kalshi.com/markets/example-market/KXABC-26DEC31-T1"
    )
    payload = result.model_dump(mode="json")

    assert market_client.calls == ["KXABC-26DEC31-T1"]
    assert result.market_ticker == "KXABC-26DEC31-T1"
    assert result.ready
    assert result.blockers == ()
    assert result.firecrawl_search_request_ceiling == 4
    assert result.firecrawl_scrape_request_ceiling == 6
    assert result.firecrawl_credit_ceiling == 14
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
        match=(
            "Kalshi returned market KXOTHER-26DEC31-T1 for requested "
            "KXABC-26DEC31-T1"
        ),
    ):
        await service.inspect("KXABC-26DEC31-T1")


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
    assert operations.json() == {"operations": []}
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

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        self.calls.append(ticker)
        return self._payload


class FailingMarketMetadataClient:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        self.calls.append(ticker)
        raise KalshiClientError(
            f"Kalshi request failed with 404: market {ticker}",
            status_code=404,
        )


def _ready_settings(tmp_path: Path, monkeypatch: MonkeyPatch) -> Settings:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "storage": StorageSettings(blob_dir=tmp_path / "blobs"),
            "tools": settings.tools.model_copy(
                update={
                    "bootstrap_enabled": False,
                    "live_api_enabled": True,
                    "live_web_enabled": True,
                }
            ),
            "llm": settings.llm.model_copy(update={"vertex_project": "test-project"}),
        }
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
            "close_time": "2026-12-31T23:00:00Z",
            "expected_expiration_time": "2027-01-01T00:00:00Z",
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
