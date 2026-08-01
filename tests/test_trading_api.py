from __future__ import annotations

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.persistence.session import create_schema, create_session_factory


def test_trading_status_uses_exact_strings_and_emergency_stop_is_versioned() -> None:
    factory = _factory()
    with _client(factory) as client:
        initial = client.get("/api/v1/trading/status")
        stopped = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 1, "idempotency_key": "stop-request-1"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )
        stale = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 1, "idempotency_key": "stop-request-2"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )

    assert initial.status_code == 200
    payload = initial.json()
    assert payload["trading_mode"] == "DISABLED"
    assert payload["reserved_cash"] == "0.000000"
    assert payload["open_exposure"] == "0.000000"
    assert payload["units"]["money"] == "microdollar"
    assert stopped.status_code == 200
    assert stopped.json()["version"] == 2
    assert stopped.json()["emergency_stopped"] is True
    assert stopped.json()["risk_halted"] is True
    assert stale.status_code == 409


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _client(factory: sessionmaker[Session]) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token="trading-csrf",
            ),
        ),
        base_url="http://testserver",
    )


def _settings() -> Settings:
    return load_settings().model_copy(
        update={"database": DatabaseSettings(url="sqlite+pysqlite:///:memory:")}
    )
