from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.persistence.session import create_schema, create_session_factory

_CSRF_TOKEN = "fixed-test-csrf-token"


def test_readiness_exposes_browser_token_and_security_headers() -> None:
    with _client() as client:
        response = client.get("/api/v1/system/readiness")

    assert response.status_code == 200
    payload = response.json()
    assert payload["csrf_token"] == _CSRF_TOKEN
    assert payload["status"] in {"ready", "degraded", "blocked"}
    assert payload["checks"]
    assert response.headers["cache-control"] == "no-store"
    assert "default-src 'self'" in response.headers["content-security-policy"]
    assert response.headers["x-frame-options"] == "DENY"


def test_security_rejects_untrusted_host() -> None:
    with _client() as client:
        response = client.get(
            "/api/v1/health",
            headers={"Host": "attacker.example"},
        )

    assert response.status_code == 400
    assert response.json()["detail"] == ("This Oracle server accepts loopback browser hosts only.")


def test_security_rejects_invalid_mutation_contexts() -> None:
    path = "/api/v1/forecasts"
    valid_context = {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }

    with _client() as client:
        wrong_content_type = client.post(
            path,
            content="{}",
            headers={**valid_context, "Content-Type": "text/plain"},
        )
        missing_origin = client.post(
            path,
            json={},
            headers={
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": _CSRF_TOKEN,
            },
        )
        cross_origin = client.post(
            path,
            json={},
            headers={**valid_context, "Origin": "http://attacker.example"},
        )
        cross_site = client.post(
            path,
            json={},
            headers={**valid_context, "Sec-Fetch-Site": "cross-site"},
        )
        wrong_token = client.post(
            path,
            json={},
            headers={**valid_context, "X-CSRF-Token": "incorrect-token"},
        )

    assert wrong_content_type.status_code == 403
    assert "application/json" in wrong_content_type.json()["detail"]
    assert missing_origin.status_code == 403
    assert "Oracle origin" in missing_origin.json()["detail"]
    assert cross_origin.status_code == 403
    assert "Oracle origin" in cross_origin.json()["detail"]
    assert cross_site.status_code == 403
    assert "Cross-site" in cross_site.json()["detail"]
    assert wrong_token.status_code == 403
    assert "session token" in wrong_token.json()["detail"]


def test_forecast_requires_cost_confirmation_and_readiness() -> None:
    path = "/api/v1/forecasts"
    headers = {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }
    request = {
        "market": "KXABC-26DEC31-T1",
        "config_fingerprint": "a" * 64,
        "authorization_fingerprint": "b" * 64,
        "preflight_hash": "c" * 64,
        "idempotency_key": "forecast-request-one",
    }

    with _client() as client:
        unconfirmed = client.post(
            path,
            json={**request, "confirm_live_cost": False},
            headers=headers,
        )
        blocked = client.post(
            path,
            json={**request, "confirm_live_cost": True},
            headers=headers,
        )

    assert unconfirmed.status_code == 422
    assert "Confirm the live provider envelope" in unconfirmed.json()["detail"]
    assert blocked.status_code == 409
    assert blocked.json()["detail"].startswith("Forecast blocked:")


def test_spa_fallback_serves_frontend_but_never_masks_api_routes(tmp_path: Path) -> None:
    frontend = tmp_path / "dist"
    assets = frontend / "assets"
    assets.mkdir(parents=True)
    (frontend / "index.html").write_text(
        "<!doctype html><title>Oracle test workbench</title>",
        encoding="utf-8",
    )
    (assets / "app.js").write_text("export {};", encoding="utf-8")

    with _client(frontend_dir=frontend) as client:
        spa = client.get("/runs/run-123")
        asset = client.get("/assets/app.js")
        missing_api = client.get("/api/v1/not-a-route")

    assert spa.status_code == 200
    assert "Oracle test workbench" in spa.text
    assert spa.headers["cache-control"] == "no-store"
    assert asset.status_code == 200
    assert missing_api.status_code == 404
    assert missing_api.json()["detail"] == "unknown API route"


def test_spa_fallback_reports_missing_precompiled_assets(tmp_path: Path) -> None:
    with _client(frontend_dir=tmp_path / "missing") as client:
        response = client.get("/forecasts")

    assert response.status_code == 503
    assert response.json()["detail"] == (
        "Oracle's precompiled browser assets are unavailable. "
        "Reinstall Oracle or rebuild the distribution."
    )


def _client(*, frontend_dir: Path | None = None) -> TestClient:
    return TestClient(
        create_app(
            _sqlite_memory_factory(),
            settings=_blocked_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token=_CSRF_TOKEN,
            ),
            frontend_dir=frontend_dir,
        ),
        base_url="http://testserver",
    )


def _blocked_settings() -> Settings:
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
            "tools": settings.tools.model_copy(
                update={
                    "live_api_enabled": False,
                    "live_web_enabled": False,
                }
            ),
            "llm": settings.llm.model_copy(update={"vertex_project": None}),
        }
    )


def _sqlite_memory_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)
