from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import oracle.api.app as api_app
from oracle.api.app import create_app
from oracle.config import DatabaseSettings, load_settings
from oracle.core.time import utc_now
from oracle.evaluation.schemas import MarketOutcome
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.repositories import (
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope


def test_api_inspects_persisted_run_evaluations_and_outcome() -> None:
    factory = _sqlite_memory_factory()
    run_id = "api-run"
    asyncio.run(_persist_run(factory, run_id))
    app = create_app(factory)

    with TestClient(app) as client:
        index_response = client.get("/")
        runs_response = client.get("/runs")
        ui_detail_response = client.get(f"/ui/runs/{run_id}")
        market_response = client.get("/ui/markets/KXABC-26DEC31-T1")
        run_response = client.get(f"/runs/{run_id}")
        evaluations_response = client.get(f"/runs/{run_id}/evaluations")
        outcome_response = client.get("/markets/KXABC-26DEC31-T1/outcome")

    assert index_response.status_code == 200
    assert "What deserves belief?" in index_response.text
    assert "Forecast ledger" in index_response.text
    assert "Will the event happen?" in index_response.text

    assert runs_response.status_code == 200
    assert runs_response.json()["runs"][0]["id"] == run_id

    assert ui_detail_response.status_code == 200
    assert "Blind evidence" in ui_detail_response.text
    assert "Price-aware conclusion" in ui_detail_response.text
    assert "Recommendation gate" in ui_detail_response.text
    assert "Evidence ledger" in ui_detail_response.text

    assert market_response.status_code == 200
    assert "Cohort comparison" in market_response.text

    assert run_response.status_code == 200
    run_payload = run_response.json()
    assert run_payload["id"] == run_id
    assert run_payload["market_ticker"] == "KXABC-26DEC31-T1"
    assert run_payload["market"]["title"] == "Will the event happen?"
    assert run_payload["config_snapshot"]["payload"]["database"]["url"] == "<redacted>"
    assert len(run_payload["aggregations"]) == 2
    assert run_payload["recommendation"]["action"] in {"BUY YES", "BUY NO", "NO EDGE"}
    assert run_payload["counts"]["forecasts"] == 18

    assert evaluations_response.status_code == 200
    evaluations_payload = evaluations_response.json()
    assert evaluations_payload["run_id"] == run_id
    assert {row["phase"] for row in evaluations_payload["evaluations"]} == {
        "blind_revision",
        "market_aware",
    }

    assert outcome_response.status_code == 200
    assert outcome_response.json()["outcome"] is False


def test_api_returns_404_for_missing_run() -> None:
    app = create_app(_sqlite_memory_factory())

    with TestClient(app) as client:
        response = client.get("/runs/missing")

    assert response.status_code == 404


def test_api_rejects_invalid_inputs() -> None:
    app = create_app(_sqlite_memory_factory())

    with TestClient(app) as client:
        invalid_limit = client.get("/runs?limit=0")
        invalid_market = client.get(
            "/markets/parse",
            params={"value": "https://example.com/foo"},
        )

    assert invalid_limit.status_code == 422
    assert invalid_market.status_code == 422


def test_default_ui_does_not_create_or_migrate_database(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    database_path = tmp_path / "missing" / "oracle.sqlite3"
    settings = load_settings().model_copy(
        update={
            "database": DatabaseSettings(
                url=f"sqlite+pysqlite:///{database_path}",
            )
        }
    )
    monkeypatch.setattr(api_app, "load_settings", lambda: settings)

    with TestClient(create_app()) as client:
        response = client.get("/")

    assert response.status_code == 503
    assert "uv run oracle init-db" in response.text
    assert not database_path.exists()


def _sqlite_memory_factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


async def _persist_run(factory: sessionmaker[Session], run_id: str) -> None:
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KXABC-26DEC31-T1",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.45, no_ask=0.58),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(
            {
                "database": {"url": "<redacted>"},
                "llm": {"model": "gemini-3.6-flash", "thinking_level": "high"},
            }
        )
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
        repository = EvaluationRepository(session)
        repository.save_outcome(
            MarketOutcome(
                market_ticker="KXABC-26DEC31-T1",
                resolved_at=utc_now(),
                outcome=False,
            )
        )
        repository.evaluate_run(run_id)
