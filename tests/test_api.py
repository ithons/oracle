from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import oracle.api.app as api_app
from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RunStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ForecastRunRow, MarketRow, OperationKind
from oracle.persistence.repositories import (
    ArtifactRepository,
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope

_MARKET_TICKER = "KXABC-26DEC31-T1"


def test_api_v1_inspects_persisted_run_evaluations_and_outcome(
    tmp_path: Path,
) -> None:
    factory = _sqlite_memory_factory()
    run_id = "api-run"
    asyncio.run(_persist_run(factory, run_id, tmp_path))
    _persist_newer_decoy_runs(factory)

    with _client(factory) as client:
        filtered_response = client.get(
            "/api/v1/runs",
            params={"query": "event happen", "limit": 1},
        )
        second_page_response = client.get(
            "/api/v1/runs",
            params={"limit": 1, "offset": 1},
        )
        resolved_response = client.get("/api/v1/runs", params={"view": "resolved"})
        market_response = client.get(f"/api/v1/markets/{_MARKET_TICKER}/runs")
        empty_market_page = client.get(
            f"/api/v1/markets/{_MARKET_TICKER}/runs",
            params={"offset": 100},
        )
        run_response = client.get(f"/api/v1/runs/{run_id}")
        evaluations_response = client.get(f"/api/v1/runs/{run_id}/evaluations")
        outcome_response = client.get(f"/api/v1/markets/{_MARKET_TICKER}/outcome")

    assert filtered_response.status_code == 200
    filtered_payload = filtered_response.json()
    assert filtered_payload["total"] == 1
    assert filtered_payload["limit"] == 1
    assert [row["id"] for row in filtered_payload["runs"]] == [run_id]

    assert second_page_response.status_code == 200
    assert second_page_response.json()["runs"][0]["id"] == "decoy-newer"

    assert resolved_response.status_code == 200
    assert [row["id"] for row in resolved_response.json()["runs"]] == [run_id]

    assert market_response.status_code == 200
    assert market_response.json()["market_ticker"] == _MARKET_TICKER
    assert [row["id"] for row in market_response.json()["runs"]] == [run_id]
    assert market_response.json()["total"] == 1
    assert market_response.json()["limit"] == 100
    assert market_response.json()["offset"] == 0
    assert empty_market_page.status_code == 200
    assert empty_market_page.json()["runs"] == []
    assert empty_market_page.json()["total"] == 1
    assert empty_market_page.json()["offset"] == 100

    assert run_response.status_code == 200
    run_payload = run_response.json()
    assert run_payload["id"] == run_id
    assert run_payload["market"]["title"] == "Will the event happen?"
    assert run_payload["config_snapshot"]["payload"]["database"]["url"] == "<redacted>"
    assert len(run_payload["aggregations"]) == 2
    assert run_payload["recommendation"]["action"] in {"BUY YES", "BUY NO", "NO EDGE"}
    assert run_payload["counts"]["forecasts"] == 18
    assert len(run_payload["research_tasks"]) == run_payload["counts"]["research_tasks"]
    assert len(run_payload["evaluations"]) == 21
    assert {row["status"] for row in run_payload["evaluations"]} == {"scored"}

    assert evaluations_response.status_code == 200
    evaluation_target_ids = {row["target_id"] for row in evaluations_response.json()["evaluations"]}
    assert {
        "aggregate:blind",
        "aggregate:final_price_exposed",
        "baseline:market",
    } <= evaluation_target_ids

    assert outcome_response.status_code == 200
    assert outcome_response.json()["outcome"] is False


def test_api_v1_returns_explicit_errors_for_missing_and_invalid_inputs() -> None:
    factory = _sqlite_memory_factory()

    with _client(factory) as client:
        missing_run = client.get("/api/v1/runs/missing")
        missing_market = client.get("/api/v1/markets/KXMISSING/runs")
        invalid_limit = client.get("/api/v1/runs", params={"limit": 0})
        invalid_market = client.get(
            "/api/v1/markets/parse",
            params={"value": "https://example.com/foo"},
        )

    assert missing_run.status_code == 404
    assert missing_market.status_code == 404
    assert invalid_limit.status_code == 422
    assert invalid_market.status_code == 422


def test_api_does_not_create_or_migrate_a_missing_database(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    database_path = tmp_path / "missing" / "oracle.sqlite3"
    settings = load_settings().model_copy(
        update={
            "database": DatabaseSettings(url=f"sqlite+pysqlite:///{database_path}"),
        }
    )
    monkeypatch.setattr(api_app, "load_settings", lambda: settings)

    with TestClient(
        create_app(
            security=BrowserSecurity(allowed_hosts=("testserver",)),
        ),
        base_url="http://testserver",
    ) as client:
        response = client.get("/api/v1/health")

    assert response.status_code == 503
    assert "oracle init-db" in response.json()["detail"]
    assert not database_path.exists()


def _client(factory: sessionmaker[Session]) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token="test-csrf-token",
            ),
        ),
        base_url="http://testserver",
    )


def _settings() -> Settings:
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url="sqlite+pysqlite:///:memory:"),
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


async def _persist_run(
    factory: sessionmaker[Session],
    run_id: str,
    tmp_path: Path,
) -> None:
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=_MARKET_TICKER,
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.45, no_ask=0.58),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run(_MARKET_TICKER)
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(
            {
                "database": {"url": "<redacted>"},
                "llm": {"model": "gemini-3.6-flash", "thinking_level": "high"},
                "run_manifest": {
                    "version": 1,
                    "execution_mode": result.execution_mode.value,
                    "agent_roster": {
                        "agents": [
                            {"agent_id": forecast.agent_id} for forecast in result.blind_forecasts
                        ]
                    },
                },
            }
        )
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
        last_stage_at = max(
            event.completed_at for event in result.stage_events if event.completed_at is not None
        )
        fetched_at = last_stage_at + timedelta(days=2)
        payload: dict[str, JsonValue] = {
            "market": {
                "ticker": _MARKET_TICKER,
                "status": "finalized",
                "result": "no",
                "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
            }
        }
        blob_store = BlobStore(tmp_path / "blobs")
        artifact_hash = blob_store.put_json(payload)
        OperationRepository(session).submit(
            operation_id="api-outcome-sync",
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key="api-outcome-sync-key",
            request={"limit": 1},
        )
        ArtifactRepository(session, blob_store).register_blob(
            artifact_hash,
            content_type="application/json",
            created_at=fetched_at,
        )
        outcome_repository = OutcomeRepository(session, blob_store)
        observation = outcome_repository.append_observation(
            OutcomeObservationInput(
                observation_id="api-outcome-observation",
                operation_id="api-outcome-sync",
                market_ticker=_MARKET_TICKER,
                payload_ticker=_MARKET_TICKER,
                provider=OutcomeProvider.KALSHI,
                endpoint_tier=OutcomeEndpointTier.LIVE,
                attempted_at=fetched_at,
                fetched_at=fetched_at,
                http_status=200,
                fetch_status=OutcomeFetchStatus.FETCHED,
                provider_status="finalized",
                observed_outcome=False,
                provider_resolved_at=fetched_at - timedelta(days=1),
                payload_artifact_hash=artifact_hash,
                disposition=OutcomeDisposition.ACCEPTED,
                issue=None,
            )
        )
        outcome_repository.accept_outcome(
            observation.observation_id,
            market_ticker=_MARKET_TICKER,
            accepted_at=fetched_at,
        )
        repository = EvaluationRepository(session)
        repository.evaluate_run(run_id, evaluated_at=fetched_at)


def _persist_newer_decoy_runs(factory: sessionmaker[Session]) -> None:
    now = utc_now()
    with session_scope(factory) as session:
        session.add(
            MarketRow(
                ticker="KXDECOY",
                event_ticker=None,
                title="A different question",
                rules="Resolves from the official source.",
                settlement_sources=["Official source"],
                category="test",
                close_time=None,
                expected_expiration_time=None,
            )
        )
        session.add_all(
            (
                _decoy_run(
                    run_id="decoy-newer",
                    status=RunStatus.COMPLETED,
                    created_at=now + timedelta(minutes=1),
                ),
                _decoy_run(
                    run_id="decoy-newest",
                    status=RunStatus.FAILED,
                    created_at=now + timedelta(minutes=2),
                ),
            )
        )


def _decoy_run(
    *,
    run_id: str,
    status: RunStatus,
    created_at: datetime,
) -> ForecastRunRow:
    return ForecastRunRow(
        id=run_id,
        requested_market="KXDECOY",
        market_ticker="KXDECOY",
        status=status.value,
        config_hash="d" * 64,
        created_at=created_at,
        completed_at=created_at,
        error_type="TestFailure" if status is RunStatus.FAILED else None,
        error_message="failed for test" if status is RunStatus.FAILED else None,
    )
