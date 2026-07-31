from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.core.types import JsonValue
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeProvider,
)
from oracle.evaluation.service import summarize_evaluation_cohorts
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import ForecastRunResult, OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ForecastRow, OperationKind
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

_MARKET = "KX-COHORT-26JUL01"


async def test_evaluation_cohort_api_preserves_complete_summary_denominators(
    tmp_path: Path,
) -> None:
    factory = _factory()
    result = await _completed_result()
    missing_agent = result.blind_revisions[0].agent_id
    _persist_evaluations(factory, result, tmp_path)
    with session_scope(factory) as session:
        expected = summarize_evaluation_cohorts(
            EvaluationRepository(session).list_evaluation_records(),
            bucket_count=5,
        )

    with _client(factory) as client:
        response = client.get(
            "/api/v1/evaluations/cohorts",
            params={"bucket_count": 5},
        )

    assert response.status_code == 200
    payload = response.json()
    assert payload["total"] == 21
    assert payload["limit"] == 100
    assert payload["offset"] == 0
    assert payload["bucket_count"] == 5
    assert len(payload["summaries"]) == 21
    assert payload["summaries"] == [
        summary.model_dump(mode="json") for summary in expected
    ]

    blind = next(
        summary
        for summary in payload["summaries"]
        if summary["target_kind"] == "blind_aggregate"
    )
    assert blind["forecast_count"] == 2
    assert blind["unique_market_count"] == 1
    assert blind["excluded_count"] == 0
    assert blind["mean_brier_score"] is not None
    assert blind["mean_log_loss"] is not None
    assert len(blind["calibration_bins"]) == 5
    assert sum(bin_["forecast_count"] for bin_ in blind["calibration_bins"]) == 2
    assert blind["paired_market_baseline_count"] == 2
    assert blind["paired_market_baseline_unique_market_count"] == 1
    assert blind["mean_paired_brier_delta_vs_market"] is not None
    assert blind["paired_brier_delta_definition"] == "target_minus_market_baseline"

    missing = next(
        summary
        for summary in payload["summaries"]
        if summary["target_id"] == f"agent:{missing_agent}:blind_revision"
    )
    assert missing["forecast_count"] == 1
    assert missing["unique_market_count"] == 1
    assert missing["excluded_count"] == 1
    assert missing["exclusion_counts"] == [
        {"reason": "missing_probability", "count": 1}
    ]
    assert missing["paired_market_baseline_count"] == 1

    identity = blind["cohort"]
    assert identity["domain"] == "economics"
    assert identity["research_quality_version"] == 1
    assert len(identity["manifest_hash"]) == 64
    assert len(identity["config_hash"]) == 64
    assert len(identity["actual_model_fingerprint"]) == 64


async def test_evaluation_cohort_api_filters_after_complete_summarization(
    tmp_path: Path,
) -> None:
    factory = _factory()
    result = await _completed_result()
    missing_agent = result.blind_revisions[0].agent_id
    _persist_evaluations(factory, result, tmp_path)

    with _client(factory) as client:
        listed = client.get("/api/v1/evaluations/cohorts")
        cohort_id = listed.json()["summaries"][0]["cohort_id"]
        filtered = client.get(
            "/api/v1/evaluations/cohorts",
            params={
                "cohort_id": cohort_id,
                "target_kind": "agent",
                "agent_id": f"  {missing_agent}  ",
                "phase": "blind_revision",
                "domain": "  ECONOMICS  ",
            },
        )
        paged = client.get(
            "/api/v1/evaluations/cohorts",
            params={"limit": 2, "offset": 1},
        )
        invalid_hash = client.get(
            "/api/v1/evaluations/cohorts",
            params={"cohort_id": "A" * 64},
        )
        invalid_bucket_count = client.get(
            "/api/v1/evaluations/cohorts",
            params={"bucket_count": 0},
        )
        invalid_offset = client.get(
            "/api/v1/evaluations/cohorts",
            params={"offset": 1_000_001},
        )

    assert listed.status_code == 200
    assert filtered.status_code == 200
    assert filtered.json()["total"] == 1
    summary = filtered.json()["summaries"][0]
    assert summary["target_id"] == f"agent:{missing_agent}:blind_revision"
    assert summary["forecast_count"] == 1
    assert summary["excluded_count"] == 1
    assert paged.status_code == 200
    assert paged.json()["total"] == 21
    assert len(paged.json()["summaries"]) == 2
    assert invalid_hash.status_code == 422
    assert invalid_bucket_count.status_code == 422
    assert invalid_offset.status_code == 422


def test_evaluation_cohort_api_returns_an_explicit_empty_page() -> None:
    factory = _factory()

    with _client(factory) as client:
        response = client.get("/api/v1/evaluations/cohorts")

    assert response.status_code == 200
    assert response.json() == {
        "summaries": [],
        "total": 0,
        "limit": 100,
        "offset": 0,
        "bucket_count": 10,
    }


async def _completed_result() -> ForecastRunResult:
    return await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=_MARKET,
                title="Will the cohort fixture resolve yes?",
                category="Economics",
                rules_primary="Resolves Yes if the fixture condition is met.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.45,
                    no_ask=0.58,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run(_MARKET)


def _persist_evaluations(
    factory: sessionmaker[Session],
    result: ForecastRunResult,
    tmp_path: Path,
) -> None:
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(tmp_path / "blobs")
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(
            {
                "run_manifest": {
                    "version": 1,
                    "execution_mode": result.execution_mode.value,
                    "agent_roster": {
                        "agents": [
                            {"agent_id": forecast.agent_id}
                            for forecast in result.blind_forecasts
                        ]
                    },
                }
            }
        )
        for run_id in ("cohort-run-a", "cohort-run-b"):
            ForecastRunRepository(session).save_result(
                run_id=run_id,
                config_hash=config_hash,
                result=result,
            )
        missing = session.scalar(
            select(ForecastRow).where(
                ForecastRow.run_id == "cohort-run-b",
                ForecastRow.id == result.blind_revisions[0].forecast_id,
            )
        )
        assert missing is not None
        session.delete(missing)
        observation_id = _append_observation(
            session,
            blob_store,
            fetched_at=evaluated_at,
        )
        OutcomeRepository(session, blob_store).accept_outcome(
            observation_id,
            market_ticker=_MARKET,
            accepted_at=evaluated_at,
        )
        EvaluationRepository(session).evaluate_accepted_market(
            _MARKET,
            evaluated_at=evaluated_at,
        )


def _append_observation(
    session: Session,
    blob_store: BlobStore,
    *,
    fetched_at: datetime,
) -> str:
    payload: dict[str, JsonValue] = {
        "market": {
            "ticker": _MARKET,
            "status": "finalized",
            "result": "yes",
            "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
        }
    }
    artifact_hash = blob_store.put_json(payload)
    OperationRepository(session).submit(
        operation_id="cohort-outcome-sync",
        kind=OperationKind.OUTCOME_SYNC,
        idempotency_key="cohort-outcome-sync",
        request={"limit": 1},
    )
    ArtifactRepository(session, blob_store).register_blob(
        artifact_hash,
        content_type="application/json",
        created_at=fetched_at,
    )
    observation = OutcomeRepository(session).append_observation(
        OutcomeObservationInput(
            observation_id="cohort-outcome-observation",
            operation_id="cohort-outcome-sync",
            market_ticker=_MARKET,
            payload_ticker=_MARKET,
            provider=OutcomeProvider.KALSHI,
            endpoint_tier=OutcomeEndpointTier.LIVE,
            attempted_at=fetched_at,
            fetched_at=fetched_at,
            http_status=200,
            fetch_status=OutcomeFetchStatus.FETCHED,
            provider_status="finalized",
            observed_outcome=True,
            provider_resolved_at=fetched_at - timedelta(days=1),
            payload_artifact_hash=artifact_hash,
            disposition=OutcomeDisposition.ACCEPTED,
            issue=None,
        )
    )
    return observation.observation_id


def _evaluation_time(result: ForecastRunResult) -> datetime:
    last_stage_at = max(
        event.completed_at
        for event in result.stage_events
        if event.completed_at is not None
    )
    return last_stage_at + timedelta(days=2)


class _DormantOperationManager(ForecastOperationManager):
    async def start(self) -> None:
        return

    async def stop(self) -> None:
        return


def _client(factory: sessionmaker[Session]) -> TestClient:
    settings = _settings()
    return TestClient(
        create_app(
            factory,
            settings=settings,
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token="evaluation-cohort-csrf",
            ),
            operation_manager=_DormantOperationManager(
                settings=settings,
                session_factory=factory,
            ),
        ),
        base_url="http://testserver",
    )


def _settings() -> Settings:
    return load_settings().model_copy(
        update={"database": DatabaseSettings(url="sqlite+pysqlite:///:memory:")}
    )


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)
