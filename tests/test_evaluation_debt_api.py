from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.jobs import ForecastOperationManager
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.evaluation.debt import (
    EvaluationCoverageStatus,
    EvaluationDebtIntegrityError,
    EvaluationDebtReason,
    EvaluationDebtRepository,
    EvaluationRunCoverage,
)
from oracle.persistence.repositories import EvaluationConflictError
from oracle.persistence.session import create_schema, create_session_factory


def test_evaluation_debt_api_filters_before_pagination_with_global_totals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs = _coverage_fixture()
    monkeypatch.setattr(
        EvaluationDebtRepository,
        "list_run_coverage",
        lambda _repository: runs,
    )

    with _client(_factory()) as client:
        response = client.get(
            "/api/v1/evaluations/debt",
            params=[
                ("status", "debt"),
                ("status", "blocked"),
                ("limit", "1"),
                ("offset", "1"),
            ],
        )
        market_response = client.get(
            "/api/v1/evaluations/debt",
            params={"market": "  KX-MARKET-A  ", "retryable": "true"},
        )

    assert response.status_code == 200
    payload = response.json()
    assert payload["total_run_count"] == 4
    assert payload["filtered_run_count"] == 2
    assert payload["limit"] == 1
    assert payload["offset"] == 1
    assert [run["run_id"] for run in payload["runs"]] == ["blocked-run"]
    assert payload["summary"]["completed_run_count"] == 4
    assert payload["summary"]["debt_run_count"] == 2
    assert payload["summary"]["no_accepted_outcome_run_count"] == 1
    assert payload["summary"]["complete_with_exclusions_run_count"] == 1
    assert len(payload["markets"]) == 3

    assert market_response.status_code == 200
    market_payload = market_response.json()
    assert market_payload["total_run_count"] == 4
    assert market_payload["filtered_run_count"] == 1
    assert [run["run_id"] for run in market_payload["runs"]] == ["debt-run"]


def test_evaluation_debt_api_keeps_non_debt_states_truthful(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        EvaluationDebtRepository,
        "list_run_coverage",
        lambda _repository: _coverage_fixture(),
    )

    with _client(_factory()) as client:
        response = client.get("/api/v1/evaluations/debt")

    assert response.status_code == 200
    runs = {run["run_id"]: run for run in response.json()["runs"]}
    awaiting = runs["awaiting-run"]
    assert awaiting["status"] == "no_accepted_outcome"
    assert awaiting["is_debt"] is False
    assert awaiting["reasons"] == []

    excluded = runs["excluded-run"]
    assert excluded["status"] == "complete_with_exclusions"
    assert excluded["is_debt"] is False
    assert excluded["excluded_target_count"] == 1
    assert excluded["missing_target_ids"] == []


@pytest.mark.parametrize(
    "params",
    [
        {"status": "unknown"},
        {"market": "   "},
        {"market": "X" * 129},
        {"retryable": "sometimes"},
        {"limit": "0"},
        {"offset": "1000001"},
    ],
)
def test_evaluation_debt_api_rejects_invalid_filters(
    params: dict[str, str],
) -> None:
    with _client(_factory()) as client:
        response = client.get("/api/v1/evaluations/debt", params=params)

    assert response.status_code == 422


@pytest.mark.parametrize(
    ("error", "secret"),
    [
        (
            EvaluationDebtIntegrityError("operation op-secret failed its integrity check"),
            "op-secret",
        ),
        (
            EvaluationConflictError("evaluation eval-secret conflicts with accepted truth"),
            "eval-secret",
        ),
    ],
)
def test_evaluation_debt_api_fails_closed_without_leaking_record_ids(
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    secret: str,
) -> None:
    def raise_integrity_error(
        _repository: EvaluationDebtRepository,
    ) -> tuple[EvaluationRunCoverage, ...]:
        raise error

    monkeypatch.setattr(
        EvaluationDebtRepository,
        "list_run_coverage",
        raise_integrity_error,
    )

    with _client(_factory()) as client:
        response = client.get("/api/v1/evaluations/debt")

    assert response.status_code == 409
    assert response.json() == {
        "detail": "Stored evaluation history failed debt integrity validation."
    }
    assert secret not in response.text


def test_evaluation_debt_api_reports_database_unavailability(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def raise_unavailable(
        _repository: EvaluationDebtRepository,
    ) -> tuple[EvaluationRunCoverage, ...]:
        raise OperationalError("SELECT secret", {}, RuntimeError("database unavailable"))

    monkeypatch.setattr(
        EvaluationDebtRepository,
        "list_run_coverage",
        raise_unavailable,
    )

    with _client(_factory()) as client:
        response = client.get("/api/v1/evaluations/debt")

    assert response.status_code == 503
    assert response.json() == {"detail": "Evaluation debt records are unavailable."}
    assert "SELECT" not in response.text


def test_evaluation_debt_api_returns_an_explicit_empty_report() -> None:
    with _client(_factory()) as client:
        response = client.get("/api/v1/evaluations/debt")

    assert response.status_code == 200
    payload = response.json()
    assert payload["runs"] == []
    assert payload["markets"] == []
    assert payload["total_run_count"] == 0
    assert payload["filtered_run_count"] == 0
    assert payload["summary"]["completed_run_count"] == 0
    assert payload["summary"]["debt_run_count"] == 0
    assert payload["limit"] == 100
    assert payload["offset"] == 0


def _coverage_fixture() -> tuple[EvaluationRunCoverage, ...]:
    return (
        EvaluationRunCoverage(
            run_id="excluded-run",
            market_ticker="KX-MARKET-A",
            status=EvaluationCoverageStatus.COMPLETE_WITH_EXCLUSIONS,
            is_debt=False,
            retryable=False,
            expected_target_count=1,
            stored_target_count=1,
            scored_target_count=0,
            excluded_target_count=1,
            expected_policy_count=0,
            stored_policy_count=0,
            scoring_attempt_count=1,
        ),
        EvaluationRunCoverage(
            run_id="debt-run",
            market_ticker="KX-MARKET-A",
            status=EvaluationCoverageStatus.DEBT,
            is_debt=True,
            reasons=(EvaluationDebtReason.MISSING_EVALUATION,),
            retryable=True,
            expected_target_count=1,
            stored_target_count=0,
            scored_target_count=0,
            excluded_target_count=0,
            missing_target_ids=("target-a",),
            expected_policy_count=0,
            stored_policy_count=0,
            scoring_attempt_count=0,
        ),
        EvaluationRunCoverage(
            run_id="awaiting-run",
            market_ticker="KX-MARKET-WAIT",
            status=EvaluationCoverageStatus.NO_ACCEPTED_OUTCOME,
            is_debt=False,
            retryable=False,
            stored_target_count=0,
            scored_target_count=0,
            excluded_target_count=0,
            stored_policy_count=0,
            scoring_attempt_count=0,
        ),
        EvaluationRunCoverage(
            run_id="blocked-run",
            market_ticker="KX-MARKET-B",
            status=EvaluationCoverageStatus.BLOCKED,
            is_debt=True,
            reasons=(EvaluationDebtReason.INVALID_SOURCE_GRAPH,),
            retryable=False,
            stored_target_count=0,
            scored_target_count=0,
            excluded_target_count=0,
            stored_policy_count=0,
            scoring_attempt_count=1,
            blocking_error_type="EvaluationProvenanceError",
        ),
    )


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
                csrf_token="evaluation-debt-csrf",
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
