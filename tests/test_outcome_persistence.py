from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import RunStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeProvider,
)
from oracle.evaluation.schemas import MarketOutcome
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import SchemaMigrationError
from oracle.persistence.models import (
    ArtifactRow,
    EvaluationRow,
    ForecastRunRow,
    MarketRow,
    OperationKind,
    OutcomeObservationRow,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    EvaluationRepository,
    OperationRepository,
    OutcomeConflictError,
    OutcomeObservationInput,
    OutcomeObservationRequiredError,
    OutcomeRepository,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope

_TICKER = "KXABC-26DEC31-T1"
_RESOLVED_AT = datetime(2026, 1, 1, tzinfo=UTC)
_ATTEMPTED_AT = datetime(2026, 1, 2, 0, 1, tzinfo=UTC)
_FETCHED_AT = datetime(2026, 1, 2, 0, 2, tzinfo=UTC)
_ACCEPTED_AT = datetime(2026, 1, 2, 0, 3, tzinfo=UTC)
_ARTIFACT_HASH = "a" * 64


def test_schema_seven_preserves_legacy_truth_with_matching_constraints() -> None:
    migrated = _legacy_v6_engine(outcome=1)

    create_schema(migrated)
    create_schema(migrated)

    with migrated.connect() as connection:
        inspector = inspect(connection)
        outcome_columns = {
            column["name"]: column for column in inspector.get_columns("outcomes")
        }
        checks = {
            check["name"] for check in inspector.get_check_constraints("outcomes")
        }
        foreign_keys = {
            tuple(key["constrained_columns"])
            for key in inspector.get_foreign_keys("outcomes")
        }
        indexes = {index["name"] for index in inspector.get_indexes("outcomes")}
        outcome = connection.exec_driver_sql(
            "SELECT market_ticker, outcome, accepted_observation_id, accepted_at, "
            "settlement_payload FROM outcomes"
        ).one()
        observation = connection.exec_driver_sql(
            "SELECT market_ticker, payload_ticker, provider, endpoint_tier, "
            "fetch_status, observed_outcome, provider_resolved_at, disposition, issue "
            "FROM outcome_observations"
        ).one()
        migration_name = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 7"
        ).scalar_one()

    assert outcome_columns["accepted_observation_id"]["nullable"] is False
    assert outcome_columns["accepted_at"]["nullable"] is False
    assert "ck_outcome_binary" in checks
    assert ("accepted_observation_id",) in foreign_keys
    assert "uq_outcomes_accepted_observation_id" in indexes
    assert tuple(outcome[:3]) == (_TICKER, 1, f"legacy:{_TICKER}")
    assert outcome.accepted_at is not None
    assert outcome.settlement_payload == '{"source":"legacy"}'
    assert tuple(observation) == (
        _TICKER,
        _TICKER,
        None,
        None,
        None,
        1,
        "2026-01-01T00:00:00+00:00",
        "accepted",
        None,
    )
    assert migration_name == "immutable_outcome_observations"

    fresh = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(fresh)
    fresh_inspector = inspect(fresh)
    fresh_columns = {
        column["name"]: column for column in fresh_inspector.get_columns("outcomes")
    }
    fresh_checks = {
        check["name"] for check in fresh_inspector.get_check_constraints("outcomes")
    }
    assert fresh_columns["accepted_observation_id"]["nullable"] is False
    assert fresh_columns["accepted_at"]["nullable"] is False
    assert fresh_checks == checks


@pytest.mark.parametrize("outcome", (2, 1.5, b"1"))
def test_schema_seven_rejects_nonbinary_legacy_truth(outcome: object) -> None:
    engine = _legacy_v6_engine(outcome=outcome)

    with pytest.raises(SchemaMigrationError, match="not exactly binary"):
        create_schema(engine)


@pytest.mark.parametrize(
    "statement",
    (
        "UPDATE outcome_observations SET disposition = 'rejected'",
        "DELETE FROM outcome_observations",
        "UPDATE outcomes SET outcome = 0",
        "DELETE FROM outcomes",
    ),
)
def test_schema_seven_rejects_direct_truth_mutation(statement: str) -> None:
    engine = _legacy_v6_engine(outcome=1)
    create_schema(engine)

    with engine.begin() as connection, pytest.raises(DatabaseError, match="append-only"):
        connection.exec_driver_sql(statement)


def test_observations_and_accepted_truth_round_trip_as_aware_immutable_records() -> None:
    factory = _factory()
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    observation = _accepted_observation("observation-1", "outcome-sync-1", outcome=True)

    with session_scope(factory) as session:
        stored, accepted = OutcomeRepository(session).append_and_accept_outcome(
            observation,
            accepted_at=_ACCEPTED_AT,
        )
        assert stored.attempted_at.tzinfo is UTC
        assert accepted.accepted_observation_id == "observation-1"

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        round_trip_observation = repository.get_observation("observation-1")
        round_trip_accepted = repository.get_accepted_outcome(_TICKER)
        status = repository.get_status(_TICKER)
        listed = repository.list_statuses()
        row = session.get(OutcomeRow, _TICKER)

    assert round_trip_observation is not None
    assert round_trip_observation.attempted_at == _ATTEMPTED_AT
    assert round_trip_observation.fetched_at == _FETCHED_AT
    assert round_trip_observation.provider_resolved_at == _RESOLVED_AT
    assert round_trip_observation.attempted_at.utcoffset() == timedelta(0)
    assert round_trip_observation.fetched_at is not None
    assert round_trip_observation.fetched_at.utcoffset() == timedelta(0)
    assert round_trip_accepted is not None
    assert round_trip_accepted.resolved_at == _RESOLVED_AT
    assert round_trip_accepted.accepted_at == _ACCEPTED_AT
    assert round_trip_accepted.resolved_at.utcoffset() == timedelta(0)
    assert round_trip_accepted.accepted_at.utcoffset() == timedelta(0)
    assert status is not None
    assert status.observation_count == 1
    assert status.latest_observation == round_trip_observation
    assert status.accepted == round_trip_accepted
    assert listed == (status,)
    assert row is not None
    assert row.accepted_observation_id == "observation-1"
    assert row.settlement_payload == {}
    assert "raw_payload" not in OutcomeObservationRow.__table__.columns


def test_acceptance_requires_registered_provenance_and_atomic_failure_rolls_back() -> None:
    factory = _factory()
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    unknown_artifact = replace(
        _accepted_observation("unknown-artifact", "outcome-sync-1", outcome=True),
        payload_artifact_hash="b" * 64,
    )

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        with pytest.raises(ValueError, match="unknown payload artifact"):
            repository.append_observation(unknown_artifact)
        assert repository.get_observation("unknown-artifact") is None

    _seed_operation(factory, "outcome-sync-2")
    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        with pytest.raises(ValueError, match="must not precede"):
            repository.append_and_accept_outcome(
                _accepted_observation("atomic-failure", "outcome-sync-2", outcome=True),
                accepted_at=_ATTEMPTED_AT,
            )
        assert repository.get_observation("atomic-failure") is None
        assert repository.get_accepted_outcome(_TICKER) is None


def test_logical_attempts_are_idempotent_but_later_syncs_remain_append_only() -> None:
    factory = _factory()
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    first = _accepted_observation("observation-1", "outcome-sync-1", outcome=True)

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        stored = repository.append_observation(first)
        duplicate_id = repository.append_observation(
            _accepted_observation("observation-other", "outcome-sync-1", outcome=True)
        )
        accepted = repository.accept_outcome(
            stored.observation_id,
            market_ticker=_TICKER,
            accepted_at=_ACCEPTED_AT,
        )
        assert duplicate_id.observation_id == stored.observation_id
        assert accepted.accepted_observation_id == stored.observation_id

    _seed_operation(factory, "outcome-sync-2")
    _seed_operation(factory, "outcome-sync-3")
    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        repeated_truth = repository.append_observation(
            _accepted_observation("observation-2", "outcome-sync-2", outcome=True)
        )
        still_first = repository.accept_outcome(
            repeated_truth.observation_id,
            market_ticker=_TICKER,
            accepted_at=_ACCEPTED_AT + timedelta(days=1),
        )
        conflicting = repository.append_observation(
            _accepted_observation("observation-3", "outcome-sync-3", outcome=False)
        )
        with pytest.raises(OutcomeConflictError, match="refusing conflicting outcome"):
            repository.accept_outcome(
                conflicting.observation_id,
                market_ticker=_TICKER,
                accepted_at=_ACCEPTED_AT + timedelta(days=1),
            )
        assert still_first.accepted_observation_id == "observation-1"

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        observations = repository.list_observations(market_ticker=_TICKER)
        final_accepted = repository.get_accepted_outcome(_TICKER)

    assert {observation.observation_id for observation in observations} == {
        "observation-1",
        "observation-2",
        "observation-3",
    }
    assert final_accepted is not None
    assert final_accepted.outcome is True
    assert final_accepted.accepted_observation_id == "observation-1"


def test_observation_validation_retains_mismatch_and_rejects_invalid_chronology() -> None:
    factory = _factory()
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    mismatch = OutcomeObservationInput(
        observation_id="mismatch-observation",
        operation_id="outcome-sync-1",
        market_ticker=_TICKER,
        payload_ticker="KXOTHER-26DEC31-T1",
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=OutcomeEndpointTier.LIVE,
        attempted_at=_ATTEMPTED_AT,
        fetched_at=_FETCHED_AT,
        http_status=200,
        fetch_status=OutcomeFetchStatus.FETCHED,
        provider_status="finalized",
        observed_outcome=None,
        provider_resolved_at=_FETCHED_AT + timedelta(seconds=1),
        payload_artifact_hash=_ARTIFACT_HASH,
        disposition=OutcomeDisposition.REJECTED,
        issue=OutcomeObservationIssue.TICKER_MISMATCH,
    )

    with session_scope(factory) as session:
        stored = OutcomeRepository(session).append_observation(mismatch)
    assert stored.payload_ticker == "KXOTHER-26DEC31-T1"
    assert stored.issue is OutcomeObservationIssue.TICKER_MISMATCH
    assert stored.provider_resolved_at == _FETCHED_AT + timedelta(seconds=1)

    _seed_operation(factory, "outcome-sync-2")
    naive = _accepted_observation("naive-observation", "outcome-sync-2", outcome=True)
    naive = replace(naive, attempted_at=datetime(2026, 1, 2, 0, 1))
    with (
        session_scope(factory) as session,
        pytest.raises(ValueError, match="timezone-aware"),
    ):
        OutcomeRepository(session).append_observation(naive)

    _seed_operation(factory, "outcome-sync-3")
    invalid = _accepted_observation("future-resolution", "outcome-sync-3", outcome=True)
    invalid = replace(
        invalid,
        provider_resolved_at=_FETCHED_AT + timedelta(seconds=1),
    )
    with (
        session_scope(factory) as session,
        pytest.raises(ValueError, match="cannot resolve after their fetch"),
    ):
        OutcomeRepository(session).append_observation(invalid)


def test_sync_queries_are_fair_deduplicated_and_keep_acceptance_separate() -> None:
    factory = _factory()
    base = datetime(2026, 2, 1, tzinfo=UTC)
    never_old = "KXNEVEROLD"
    never_new = "KXNEVERNEW"
    live_retry = "KXLIVERETRY"
    historical_retry = "KXHISTORICAL"
    live_not_found = "KXLIVE404"
    pending = "KXPENDING"
    accepted = "KXACCEPTED"
    tickers = (
        never_old,
        never_new,
        live_retry,
        historical_retry,
        live_not_found,
        pending,
        accepted,
    )

    with session_scope(factory) as session:
        session.add_all(_market(ticker) for ticker in tickers)
        session.add(_artifact())
        session.add_all(
            (
                _completed_run("run-never-old", never_old, base),
                _completed_run("run-never-old-later", never_old, base + timedelta(days=6)),
                _completed_run("run-never-new", never_new, base + timedelta(days=1)),
                _completed_run("run-live", live_retry, base + timedelta(days=2)),
                _completed_run(
                    "run-historical",
                    historical_retry,
                    base + timedelta(days=3),
                ),
                _completed_run("run-live-404", live_not_found, base + timedelta(days=4)),
                _completed_run("run-pending", pending, base + timedelta(days=5)),
                _completed_run("run-accepted", accepted, base + timedelta(days=6)),
            )
        )
        operations = OperationRepository(session)
        outcomes = OutcomeRepository(session)
        for index, ticker in enumerate(
            (live_retry, historical_retry, live_not_found, pending, accepted),
            start=1,
        ):
            operation_id = f"sync-query-{index}"
            operations.submit(
                operation_id=operation_id,
                kind=OperationKind.OUTCOME_SYNC,
                idempotency_key=f"idempotency-{operation_id}",
                request={"market_ticker": ticker},
            )
            attempted_at = base + timedelta(days=index + 1)
            observation = _accepted_observation_for_market(
                f"observation-query-{index}",
                operation_id,
                ticker,
                attempted_at=attempted_at,
            )
            if ticker == live_retry:
                observation = replace(
                    observation,
                    endpoint_tier=OutcomeEndpointTier.LIVE,
                    provider_status="open",
                    observed_outcome=None,
                    provider_resolved_at=None,
                    disposition=OutcomeDisposition.UNRESOLVED,
                    issue=OutcomeObservationIssue.NOT_FINALIZED,
                )
            elif ticker == historical_retry:
                observation = replace(
                    observation,
                    endpoint_tier=OutcomeEndpointTier.HISTORICAL,
                    http_status=500,
                    fetch_status=OutcomeFetchStatus.HTTP_ERROR,
                    provider_status=None,
                    observed_outcome=None,
                    provider_resolved_at=None,
                    disposition=OutcomeDisposition.FETCH_FAILED,
                    issue=OutcomeObservationIssue.HTTP_ERROR,
                )
            elif ticker == live_not_found:
                observation = replace(
                    observation,
                    endpoint_tier=OutcomeEndpointTier.LIVE,
                    payload_ticker=None,
                    http_status=404,
                    fetch_status=OutcomeFetchStatus.NOT_FOUND,
                    provider_status=None,
                    observed_outcome=None,
                    provider_resolved_at=None,
                    disposition=OutcomeDisposition.NOT_FOUND,
                    issue=OutcomeObservationIssue.NOT_FOUND,
                )
            stored = outcomes.append_observation(observation)
            if ticker == accepted:
                assert observation.fetched_at is not None
                outcomes.accept_outcome(
                    stored.observation_id,
                    market_ticker=ticker,
                    accepted_at=observation.fetched_at + timedelta(minutes=1),
                )

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        candidates = repository.list_sync_candidates()
        limited = repository.list_sync_candidates(limit=2)
        pending_observations = repository.list_pending_acceptance_observations()
        completed_runs = repository.list_completed_runs_for_market(never_old)
        with pytest.raises(ValueError, match="1 through 100"):
            repository.list_sync_candidates(limit=0)
        with pytest.raises(ValueError, match="1 through 100"):
            repository.list_pending_acceptance_observations(limit=101)

    assert [candidate.market_ticker for candidate in candidates] == [
        never_old,
        never_new,
        live_retry,
        historical_retry,
        live_not_found,
    ]
    assert [candidate.market_ticker for candidate in limited] == [
        never_old,
        never_new,
    ]
    assert candidates[0].last_attempted_at is None
    assert candidates[0].earliest_completed_at == base
    assert candidates[2].endpoint_tier is OutcomeEndpointTier.LIVE
    assert candidates[3].endpoint_tier is OutcomeEndpointTier.HISTORICAL
    assert candidates[4].endpoint_tier is OutcomeEndpointTier.HISTORICAL
    assert [observation.market_ticker for observation in pending_observations] == [
        pending
    ]
    assert [run.run_id for run in completed_runs] == [
        "run-never-old",
        "run-never-old-later",
    ]


def test_evaluation_debt_is_distinct_from_outcome_sync_debt() -> None:
    factory = _factory()
    base = datetime(2026, 3, 1, tzinfo=UTC)
    forecast_debt = "KXFORECASTDEBT"
    policy_debt = "KXPOLICYDEBT"
    clean = "KXCLEAN"

    with session_scope(factory) as session:
        session.add_all(_market(ticker) for ticker in (forecast_debt, policy_debt, clean))
        session.add(_artifact())
        session.add_all(
            (
                _completed_run("run-forecast-debt", forecast_debt, base),
                _completed_run(
                    "run-forecast-debt-later",
                    forecast_debt,
                    base + timedelta(days=5),
                ),
                _completed_run("run-policy-debt", policy_debt, base + timedelta(days=1)),
                _completed_run("run-clean", clean, base + timedelta(days=2)),
            )
        )
        operations = OperationRepository(session)
        outcomes = OutcomeRepository(session)
        for index, ticker in enumerate((forecast_debt, policy_debt, clean), start=1):
            operation_id = f"sync-debt-{index}"
            operations.submit(
                operation_id=operation_id,
                kind=OperationKind.OUTCOME_SYNC,
                idempotency_key=f"idempotency-{operation_id}",
                request={"market_ticker": ticker},
            )
            observation = _accepted_observation_for_market(
                f"observation-debt-{index}",
                operation_id,
                ticker,
                attempted_at=base + timedelta(hours=index),
            )
            outcomes.append_and_accept_outcome(
                observation,
                accepted_at=base + timedelta(hours=index, minutes=2),
            )

        session.add_all(
            (
                _evaluation("run-policy-debt"),
                _evaluation("run-clean"),
                _policy_decision(
                    "decision-policy-debt",
                    "run-policy-debt",
                    policy_debt,
                    base + timedelta(days=1),
                ),
                _policy_decision(
                    "decision-clean",
                    "run-clean",
                    clean,
                    base + timedelta(days=2),
                ),
                _policy_evaluation(
                    "decision-clean",
                    "run-clean",
                    clean,
                    base + timedelta(days=2),
                ),
            )
        )

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        debt = repository.list_evaluation_debt_markets()
        limited = repository.list_evaluation_debt_markets(limit=1)
        sync_candidates = repository.list_sync_candidates()

    assert debt == (forecast_debt, policy_debt)
    assert limited == (forecast_debt,)
    assert sync_candidates == ()


def test_direct_outcome_writer_fails_without_creating_inline_truth() -> None:
    factory = _factory()
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")

    with session_scope(factory) as session:
        with pytest.raises(
            OutcomeObservationRequiredError,
            match="artifact-backed observation",
        ):
            EvaluationRepository(session).save_outcome(
                MarketOutcome(
                    market_ticker=_TICKER,
                    resolved_at=_RESOLVED_AT,
                    outcome=True,
                    settlement_payload={"raw": "forbidden"},
                )
            )
        assert session.get(OutcomeRow, _TICKER) is None
        assert OutcomeRepository(session).list_observations() == ()


def test_artifact_registration_is_idempotent_and_verifies_metadata(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    digest = blob_store.put_json({"market": {"ticker": _TICKER}})

    with session_scope(factory) as session:
        registered = ArtifactRepository(session, blob_store).register_blob(
            digest,
            content_type="application/json",
            created_at=_FETCHED_AT,
        )
    with session_scope(factory) as session:
        repository = ArtifactRepository(session, blob_store)
        repeated = repository.register_blob(
            digest,
            content_type="application/json",
            created_at=_FETCHED_AT + timedelta(days=1),
        )
        with pytest.raises(ValueError, match="different metadata"):
            repository.register_blob(
                digest,
                content_type="text/plain",
                created_at=_FETCHED_AT,
            )

    assert registered == digest
    assert repeated == digest


def test_database_categorical_checks_match_canonical_provider_enums() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    checks = {
        check["name"]: str(check["sqltext"])
        for check in inspect(engine).get_check_constraints("outcome_observations")
    }

    assert _check_values(checks["ck_outcome_observation_provider"]) == {
        provider.value for provider in OutcomeProvider
    }
    assert _check_values(checks["ck_outcome_observation_endpoint_tier"]) == {
        endpoint_tier.value for endpoint_tier in OutcomeEndpointTier
    }
    assert _check_values(checks["ck_outcome_observation_fetch_status"]) == {
        fetch_status.value for fetch_status in OutcomeFetchStatus
    }
    assert _check_values(checks["ck_outcome_observation_disposition"]) == {
        disposition.value for disposition in OutcomeDisposition
    }
    assert _check_values(checks["ck_outcome_observation_issue"]) == {
        issue.value for issue in OutcomeObservationIssue
    }


def _check_values(sql: str) -> set[str]:
    return set(re.findall(r"'([^']+)'", sql))


def _accepted_observation(
    observation_id: str,
    operation_id: str,
    *,
    outcome: bool,
) -> OutcomeObservationInput:
    return OutcomeObservationInput(
        observation_id=observation_id,
        operation_id=operation_id,
        market_ticker=_TICKER,
        payload_ticker=_TICKER,
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=OutcomeEndpointTier.HISTORICAL,
        attempted_at=_ATTEMPTED_AT,
        fetched_at=_FETCHED_AT,
        http_status=200,
        fetch_status=OutcomeFetchStatus.FETCHED,
        provider_status="finalized",
        observed_outcome=outcome,
        provider_resolved_at=_RESOLVED_AT,
        payload_artifact_hash=_ARTIFACT_HASH,
        disposition=OutcomeDisposition.ACCEPTED,
        issue=None,
    )


def _accepted_observation_for_market(
    observation_id: str,
    operation_id: str,
    market_ticker: str,
    *,
    attempted_at: datetime,
) -> OutcomeObservationInput:
    return replace(
        _accepted_observation(observation_id, operation_id, outcome=True),
        market_ticker=market_ticker,
        payload_ticker=market_ticker,
        attempted_at=attempted_at,
        fetched_at=attempted_at + timedelta(minutes=1),
    )


def _market(ticker: str) -> MarketRow:
    return MarketRow(
        ticker=ticker,
        event_ticker=None,
        title=f"Outcome persistence test {ticker}",
        rules=None,
        settlement_sources=[],
        category=None,
        close_time=None,
        expected_expiration_time=None,
    )


def _artifact() -> ArtifactRow:
    return ArtifactRow(
        sha256=_ARTIFACT_HASH,
        content_type="application/json",
        byte_count=2,
        created_at=_ATTEMPTED_AT,
    )


def _completed_run(
    run_id: str,
    market_ticker: str,
    completed_at: datetime,
) -> ForecastRunRow:
    return ForecastRunRow(
        id=run_id,
        requested_market=market_ticker,
        market_ticker=market_ticker,
        status=RunStatus.COMPLETED.value,
        execution_mode="live",
        config_hash="c" * 64,
        created_at=completed_at - timedelta(minutes=1),
        completed_at=completed_at,
        error_type=None,
        error_message=None,
    )


def _evaluation(run_id: str) -> EvaluationRow:
    return EvaluationRow(
        run_id=run_id,
        phase="blind",
        brier_score=0.25,
        log_loss=0.69,
        calibration_bucket=5,
        payload={},
    )


def _policy_decision(
    decision_id: str,
    run_id: str,
    market_ticker: str,
    decided_at: datetime,
) -> PolicyDecisionRow:
    return PolicyDecisionRow(
        id=decision_id,
        run_id=run_id,
        market_ticker=market_ticker,
        policy_id="test-policy",
        source="production",
        action="NO EDGE",
        side=None,
        executable_price=None,
        fee_per_contract=0.0,
        point_edge=None,
        conservative_edge=None,
        primary_rejection_reason="below_threshold",
        domain=None,
        decided_at=decided_at,
        diagnostics={},
    )


def _policy_evaluation(
    decision_id: str,
    run_id: str,
    market_ticker: str,
    decided_at: datetime,
) -> PolicyEvaluationRow:
    return PolicyEvaluationRow(
        decision_id=decision_id,
        run_id=run_id,
        market_ticker=market_ticker,
        policy_id="test-policy",
        source="production",
        action="NO EDGE",
        side=None,
        outcome=1,
        resolved_at=_RESOLVED_AT,
        decided_at=decided_at,
        executable_price=None,
        fee_per_contract=0.0,
        point_edge=None,
        conservative_edge=None,
        primary_rejection_reason="below_threshold",
        realized_return=None,
        hit=None,
    )


def _factory() -> sessionmaker[Session]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    return create_session_factory(engine)


def _seed_market_operation_and_artifact(
    factory: sessionmaker[Session],
    *,
    operation_id: str,
) -> None:
    with session_scope(factory) as session:
        session.add(
            MarketRow(
                ticker=_TICKER,
                event_ticker=None,
                title="Outcome persistence test",
                rules=None,
                settlement_sources=[],
                category=None,
                close_time=None,
                expected_expiration_time=None,
            )
        )
        session.add(
            ArtifactRow(
                sha256=_ARTIFACT_HASH,
                content_type="application/json",
                byte_count=2,
                created_at=_ATTEMPTED_AT,
            )
        )
        OperationRepository(session).submit(
            operation_id=operation_id,
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key=f"idempotency-{operation_id}",
            request={"market_ticker": _TICKER},
        )


def _seed_operation(factory: sessionmaker[Session], operation_id: str) -> None:
    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id=operation_id,
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key=f"idempotency-{operation_id}",
            request={"market_ticker": _TICKER},
        )


def _legacy_v6_engine(*, outcome: object) -> Engine:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations VALUES "
            "(1, 'initial_runtime_schema', '2026-01-01'), "
            "(2, 'market_reveal_purpose', '2026-01-01'), "
            "(3, 'durable_operations_and_research_coverage', '2026-01-01'), "
            "(4, 'truthful_execution_provenance', '2026-01-01'), "
            "(5, 'research_quality_truth_gate', '2026-01-01'), "
            "(6, 'durable_operation_lifecycle', '2026-01-01')"
        )
        connection.exec_driver_sql(
            "CREATE TABLE outcomes ("
            "market_ticker VARCHAR(128) PRIMARY KEY, resolved_at DATETIME NOT NULL, "
            "outcome INTEGER NOT NULL, settlement_payload JSON NOT NULL)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)"
        )
        connection.exec_driver_sql(
            "INSERT INTO markets VALUES (?)",
            (_TICKER,),
        )
        connection.exec_driver_sql(
            "CREATE TABLE operations (id VARCHAR(64) PRIMARY KEY)"
        )
        connection.exec_driver_sql(
            "CREATE TABLE artifacts (sha256 VARCHAR(64) PRIMARY KEY)"
        )
        connection.exec_driver_sql(
            "INSERT INTO outcomes VALUES (?, '2026-01-01 00:00:00+00:00', ?, "
            "'{\"source\":\"legacy\"}')",
            (_TICKER, outcome),
        )
    return engine
