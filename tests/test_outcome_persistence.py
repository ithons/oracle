from __future__ import annotations

import re
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, func, inspect, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, RunStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeEvidenceIntegrityError,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeProvider,
)
from oracle.evaluation.schemas import MarketOutcome
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.integrity import build_operation_event_hash
from oracle.persistence.migrations import MIGRATIONS, SchemaMigrationError
from oracle.persistence.models import (
    ArtifactRow,
    Base,
    EvaluationRecordRow,
    ForecastRunRow,
    MarketRow,
    OperationEventRow,
    OperationKind,
    OperationRow,
    OutcomeObservationRow,
    OutcomeRow,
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
_TRUSTED_TICKER = "KXABC-26DEC31-T2"
_RESOLVED_AT = datetime(2026, 1, 1, tzinfo=UTC)
_ATTEMPTED_AT = datetime(2026, 1, 2, 0, 1, tzinfo=UTC)
_FETCHED_AT = datetime(2026, 1, 2, 0, 2, tzinfo=UTC)
_ACCEPTED_AT = datetime(2026, 1, 2, 0, 3, tzinfo=UTC)
_ARTIFACT_HASH = "a" * 64


def test_schema_twelve_rejects_unverifiable_legacy_truth_with_matching_constraints() -> None:
    migrated = _legacy_v6_engine(outcome=1)

    create_schema(migrated)
    create_schema(migrated)

    with migrated.connect() as connection:
        inspector = inspect(connection)
        outcome_columns = {column["name"]: column for column in inspector.get_columns("outcomes")}
        checks = {check["name"] for check in inspector.get_check_constraints("outcomes")}
        foreign_keys = {
            tuple(key["constrained_columns"]) for key in inspector.get_foreign_keys("outcomes")
        }
        indexes = {index["name"] for index in inspector.get_indexes("outcomes")}
        outcome = connection.exec_driver_sql(
            "SELECT market_ticker, outcome, accepted_observation_id, accepted_at, "
            "settlement_payload FROM outcomes"
        ).one_or_none()
        observation = connection.exec_driver_sql(
            "SELECT market_ticker, payload_ticker, provider, endpoint_tier, "
            "fetched_at, fetch_status, observed_outcome, provider_resolved_at, "
            "disposition, issue "
            "FROM outcome_observations"
        ).one()
        migration_seven = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 7"
        ).scalar_one()
        migration_twelve = connection.exec_driver_sql(
            "SELECT name FROM schema_migrations WHERE version = 12"
        ).scalar_one()

    assert outcome_columns["accepted_observation_id"]["nullable"] is False
    assert outcome_columns["accepted_at"]["nullable"] is False
    assert "ck_outcome_binary" in checks
    assert ("accepted_observation_id",) in foreign_keys
    assert "uq_outcomes_accepted_observation_id" in indexes
    assert outcome is None
    assert tuple(observation) == (
        _TICKER,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        "rejected",
        "invalid_payload",
    )
    assert migration_seven == "immutable_outcome_observations"
    assert migration_twelve == "revalidate_legacy_outcomes"

    fresh = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(fresh)
    fresh_inspector = inspect(fresh)
    fresh_columns = {column["name"]: column for column in fresh_inspector.get_columns("outcomes")}
    fresh_checks = {check["name"] for check in fresh_inspector.get_check_constraints("outcomes")}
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
    ),
)
def test_schema_twelve_restores_legacy_observation_immutability(statement: str) -> None:
    engine = _legacy_v6_engine(outcome=1)
    create_schema(engine)

    with engine.begin() as connection, pytest.raises(DatabaseError, match="append-only"):
        connection.exec_driver_sql(statement)


def test_schema_twelve_reopens_legacy_outcome_without_touching_provider_evidence(
    tmp_path: Path,
) -> None:
    engine = _schema_eleven_engine()
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    operation_id = "trusted-outcome-sync"

    with session_scope(factory) as session:
        session.add_all(
            (
                _market(_TICKER),
                _market(_TRUSTED_TICKER),
                _completed_run("legacy-outcome-run", _TICKER, _ACCEPTED_AT),
                _completed_run("trusted-outcome-run", _TRUSTED_TICKER, _ACCEPTED_AT),
            )
        )
        operation, event = _schema_twelve_outcome_operation(
            operation_id,
            market_ticker=_TRUSTED_TICKER,
        )
        session.add_all((operation, event))

    with session_scope(factory) as session:
        trusted_input = _accepted_observation_for_market(
            "trusted-observation",
            operation_id,
            _TRUSTED_TICKER,
            attempted_at=_ATTEMPTED_AT,
        )
        trusted_input = _register_evidence(session, blob_store, trusted_input)
        OutcomeRepository(session, blob_store).append_and_accept_outcome(
            trusted_input,
            accepted_at=_ACCEPTED_AT,
        )
        session.add(
            OutcomeObservationRow(
                id=f"legacy:{_TICKER}",
                operation_id=None,
                market_ticker=_TICKER,
                payload_ticker=_TICKER,
                provider=None,
                endpoint_tier=None,
                attempted_at=_ACCEPTED_AT,
                fetched_at=_ACCEPTED_AT,
                http_status=None,
                fetch_status=None,
                provider_status="legacy_import",
                observed_outcome=1,
                provider_resolved_at=_RESOLVED_AT,
                payload_artifact_hash=None,
                disposition=OutcomeDisposition.ACCEPTED.value,
                issue=None,
            )
        )
        session.add(
            OutcomeRow(
                market_ticker=_TICKER,
                resolved_at=_RESOLVED_AT,
                outcome=1,
                accepted_observation_id=f"legacy:{_TICKER}",
                accepted_at=_ACCEPTED_AT,
                settlement_payload={"source": "legacy"},
            )
        )
        session.add_all(
            (
                _evaluation_record(
                    "legacy-evaluation",
                    run_id="legacy-outcome-run",
                    market_ticker=_TICKER,
                    observation_id=f"legacy:{_TICKER}",
                ),
                _evaluation_record(
                    "trusted-evaluation",
                    run_id="trusted-outcome-run",
                    market_ticker=_TRUSTED_TICKER,
                    observation_id="trusted-observation",
                ),
                _policy_evaluation(
                    "legacy-policy-evaluation",
                    run_id="legacy-outcome-run",
                    market_ticker=_TICKER,
                ),
                _policy_evaluation(
                    "trusted-policy-evaluation",
                    run_id="trusted-outcome-run",
                    market_ticker=_TRUSTED_TICKER,
                ),
            )
        )

    create_schema(engine)

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        legacy = repository.get_observation(f"legacy:{_TICKER}")
        trusted = repository.get_observation("trusted-observation")
        sync_candidates = repository.list_sync_candidates()
        evaluation_debt = repository.list_evaluation_debt_markets()
        evaluation_count = session.scalar(select(func.count()).select_from(EvaluationRecordRow))
        evaluation_ids = tuple(
            session.scalars(select(EvaluationRecordRow.id).order_by(EvaluationRecordRow.id))
        )
        policy_evaluation_ids = tuple(
            session.scalars(
                select(PolicyEvaluationRow.decision_id).order_by(PolicyEvaluationRow.decision_id)
            )
        )
        legacy_outcome = repository.get_accepted_outcome(_TICKER)
        trusted_outcome = repository.get_accepted_outcome(_TRUSTED_TICKER)

    assert legacy is not None
    assert legacy.disposition is OutcomeDisposition.REJECTED
    assert legacy.issue is OutcomeObservationIssue.INVALID_PAYLOAD
    assert legacy.payload_ticker is None
    assert legacy.fetched_at is None
    assert legacy.observed_outcome is None
    assert legacy.provider_resolved_at is None
    assert legacy_outcome is None
    assert trusted is not None
    assert trusted.disposition is OutcomeDisposition.ACCEPTED
    assert trusted.provider is OutcomeProvider.KALSHI
    assert trusted_outcome is not None
    assert trusted_outcome.accepted_observation_id == "trusted-observation"
    assert tuple(candidate.market_ticker for candidate in sync_candidates) == (_TICKER,)
    assert sync_candidates[0].endpoint_tier is OutcomeEndpointTier.LIVE
    assert evaluation_debt == (_TRUSTED_TICKER,)
    assert evaluation_count == 1
    assert evaluation_ids == ("trusted-evaluation",)
    assert policy_evaluation_ids == ("trusted-policy-evaluation",)

    with engine.connect() as connection:
        assert (
            connection.exec_driver_sql(
                "SELECT name FROM schema_migrations WHERE version = 12"
            ).scalar_one()
            == "revalidate_legacy_outcomes"
        )

    for statement in (
        "UPDATE outcome_observations SET issue = NULL WHERE id = 'legacy:KXABC-26DEC31-T1'",
        "DELETE FROM outcome_observations WHERE id = 'legacy:KXABC-26DEC31-T1'",
        "UPDATE outcomes SET outcome = 0 WHERE market_ticker = 'KXABC-26DEC31-T2'",
        "DELETE FROM outcomes WHERE market_ticker = 'KXABC-26DEC31-T2'",
        "DELETE FROM evaluation_records",
        "DELETE FROM policy_evaluations",
    ):
        with engine.begin() as connection, pytest.raises(DatabaseError, match="append-only"):
            connection.exec_driver_sql(statement)


def test_observations_and_accepted_truth_round_trip_as_aware_immutable_records(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    observation = _accepted_observation("observation-1", "outcome-sync-1", outcome=True)

    with session_scope(factory) as session:
        observation = _register_evidence(session, blob_store, observation)
        stored, accepted = OutcomeRepository(session, blob_store).append_and_accept_outcome(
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


def test_acceptance_without_blob_store_fails_explicitly(tmp_path: Path) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")

    with session_scope(factory) as session:
        observation = _register_evidence(
            session,
            blob_store,
            _accepted_observation("observation-1", "outcome-sync-1", outcome=True),
        )
        stored = OutcomeRepository(session, blob_store).append_observation(observation)
        with pytest.raises(
            OutcomeEvidenceIntegrityError,
            match="requires a BlobStore evidence verifier",
        ):
            OutcomeRepository(session).accept_outcome(
                stored.observation_id,
                market_ticker=_TICKER,
                accepted_at=_ACCEPTED_AT,
            )
        assert session.get(OutcomeRow, _TICKER) is None


def test_acceptance_requires_registered_provenance_and_atomic_failure_rolls_back(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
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
        observation = _register_evidence(
            session,
            blob_store,
            _accepted_observation("atomic-failure", "outcome-sync-2", outcome=True),
        )
        repository = OutcomeRepository(session, blob_store)
        with pytest.raises(ValueError, match="must not precede"):
            repository.append_and_accept_outcome(
                observation,
                accepted_at=_ATTEMPTED_AT,
            )
        assert repository.get_observation("atomic-failure") is None
        assert repository.get_accepted_outcome(_TICKER) is None


def test_logical_attempts_are_idempotent_but_later_syncs_remain_append_only(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_market_operation_and_artifact(factory, operation_id="outcome-sync-1")
    first = _accepted_observation("observation-1", "outcome-sync-1", outcome=True)

    with session_scope(factory) as session:
        first = _register_evidence(session, blob_store, first)
        duplicate = _register_evidence(
            session,
            blob_store,
            _accepted_observation("observation-other", "outcome-sync-1", outcome=True),
        )
        repository = OutcomeRepository(session, blob_store)
        stored = repository.append_observation(first)
        duplicate_id = repository.append_observation(duplicate)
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
        repository = OutcomeRepository(session, blob_store)
        repeated = _register_evidence(
            session,
            blob_store,
            _accepted_observation("observation-2", "outcome-sync-2", outcome=True),
        )
        repeated_truth = repository.append_observation(repeated)
        still_first = repository.accept_outcome(
            repeated_truth.observation_id,
            market_ticker=_TICKER,
            accepted_at=_ACCEPTED_AT + timedelta(days=1),
        )
        conflict = _register_evidence(
            session,
            blob_store,
            _accepted_observation("observation-3", "outcome-sync-3", outcome=False),
        )
        conflicting = repository.append_observation(conflict)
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


def test_sync_queries_are_fair_deduplicated_and_keep_acceptance_separate(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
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
        outcomes = OutcomeRepository(session, blob_store)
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
            if ticker == accepted:
                observation = _register_evidence(session, blob_store, observation)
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
    assert [observation.market_ticker for observation in pending_observations] == [pending]
    assert [run.run_id for run in completed_runs] == [
        "run-never-old",
        "run-never-old-later",
    ]


def test_evaluation_debt_is_distinct_from_outcome_sync_debt(tmp_path: Path) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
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
        outcomes = OutcomeRepository(session, blob_store)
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
            observation = _register_evidence(session, blob_store, observation)
            outcomes.append_and_accept_outcome(
                observation,
                accepted_at=base + timedelta(hours=index, minutes=2),
            )

    with session_scope(factory) as session:
        repository = OutcomeRepository(session)
        debt = repository.list_evaluation_debt_markets()
        limited = repository.list_evaluation_debt_markets(limit=1)
        sync_candidates = repository.list_sync_candidates()

    assert debt == (forecast_debt, policy_debt, clean)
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


def _register_evidence(
    session: Session,
    blob_store: BlobStore,
    observation: OutcomeObservationInput,
) -> OutcomeObservationInput:
    assert observation.payload_ticker is not None
    assert observation.observed_outcome is not None
    assert observation.provider_resolved_at is not None
    raw_payload: dict[str, JsonValue] = {
        "market": {
            "ticker": observation.payload_ticker,
            "status": observation.provider_status,
            "result": "yes" if observation.observed_outcome else "no",
            "settlement_ts": observation.provider_resolved_at.isoformat(),
        }
    }
    digest = blob_store.put_json(raw_payload)
    ArtifactRepository(session, blob_store).register_blob(
        digest,
        content_type="application/json",
        created_at=observation.fetched_at or observation.attempted_at,
    )
    return replace(observation, payload_artifact_hash=digest)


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


def _schema_twelve_outcome_operation(
    operation_id: str,
    *,
    market_ticker: str,
) -> tuple[OperationRow, OperationEventRow]:
    request: dict[str, JsonValue] = {"market_ticker": market_ticker}
    request_hash = sha256_json(request)
    operation = OperationRow(
        id=operation_id,
        kind=OperationKind.OUTCOME_SYNC.value,
        status="queued",
        idempotency_key=f"{operation_id}-key",
        request_hash=request_hash,
        request_payload=request,
        result_hash=None,
        result_payload=None,
        run_id=None,
        current_stage=None,
        created_at=_ATTEMPTED_AT,
        started_at=None,
        completed_at=None,
        cancel_requested_at=None,
        error_type=None,
        error_message=None,
        acknowledged_at=None,
        retry_of_operation_id=None,
    )
    event_payload: dict[str, JsonValue] = {}
    event = OperationEventRow(
        operation_id=operation_id,
        sequence=1,
        event_kind="status",
        operation_status="queued",
        stage_name=None,
        stage_status=None,
        payload=event_payload,
        created_at=_ATTEMPTED_AT,
        previous_hash=None,
        event_hash=build_operation_event_hash(
            operation_id=operation_id,
            sequence=1,
            event_kind="status",
            operation_status="queued",
            stage_name=None,
            stage_status=None,
            payload=event_payload,
            created_at=_ATTEMPTED_AT,
            previous_hash=None,
        ),
    )
    return operation, event


def _evaluation_record(
    evaluation_id: str,
    *,
    run_id: str,
    market_ticker: str,
    observation_id: str,
) -> EvaluationRecordRow:
    return EvaluationRecordRow(
        id=evaluation_id,
        derivation_hash="d" * 64,
        source_hash="s" * 64,
        evaluator_version=2,
        run_id=run_id,
        market_ticker=market_ticker,
        target_kind="market_baseline",
        target_id=f"{run_id}:market",
        agent_id=None,
        phase=None,
        status="scored",
        probability=0.6,
        outcome=1,
        target_timestamp=_ACCEPTED_AT - timedelta(days=1),
        resolved_at=_RESOLVED_AT,
        outcome_observation_id=observation_id,
        evaluated_at=_ACCEPTED_AT,
        brier_score=0.16,
        log_loss=0.51,
        calibration_bucket=6,
        exclusion_reason=None,
        exclusion_detail=None,
        cohort_id="h" * 64,
        manifest_hash="m" * 64,
        config_hash="c" * 64,
        actual_model_fingerprint="f" * 64,
        research_quality_status="pass",
        research_quality_version=1,
        execution_mode="live",
        domain=None,
        source_type="market_baseline",
        source_id=None,
        source_stage_id=None,
        derivation_json={"fixture": evaluation_id},
        payload={"fixture": evaluation_id},
    )


def _policy_evaluation(
    decision_id: str,
    *,
    run_id: str,
    market_ticker: str,
) -> PolicyEvaluationRow:
    return PolicyEvaluationRow(
        decision_id=decision_id,
        run_id=run_id,
        market_ticker=market_ticker,
        policy_id="policy-v1",
        source="forecast",
        action="buy",
        side="yes",
        outcome=1,
        resolved_at=_RESOLVED_AT,
        decided_at=_ACCEPTED_AT - timedelta(days=1),
        executable_price=0.4,
        fee_per_contract=0.01,
        point_edge=0.2,
        conservative_edge=0.1,
        primary_rejection_reason=None,
        realized_return=0.59,
        hit=1,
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


def _schema_eleven_engine() -> Engine:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE schema_migrations ("
            "version INTEGER PRIMARY KEY, name VARCHAR(128) NOT NULL UNIQUE, "
            "applied_at DATETIME NOT NULL)"
        )
        for migration in MIGRATIONS:
            if migration.version > 11:
                break
            migration.upgrade(connection)
            connection.exec_driver_sql(
                "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)",
                (migration.version, migration.name, "2026-01-01 00:00:00"),
            )
    return engine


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
        connection.exec_driver_sql("CREATE TABLE markets (ticker VARCHAR(128) PRIMARY KEY)")
        Base.metadata.tables["forecast_runs"].create(connection)
        connection.exec_driver_sql(
            "INSERT INTO markets VALUES (?)",
            (_TICKER,),
        )
        Base.metadata.tables["operations"].create(connection)
        connection.exec_driver_sql("CREATE TABLE artifacts (sha256 VARCHAR(64) PRIMARY KEY)")
        connection.exec_driver_sql(
            "CREATE TABLE tool_calls (id VARCHAR(64) PRIMARY KEY, error TEXT)"
        )
        connection.exec_driver_sql("CREATE TABLE llm_calls (run_id VARCHAR(64), sequence INTEGER)")
        connection.exec_driver_sql(
            "INSERT INTO outcomes VALUES (?, '2026-01-01 00:00:00+00:00', ?, "
            '\'{"source":"legacy"}\')',
            (_TICKER, outcome),
        )
    return engine
