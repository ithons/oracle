from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, JsonValue, RunStatus, StageStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeObservationResult,
    OutcomeProvider,
)
from oracle.evaluation.outcome_sync import (
    OutcomeSyncPartialError,
    OutcomeSyncService,
)
from oracle.forecasting.schemas import (
    AgentRole,
    ForecastEstimate,
    GenerationMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AgentRow,
    AgentRunRow,
    AggregationRow,
    ArtifactRow,
    ConfigSnapshotRow,
    EvaluationRecordRow,
    ForecastRow,
    ForecastRunRow,
    MarketRevealRow,
    MarketRow,
    OperationKind,
    OutcomeObservationRow,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
    ResearchQualityReportRow,
    RunStageRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    EvaluationRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeObservationRecord,
    OutcomeRepository,
    RunEvaluationResult,
    build_config_hash,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.recommendation.schemas import MarketReveal

_TICKER = "KXABC-26DEC31-T1"
_OTHER_TICKER = "KXDEF-26DEC31-T1"
_NOW = datetime(2026, 7, 31, 12, tzinfo=UTC)


async def test_live_not_found_promotes_only_the_next_operation_to_historical(
    tmp_path: Path,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-live")
    _seed_operation(factory, "sync-historical")
    provider = _SequenceProvider(
        (
            _not_found_result(_TICKER, OutcomeEndpointTier.LIVE),
            _accepted_result(_TICKER, OutcomeEndpointTier.HISTORICAL),
        )
    )
    service = _service(factory, provider, tmp_path)

    first = await service.synchronize(operation_id="sync-live", limit=1)
    second = await service.synchronize(operation_id="sync-historical", limit=1)

    assert first.provider_requests == 1
    assert first.unresolved_markets == (_TICKER,)
    assert second.provider_requests == 1
    assert second.outcomes_accepted == 1
    assert second.evaluated_runs == 1
    assert second.forecast_evaluations == 6
    assert second.policy_evaluations == 0
    assert provider.calls == [
        (_TICKER, OutcomeEndpointTier.LIVE),
        (_TICKER, OutcomeEndpointTier.HISTORICAL),
    ]
    with session_scope(factory) as session:
        observations = OutcomeRepository(session).list_observations(market_ticker=_TICKER)
        accepted = OutcomeRepository(session).get_accepted_outcome(_TICKER)
    assert {item.endpoint_tier for item in observations} == {
        OutcomeEndpointTier.LIVE,
        OutcomeEndpointTier.HISTORICAL,
    }
    assert accepted is not None


async def test_pending_acceptance_uses_no_provider_call(tmp_path: Path) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-observed")
    _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="pending-observation",
    )
    _seed_operation(factory, "sync-debt")
    provider = _NeverProvider()

    summary = await OutcomeSyncService(
        session_factory=factory,
        provider=provider,
        blob_store=blob_store,
        clock=lambda: _NOW + timedelta(minutes=3),
    ).synchronize(operation_id="sync-debt")

    assert summary.provider_requests == 0
    assert summary.outcomes_accepted == 1
    assert summary.evaluated_runs == 1
    assert summary.forecast_evaluations == 6
    assert summary.policy_evaluations == 0
    assert summary.debt_markets == (_TICKER,)
    assert provider.calls == []


async def test_accepted_evaluation_debt_uses_no_provider_call(tmp_path: Path) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-observed")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="accepted-observation",
    )
    with session_scope(factory) as session:
        OutcomeRepository(session, blob_store).accept_outcome(
            observation.observation_id,
            market_ticker=_TICKER,
            accepted_at=_NOW + timedelta(minutes=3),
        )
    _seed_operation(factory, "sync-debt")
    provider = _NeverProvider()

    summary = await OutcomeSyncService(
        session_factory=factory,
        provider=provider,
        blob_store=blob_store,
        clock=lambda: _NOW + timedelta(minutes=4),
    ).synchronize(operation_id="sync-debt")

    assert summary.provider_requests == 0
    assert summary.outcomes_accepted == 0
    assert summary.evaluated_runs == 1
    assert summary.forecast_evaluations == 6
    assert summary.policy_evaluations == 0
    assert summary.debt_markets == (_TICKER,)
    assert provider.calls == []
    with session_scope(factory) as session:
        evaluation_count = session.scalar(select(func.count()).select_from(EvaluationRecordRow))
    assert evaluation_count == 6


@pytest.mark.parametrize("damage", ("missing", "corrupt"))
async def test_pending_acceptance_rejects_unverifiable_raw_evidence(
    tmp_path: Path,
    damage: str,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-observed")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="pending-observation",
    )
    digest = observation.payload_artifact_hash
    assert digest is not None
    path = blob_store.root / digest[:2] / digest[2:4] / digest
    if damage == "missing":
        path.unlink()
    else:
        path.write_bytes(b"corrupt")
    _seed_operation(factory, f"sync-{damage}")
    provider = _NeverProvider()

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await OutcomeSyncService(
            session_factory=factory,
            provider=provider,
            blob_store=blob_store,
            clock=lambda: _NOW + timedelta(minutes=3),
        ).synchronize(operation_id=f"sync-{damage}")

    summary = raised.value.summary
    assert summary.provider_requests == 0
    assert summary.outcomes_accepted == 0
    assert summary.evaluated_runs == 0
    assert summary.failures[0].step == "accept"
    assert summary.failures[0].error_type == "OutcomeEvidenceIntegrityError"
    assert provider.calls == []
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(OutcomeRow)) == 0
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0


async def test_evaluation_debt_rejects_accepted_observation_column_mismatch(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-observed")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="accepted-observation",
        observed_outcome=False,
    )
    with session_scope(factory) as session:
        session.add(
            OutcomeRow(
                market_ticker=_TICKER,
                resolved_at=_NOW - timedelta(days=1),
                outcome=0,
                accepted_observation_id=observation.observation_id,
                accepted_at=_NOW + timedelta(minutes=3),
                settlement_payload={},
            )
        )
    _seed_operation(factory, "sync-debt")
    provider = _NeverProvider()

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await OutcomeSyncService(
            session_factory=factory,
            provider=provider,
            blob_store=blob_store,
            clock=lambda: _NOW + timedelta(minutes=4),
        ).synchronize(operation_id="sync-debt")

    summary = raised.value.summary
    assert summary.provider_requests == 0
    assert summary.evaluated_runs == 0
    assert summary.failures[0].step == "evaluate"
    assert summary.failures[0].error_type == "OutcomeEvidenceIntegrityError"
    assert provider.calls == []
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0


async def test_evaluation_debt_rejects_accepted_truth_mismatch(
    tmp_path: Path,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-observed")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="accepted-observation",
    )
    with session_scope(factory) as session:
        session.add(
            OutcomeRow(
                market_ticker=_TICKER,
                resolved_at=_NOW - timedelta(days=1),
                outcome=0,
                accepted_observation_id=observation.observation_id,
                accepted_at=_NOW + timedelta(minutes=3),
                settlement_payload={},
            )
        )
    _seed_operation(factory, "sync-debt")

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await OutcomeSyncService(
            session_factory=factory,
            provider=_NeverProvider(),
            blob_store=blob_store,
            clock=lambda: _NOW + timedelta(minutes=4),
        ).synchronize(operation_id="sync-debt")

    summary = raised.value.summary
    assert summary.evaluated_runs == 0
    assert summary.failures[0].step == "evaluate"
    assert summary.failures[0].error_type == "OutcomeEvidenceIntegrityError"
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0


async def test_run_evaluation_failure_keeps_truth_and_healthy_run_scores(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one", "run-two"))
    _seed_operation(factory, "sync-atomic")
    _fail_evaluation_once(monkeypatch, run_id="run-two")
    provider = _SequenceProvider((_accepted_result(_TICKER, OutcomeEndpointTier.LIVE),))

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await _service(factory, provider, tmp_path).synchronize(operation_id="sync-atomic")

    summary = raised.value.summary
    assert summary.observations_persisted == 1
    assert summary.outcomes_accepted == 1
    assert summary.evaluated_runs == 1
    assert summary.forecast_evaluations == 6
    assert len(summary.failures) == 1
    assert summary.failures[0].step == "evaluate"
    assert summary.failures[0].run_id == "run-two"
    assert summary.failures[0].error_type == "RuntimeError"
    with session_scope(factory) as session:
        observation_count = session.scalar(select(func.count()).select_from(OutcomeObservationRow))
        artifact_count = session.scalar(select(func.count()).select_from(ArtifactRow))
        outcome_count = session.scalar(select(func.count()).select_from(OutcomeRow))
        evaluation_count = session.scalar(select(func.count()).select_from(EvaluationRecordRow))
        debt = OutcomeRepository(session).list_evaluation_debt_runs(_TICKER)
    assert observation_count == 1
    assert artifact_count == 1
    assert outcome_count == 1
    assert evaluation_count == 6
    assert tuple(item.run_id for item in debt) == ("run-two",)

    _seed_operation(factory, "sync-retry")
    retry_provider = _NeverProvider()

    retry = await OutcomeSyncService(
        session_factory=factory,
        provider=retry_provider,
        blob_store=BlobStore(tmp_path / "blobs"),
        clock=lambda: _NOW + timedelta(minutes=4),
    ).synchronize(operation_id="sync-retry")

    assert retry.outcomes_accepted == 0
    assert retry.evaluated_runs == 1
    assert retry.forecast_evaluations == 6
    assert retry_provider.calls == []
    with session_scope(factory) as session:
        assert OutcomeRepository(session).list_evaluation_debt_runs(_TICKER) == ()
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 12


async def test_partial_evaluation_event_records_every_failed_run_in_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one", "run-two", "run-three"))
    _seed_operation(factory, "sync-batch-failure")
    _fail_evaluations_once(monkeypatch, run_ids=("run-one", "run-three"))
    progress = _RecordingProgress()
    provider = _SequenceProvider((_accepted_result(_TICKER, OutcomeEndpointTier.LIVE),))

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await _service(factory, provider, tmp_path).synchronize(
            operation_id="sync-batch-failure",
            progress=progress,
        )

    assert [failure.run_id for failure in raised.value.summary.failures] == [
        "run-one",
        "run-three",
    ]
    assert raised.value.summary.evaluated_runs == 1
    failed_events = [
        payload
        for stage, status, payload in progress.events
        if stage == "outcome_evaluation" and status is StageStatus.FAILED
    ]
    assert failed_events == [
        {
            "market_ticker": _TICKER,
            "evaluated_runs": 1,
            "failed_runs": 2,
            "evaluated_run_ids": ["run-two"],
            "run_id": "run-one",
            "failed_run_ids": ["run-one", "run-three"],
            "error_type": "RuntimeError",
        }
    ]


async def test_policy_evaluation_failure_keeps_accepted_truth(
    tmp_path: Path,
) -> None:
    factory = _factory()
    _seed_completed_runs(
        factory,
        _TICKER,
        ("policy-failure-run",),
        include_post_resolution_policy_decision=True,
    )
    _seed_operation(factory, "sync-policy-failure")

    provider = _SequenceProvider((_accepted_result(_TICKER, OutcomeEndpointTier.LIVE),))
    with pytest.raises(OutcomeSyncPartialError) as raised:
        await _service(factory, provider, tmp_path).synchronize(operation_id="sync-policy-failure")

    assert raised.value.summary.observations_persisted == 1
    assert raised.value.summary.outcomes_accepted == 1
    assert raised.value.summary.failures[0].step == "evaluate"
    assert raised.value.summary.failures[0].run_id == "policy-failure-run"
    with session_scope(factory) as session:
        assert session.scalar(select(func.count()).select_from(OutcomeRow)) == 1
        assert session.scalar(select(func.count()).select_from(EvaluationRecordRow)) == 0
        assert session.scalar(select(func.count()).select_from(PolicyEvaluationRow)) == 0


async def test_cancellation_yields_between_markets_and_keeps_completed_observation(
    tmp_path: Path,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one",), offset=0)
    _seed_completed_runs(factory, _OTHER_TICKER, ("run-two",), offset=1)
    _seed_operation(factory, "sync-cancel")
    provider = _CancelAfterFirstProvider(_unresolved_result(_TICKER))
    service = _service(factory, provider, tmp_path)

    with pytest.raises(asyncio.CancelledError):
        await service.synchronize(operation_id="sync-cancel", limit=2)

    assert provider.calls == [(_TICKER, OutcomeEndpointTier.LIVE)]
    with session_scope(factory) as session:
        first = OutcomeRepository(session).list_observations(market_ticker=_TICKER)
        second = OutcomeRepository(session).list_observations(market_ticker=_OTHER_TICKER)
    assert len(first) == 1
    assert second == ()


async def test_invalid_naive_settlement_time_is_retained_as_a_rejection(
    tmp_path: Path,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-invalid-time")
    result = _accepted_result(_TICKER, OutcomeEndpointTier.LIVE)
    invalid = replace(
        result,
        resolved_at=datetime(2026, 7, 30, 12),
        raw_payload={
            "market": {
                "ticker": _TICKER,
                "status": "finalized",
                "result": "yes",
                "settlement_ts": "2026-07-30T12:00:00",
            }
        },
        issue=OutcomeObservationIssue.INVALID_SETTLEMENT_TIME,
        disposition=OutcomeDisposition.REJECTED,
        outcome=None,
    )

    summary = await _service(
        factory,
        _SequenceProvider((invalid,)),
        tmp_path,
    ).synchronize(operation_id="sync-invalid-time")

    assert summary.observations_persisted == 1
    assert summary.outcomes_accepted == 0
    with session_scope(factory) as session:
        observation = OutcomeRepository(session).list_observations(market_ticker=_TICKER)[0]
    assert observation.issue is OutcomeObservationIssue.INVALID_SETTLEMENT_TIME
    assert observation.provider_resolved_at is None


async def test_failing_local_debt_cannot_starve_provider_work_at_limit_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _factory()
    blob_store = BlobStore(tmp_path / "blobs")
    _seed_completed_runs(factory, _TICKER, ("debt-run",), offset=0)
    _seed_completed_runs(factory, _OTHER_TICKER, ("provider-run",), offset=1)
    _seed_operation(factory, "sync-observed")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="sync-observed",
        observation_id="debt-observation",
    )
    with session_scope(factory) as session:
        OutcomeRepository(session, blob_store).accept_outcome(
            observation.observation_id,
            market_ticker=_TICKER,
            accepted_at=_NOW + timedelta(minutes=3),
        )
    _seed_operation(factory, "sync-starvation")
    _fail_evaluation_once(monkeypatch, run_id="debt-run")
    provider = _SequenceProvider((_unresolved_result(_OTHER_TICKER),))
    service = OutcomeSyncService(
        session_factory=factory,
        provider=provider,
        blob_store=blob_store,
    )

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await service.synchronize(operation_id="sync-starvation", limit=1)

    summary = raised.value.summary
    assert summary.selected_markets == 2
    assert summary.local_repairs_selected == 1
    assert summary.provider_candidates_selected == 1
    assert summary.provider_requests == 1
    assert summary.observations_persisted == 1
    assert provider.calls == [(_OTHER_TICKER, OutcomeEndpointTier.LIVE)]
    with session_scope(factory) as session:
        provider_observations = OutcomeRepository(session).list_observations(
            market_ticker=_OTHER_TICKER
        )
    assert len(provider_observations) == 1


def test_terminal_run_market_cannot_race_accepted_evaluation(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'race.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    _seed_completed_runs(factory, _TICKER, ("race-run",))
    _seed_completed_runs(factory, _OTHER_TICKER, ("other-run",))
    _seed_operation(factory, "race-outcome")
    blob_store = BlobStore(tmp_path / "blobs")
    observation = _append_accepted_observation(
        factory,
        blob_store,
        operation_id="race-outcome",
        observation_id="race-observation",
    )
    with session_scope(factory) as session:
        OutcomeRepository(session, blob_store).accept_outcome(
            observation.observation_id,
            market_ticker=_TICKER,
            accepted_at=_NOW + timedelta(minutes=3),
        )

    scoring_session = factory()
    try:
        cached = scoring_session.get(ForecastRunRow, "race-run")
        assert cached is not None
        assert cached.market_ticker == _TICKER
        with (
            pytest.raises(DatabaseError, match="terminal forecast runs are immutable"),
            session_scope(factory) as competing_session,
        ):
            competing = competing_session.get(ForecastRunRow, "race-run")
            assert competing is not None
            competing.market_ticker = _OTHER_TICKER

        result = EvaluationRepository(scoring_session).evaluate_accepted_run(
            "race-run",
            evaluated_at=_NOW + timedelta(minutes=4),
            expected_market_ticker=_TICKER,
        )
        scoring_session.commit()
    finally:
        scoring_session.close()

    assert result.forecast_evaluation_count == 6
    with session_scope(factory) as session:
        stored_run = session.get(ForecastRunRow, "race-run")
        evaluation_markets = set(
            session.scalars(
                select(EvaluationRecordRow.market_ticker).where(
                    EvaluationRecordRow.run_id == "race-run"
                )
            )
        )
    assert stored_run is not None
    assert stored_run.market_ticker == _TICKER
    assert evaluation_markets == {_TICKER}


@pytest.mark.parametrize(
    "mismatch",
    ("market", "endpoint"),
)
async def test_provider_boundary_rejects_selected_work_mismatches(
    tmp_path: Path,
    mismatch: str,
) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-mismatch")
    provider_result = _unresolved_result(_OTHER_TICKER if mismatch == "market" else _TICKER)
    if mismatch == "endpoint":
        provider_result = OutcomeObservationResult(
            requested_ticker=provider_result.requested_ticker,
            payload_ticker=provider_result.payload_ticker,
            provider=provider_result.provider,
            endpoint_tier=OutcomeEndpointTier.HISTORICAL,
            attempted_at=provider_result.attempted_at,
            fetched_at=provider_result.fetched_at,
            http_status_code=provider_result.http_status_code,
            fetch_status=provider_result.fetch_status,
            provider_status=provider_result.provider_status,
            observed_result=provider_result.observed_result,
            resolved_at=provider_result.resolved_at,
            raw_payload=provider_result.raw_payload,
            issue=provider_result.issue,
            disposition=provider_result.disposition,
            outcome=provider_result.outcome,
        )
    provider = _BuggyProvider(provider_result)

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await OutcomeSyncService(
            session_factory=factory,
            provider=provider,
            blob_store=BlobStore(tmp_path / "blobs"),
        ).synchronize(operation_id="sync-mismatch")

    assert raised.value.summary.provider_requests == 1
    assert raised.value.summary.observations_persisted == 0
    assert raised.value.summary.failures[0].error_type == "ValueError"
    with session_scope(factory) as session:
        assert OutcomeRepository(session).list_observations() == ()


async def test_provider_boundary_rejects_raw_result_mismatch(tmp_path: Path) -> None:
    factory = _factory()
    _seed_completed_runs(factory, _TICKER, ("run-one",))
    _seed_operation(factory, "sync-raw-mismatch")
    result = _accepted_result(_TICKER, OutcomeEndpointTier.LIVE)
    inconsistent = replace(
        result,
        raw_payload={
            "market": {
                "ticker": _TICKER,
                "status": "finalized",
                "result": "no",
                "settlement_ts": (_NOW - timedelta(days=1)).isoformat(),
            }
        },
    )

    with pytest.raises(OutcomeSyncPartialError) as raised:
        await _service(
            factory,
            _SequenceProvider((inconsistent,)),
            tmp_path,
        ).synchronize(operation_id="sync-raw-mismatch")

    summary = raised.value.summary
    assert summary.provider_requests == 1
    assert summary.observations_persisted == 0
    assert summary.outcomes_accepted == 0
    assert summary.failures[0].step == "observe"
    assert summary.failures[0].error_type == "OutcomeEvidenceIntegrityError"
    with session_scope(factory) as session:
        assert OutcomeRepository(session).list_observations() == ()
        assert session.scalar(select(func.count()).select_from(ArtifactRow)) == 0


class _SequenceProvider:
    def __init__(self, results: tuple[OutcomeObservationResult, ...]) -> None:
        self._results = results
        self.calls: list[tuple[str, OutcomeEndpointTier]] = []

    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        self.calls.append((market_ticker, endpoint_tier))
        result = self._results[len(self.calls) - 1]
        assert result.requested_ticker == market_ticker
        assert result.endpoint_tier is endpoint_tier
        return result


class _NeverProvider:
    def __init__(self) -> None:
        self.calls: list[tuple[str, OutcomeEndpointTier]] = []

    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        self.calls.append((market_ticker, endpoint_tier))
        raise AssertionError("evaluation debt must not call the outcome provider")


class _RecordingProgress:
    def __init__(self) -> None:
        self.events: list[tuple[str, StageStatus, dict[str, JsonValue]]] = []

    def emit(
        self,
        *,
        stage: str,
        status: StageStatus,
        payload: dict[str, JsonValue],
    ) -> None:
        self.events.append((stage, status, dict(payload)))


class _CancelAfterFirstProvider(_SequenceProvider):
    def __init__(self, result: OutcomeObservationResult) -> None:
        super().__init__((result,))

    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        result = await super().observe_outcome(
            market_ticker,
            endpoint_tier=endpoint_tier,
        )
        task = asyncio.current_task()
        assert task is not None
        asyncio.get_running_loop().call_soon(task.cancel)
        return result


class _BuggyProvider:
    def __init__(self, result: OutcomeObservationResult) -> None:
        self._result = result

    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        del market_ticker, endpoint_tier
        return self._result


def _fail_evaluation_once(
    monkeypatch: pytest.MonkeyPatch,
    *,
    run_id: str,
) -> None:
    _fail_evaluations_once(monkeypatch, run_ids=(run_id,))


def _fail_evaluations_once(
    monkeypatch: pytest.MonkeyPatch,
    *,
    run_ids: tuple[str, ...],
) -> None:
    original = EvaluationRepository.evaluate_accepted_run
    pending_failures = set(run_ids)

    def evaluate_with_transient_failure(
        repository: EvaluationRepository,
        candidate_run_id: str,
        *,
        evaluated_at: datetime | None = None,
        expected_market_ticker: str | None = None,
    ) -> RunEvaluationResult:
        if candidate_run_id in pending_failures:
            pending_failures.remove(candidate_run_id)
            raise RuntimeError("simulated transient run evaluation failure")
        return original(
            repository,
            candidate_run_id,
            evaluated_at=evaluated_at,
            expected_market_ticker=expected_market_ticker,
        )

    monkeypatch.setattr(
        EvaluationRepository,
        "evaluate_accepted_run",
        evaluate_with_transient_failure,
    )


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _service(
    factory: sessionmaker[Session],
    provider: _SequenceProvider,
    tmp_path: Path,
) -> OutcomeSyncService:
    return OutcomeSyncService(
        session_factory=factory,
        provider=provider,
        blob_store=BlobStore(tmp_path / "blobs"),
        clock=lambda: _NOW + timedelta(minutes=3),
    )


def _seed_completed_runs(
    factory: sessionmaker[Session],
    market_ticker: str,
    run_ids: tuple[str, ...],
    *,
    offset: int = 0,
    include_post_resolution_policy_decision: bool = False,
) -> None:
    with session_scope(factory) as session:
        if session.get(MarketRow, market_ticker) is None:
            session.add(
                MarketRow(
                    ticker=market_ticker,
                    event_ticker=None,
                    title=f"Outcome test for {market_ticker}",
                    rules=None,
                    settlement_sources=[],
                    category=None,
                    close_time=None,
                    expected_expiration_time=None,
                )
            )
            session.flush()
        agent_id = "sync-test-agent"
        if session.get(AgentRow, agent_id) is None:
            session.add(
                AgentRow(
                    id=agent_id,
                    name="Sync Test Agent",
                    role=AgentRole.BASE_RATE.value,
                    version="deterministic-test",
                )
            )
            session.flush()
        config_payload: dict[str, JsonValue] = {
            "run_manifest": {
                "version": 1,
                "execution_mode": "live",
                "agent_roster": {"agents": [{"agent_id": agent_id}]},
            }
        }
        config_hash = build_config_hash(config_payload)
        if session.get(ConfigSnapshotRow, config_hash) is None:
            session.add(
                ConfigSnapshotRow(
                    hash=config_hash,
                    payload=config_payload,
                    created_at=_NOW - timedelta(days=3),
                )
            )
            session.flush()
        for index, run_id in enumerate(run_ids):
            timestamp = _NOW - timedelta(days=2) + timedelta(minutes=offset + index)
            forecasts = tuple(
                ForecastEstimate(
                    forecast_id=f"{run_id}:{phase.value}",
                    agent_id=agent_id,
                    role=AgentRole.BASE_RATE,
                    agent_name="Sync Test Agent",
                    phase=phase,
                    probability=probability,
                    interval_lower=probability - 0.1,
                    interval_upper=probability + 0.1,
                    confidence=0.7,
                    reasoning_summary="Deterministic outcome-sync fixture.",
                    generation_mode=GenerationMode.DETERMINISTIC,
                )
                for phase, probability in (
                    (ForecastPhase.BLIND, 0.4),
                    (ForecastPhase.BLIND_REVISION, 0.42),
                    (ForecastPhase.MARKET_AWARE, 0.55),
                )
            )
            raw_aggregation = AggregationResult(
                method="mean",
                phase=ForecastPhase.BLIND_REVISION,
                probability=0.42,
                interval_lower=0.32,
                interval_upper=0.52,
                weights={agent_id: 1.0},
                disagreement=0.0,
                consensus_level=1.0,
                diagnostics={},
            )
            final_aggregation = AggregationResult(
                method="mean",
                phase=ForecastPhase.MARKET_AWARE,
                probability=0.55,
                interval_lower=0.45,
                interval_upper=0.65,
                weights={agent_id: 1.0},
                disagreement=0.0,
                consensus_level=1.0,
                diagnostics={},
            )
            reveal = MarketReveal(
                market_ticker=market_ticker,
                revealed_at=timestamp + timedelta(milliseconds=400),
                yes_bid=0.4,
                yes_ask=0.45,
                no_ask=0.58,
                spread=0.05,
                depth=100.0,
            )
            forecast_payloads = {
                forecast.phase: forecast.model_dump(mode="json") for forecast in forecasts
            }
            raw_payload = raw_aggregation.model_dump(mode="json")
            final_payload = final_aggregation.model_dump(mode="json")
            reveal_payload = reveal.model_dump(mode="json")
            run = ForecastRunRow(
                id=run_id,
                requested_market=market_ticker,
                market_ticker=market_ticker,
                status=RunStatus.RUNNING.value,
                execution_mode="live",
                config_hash=config_hash,
                created_at=timestamp,
                completed_at=None,
                error_type=None,
                error_message=None,
            )
            session.add(run)
            session.flush()
            session.add(
                ResearchQualityReportRow(
                    run_id=run_id,
                    version=1,
                    status="PASS",
                    issues_json=[],
                    metrics_json={
                        "task_count": 0,
                        "covered_task_count": 0,
                        "claim_count": 0,
                        "verified_claim_count": 0,
                        "eligible_claim_count": 0,
                        "independent_publisher_count": 0,
                    },
                    generated_at=timestamp,
                )
            )
            for forecast in forecasts:
                payload = forecast_payloads[forecast.phase]
                agent_run_id = f"agent-run:{forecast.forecast_id}"
                session.add(
                    AgentRunRow(
                        run_id=run_id,
                        id=agent_run_id,
                        agent_id=agent_id,
                        phase=forecast.phase.value,
                        generation_mode=GenerationMode.DETERMINISTIC.value,
                        llm_call_sequence=None,
                        agent_spec_hash=None,
                        input_hash=sha256_json([]),
                        output_hash=sha256_json(payload),
                        model="deterministic",
                        latency_ms=None,
                    )
                )
                session.flush()
                session.add(
                    ForecastRow(
                        run_id=run_id,
                        id=forecast.forecast_id,
                        agent_run_id=agent_run_id,
                        phase=forecast.phase.value,
                        probability=forecast.probability,
                        interval_lower=forecast.interval_lower,
                        interval_upper=forecast.interval_upper,
                        confidence=forecast.confidence,
                        payload=payload,
                        locked=1,
                    )
                )
            session.add_all(
                (
                    AggregationRow(
                        run_id=run_id,
                        phase=raw_aggregation.phase.value,
                        method=raw_aggregation.method,
                        probability=raw_aggregation.probability,
                        interval_lower=raw_aggregation.interval_lower,
                        interval_upper=raw_aggregation.interval_upper,
                        weights=raw_aggregation.weights,
                        diagnostics=raw_aggregation.diagnostics,
                        payload=raw_payload,
                    ),
                    AggregationRow(
                        run_id=run_id,
                        phase=final_aggregation.phase.value,
                        method=final_aggregation.method,
                        probability=final_aggregation.probability,
                        interval_lower=final_aggregation.interval_lower,
                        interval_upper=final_aggregation.interval_upper,
                        weights=final_aggregation.weights,
                        diagnostics=final_aggregation.diagnostics,
                        payload=final_payload,
                    ),
                    MarketRevealRow(
                        run_id=run_id,
                        purpose="forecast",
                        revealed_at=reveal.revealed_at,
                        yes_bid=reveal.yes_bid,
                        yes_ask=reveal.yes_ask,
                        no_bid=reveal.no_bid,
                        no_ask=reveal.no_ask,
                        depth=reveal.depth,
                        spread=reveal.spread,
                        payload=reveal_payload,
                    ),
                )
            )
            stage_outputs: dict[str, JsonValue] = {
                "blind_forecasting": [forecast_payloads[ForecastPhase.BLIND]],
                "blind_revision": [forecast_payloads[ForecastPhase.BLIND_REVISION]],
                "raw_aggregation": raw_payload,
                "market_reveal": reveal_payload,
                "market_aware_revision": [forecast_payloads[ForecastPhase.MARKET_AWARE]],
                "final_aggregation": final_payload,
            }
            for stage_index, (stage_name, output) in enumerate(
                stage_outputs.items(),
                start=1,
            ):
                completed_at = timestamp + timedelta(milliseconds=stage_index * 100)
                session.add(
                    RunStageRow(
                        run_id=run_id,
                        name=stage_name,
                        status=StageStatus.COMPLETED.value,
                        input_hash=None,
                        output_hash=sha256_json(output),
                        retry_count=0,
                        started_at=completed_at - timedelta(milliseconds=10),
                        completed_at=completed_at,
                        duration_ms=10,
                        error_type=None,
                        error_message=None,
                    )
                )
            if include_post_resolution_policy_decision:
                session.add(
                    PolicyDecisionRow(
                        id=f"post-resolution-decision:{run_id}",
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
                        decided_at=_NOW - timedelta(days=1),
                        diagnostics={},
                    )
                )
            session.flush()
            run.status = RunStatus.COMPLETED.value
            run.completed_at = timestamp + timedelta(seconds=1)


def _seed_operation(factory: sessionmaker[Session], operation_id: str) -> None:
    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id=operation_id,
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key=f"key-{operation_id}",
            request={"limit": 100},
        )


def _append_accepted_observation(
    factory: sessionmaker[Session],
    blob_store: BlobStore,
    *,
    operation_id: str,
    observation_id: str,
    observed_outcome: bool = True,
) -> OutcomeObservationRecord:
    payload: dict[str, JsonValue] = {
        "market": {
            "ticker": _TICKER,
            "status": "finalized",
            "result": "yes",
            "settlement_ts": (_NOW - timedelta(days=1)).isoformat(),
        }
    }
    digest = blob_store.put_json(payload)
    with session_scope(factory) as session:
        ArtifactRepository(session, blob_store).register_blob(
            digest,
            content_type="application/json",
            created_at=_NOW,
        )
        return OutcomeRepository(session).append_observation(
            OutcomeObservationInput(
                observation_id=observation_id,
                operation_id=operation_id,
                market_ticker=_TICKER,
                payload_ticker=_TICKER,
                provider=OutcomeProvider.KALSHI,
                endpoint_tier=OutcomeEndpointTier.LIVE,
                attempted_at=_NOW - timedelta(minutes=1),
                fetched_at=_NOW,
                http_status=200,
                fetch_status=OutcomeFetchStatus.FETCHED,
                provider_status="finalized",
                observed_outcome=observed_outcome,
                provider_resolved_at=_NOW - timedelta(days=1),
                payload_artifact_hash=digest,
                disposition=OutcomeDisposition.ACCEPTED,
                issue=None,
            )
        )


def _accepted_result(
    market_ticker: str,
    endpoint_tier: OutcomeEndpointTier,
) -> OutcomeObservationResult:
    return OutcomeObservationResult(
        requested_ticker=market_ticker,
        payload_ticker=market_ticker,
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=endpoint_tier,
        attempted_at=_NOW,
        fetched_at=_NOW + timedelta(minutes=1),
        http_status_code=200,
        fetch_status=OutcomeFetchStatus.FETCHED,
        provider_status="finalized",
        observed_result="yes",
        resolved_at=_NOW - timedelta(days=1),
        raw_payload={
            "market": {
                "ticker": market_ticker,
                "status": "finalized",
                "result": "yes",
                "settlement_ts": (_NOW - timedelta(days=1)).isoformat(),
            }
        },
        issue=None,
        disposition=OutcomeDisposition.ACCEPTED,
        outcome=True,
    )


def _not_found_result(
    market_ticker: str,
    endpoint_tier: OutcomeEndpointTier,
) -> OutcomeObservationResult:
    return OutcomeObservationResult(
        requested_ticker=market_ticker,
        payload_ticker=None,
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=endpoint_tier,
        attempted_at=_NOW,
        fetched_at=_NOW + timedelta(minutes=1),
        http_status_code=404,
        fetch_status=OutcomeFetchStatus.NOT_FOUND,
        provider_status=None,
        observed_result=None,
        resolved_at=None,
        raw_payload={"error": "not found"},
        issue=OutcomeObservationIssue.NOT_FOUND,
        disposition=OutcomeDisposition.NOT_FOUND,
        outcome=None,
    )


def _unresolved_result(market_ticker: str) -> OutcomeObservationResult:
    return OutcomeObservationResult(
        requested_ticker=market_ticker,
        payload_ticker=market_ticker,
        provider=OutcomeProvider.KALSHI,
        endpoint_tier=OutcomeEndpointTier.LIVE,
        attempted_at=_NOW,
        fetched_at=_NOW + timedelta(minutes=1),
        http_status_code=200,
        fetch_status=OutcomeFetchStatus.FETCHED,
        provider_status="active",
        observed_result=None,
        resolved_at=None,
        raw_payload={"market": {"ticker": market_ticker, "status": "active"}},
        issue=OutcomeObservationIssue.NOT_FINALIZED,
        disposition=OutcomeDisposition.UNRESOLVED,
        outcome=None,
    )
