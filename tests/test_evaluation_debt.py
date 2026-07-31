from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import Engine, create_engine, delete, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import JsonValue, RunStatus, StageStatus
from oracle.evaluation.debt import (
    EvaluationCoverageStatus,
    EvaluationDebtIntegrityError,
    EvaluationDebtReason,
    read_evaluation_debt,
)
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
from oracle.orchestration.workflow import ForecastRunResult, OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    ForecastRunRow,
    MarketRevealRow,
    OperationKind,
    OperationStatus,
    OutcomeRow,
    PolicyDecisionRow,
)
from oracle.persistence.repositories import (
    ArtifactRepository,
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
    OperationRepository,
    OutcomeObservationInput,
    OutcomeRepository,
    _derive_run_evaluations,
)
from oracle.persistence.session import create_schema, create_session_factory, session_scope

_TICKER = "KX-EVALUATION-DEBT"


@dataclass(frozen=True, slots=True)
class _Scenario:
    engine: Engine
    factory: sessionmaker[Session]
    blob_store: BlobStore
    run_id: str
    evaluated_at: datetime


async def test_healthy_scoring_and_legitimate_exclusions_are_not_debt(
    tmp_path: Path,
) -> None:
    healthy = await _scenario(tmp_path / "healthy", run_id="healthy-run")
    excluded = await _scenario(
        tmp_path / "excluded",
        run_id="excluded-run",
        mutation=_remove_forecast_reveal,
    )
    delayed = await _scenario(tmp_path / "delayed", run_id="delayed-run")
    _evaluate(healthy)
    _evaluate(excluded)
    _evaluate(delayed, evaluated_at=delayed.evaluated_at + timedelta(hours=2))

    healthy_report = read_evaluation_debt(
        healthy.factory,
        clock=lambda: healthy.evaluated_at + timedelta(hours=1),
    )
    excluded_report = read_evaluation_debt(
        excluded.factory,
        clock=lambda: excluded.evaluated_at + timedelta(hours=1),
    )
    delayed_report = read_evaluation_debt(delayed.factory)

    healthy_run = healthy_report.runs[0]
    assert healthy_run.status is EvaluationCoverageStatus.COMPLETE
    assert healthy_run.is_debt is False
    assert healthy_run.excluded_target_count == 0
    assert healthy_report.summary.debt_run_count == 0

    excluded_run = excluded_report.runs[0]
    assert excluded_run.status is EvaluationCoverageStatus.COMPLETE_WITH_EXCLUSIONS
    assert excluded_run.is_debt is False
    assert excluded_run.excluded_target_count > 0
    assert excluded_run.missing_target_ids == ()
    assert excluded_report.summary.complete_with_exclusions_run_count == 1
    assert excluded_report.summary.debt_run_count == 0

    delayed_run = delayed_report.runs[0]
    assert delayed_run.status is EvaluationCoverageStatus.COMPLETE
    assert delayed_run.eligible_at == delayed.evaluated_at
    assert delayed_run.first_attempted_at == delayed.evaluated_at + timedelta(hours=2)


async def test_no_accepted_outcome_is_distinct_from_evaluation_debt(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="awaiting-outcome", accept=False)

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert run.status is EvaluationCoverageStatus.NO_ACCEPTED_OUTCOME
    assert run.is_debt is False
    assert run.reasons == ()
    assert run.expected_target_count is None
    assert report.summary.no_accepted_outcome_run_count == 1
    assert report.summary.debt_run_count == 0


async def test_missing_and_partial_coverage_report_concrete_work(
    tmp_path: Path,
) -> None:
    missing = await _scenario(tmp_path / "missing", run_id="missing-run")
    partial = await _scenario(tmp_path / "partial", run_id="partial-run")
    with session_scope(partial.factory) as session:
        run = session.get(ForecastRunRow, partial.run_id)
        outcome = session.get(OutcomeRow, _TICKER)
        assert run is not None
        assert outcome is not None
        expected = _derive_run_evaluations(
            session,
            run,
            outcome,
            evaluated_at=partial.evaluated_at,
        )
        record, source = expected[0]
        EvaluationRepository(session).append_evaluation(record, source=source)

    missing_report = read_evaluation_debt(missing.factory)
    partial_report = read_evaluation_debt(partial.factory)

    missing_run = missing_report.runs[0]
    assert missing_run.status is EvaluationCoverageStatus.DEBT
    assert EvaluationDebtReason.MISSING_EVALUATION in missing_run.reasons
    assert EvaluationDebtReason.MISSING_POLICY_EVALUATION in missing_run.reasons
    assert missing_run.retryable is True
    assert missing_run.eligible_at == missing_run.accepted_outcome_at
    assert missing_run.first_attempted_at is None
    assert len(missing_run.missing_target_ids) == missing_run.expected_target_count

    partial_run = partial_report.runs[0]
    assert partial_run.status is EvaluationCoverageStatus.DEBT
    assert EvaluationDebtReason.PARTIAL_TARGET_COVERAGE in partial_run.reasons
    assert partial_run.stored_target_count == 1
    assert partial_run.expected_target_count is not None
    assert len(partial_run.missing_target_ids) == partial_run.expected_target_count - 1
    assert partial_report.summary.missing_target_count == len(
        partial_run.missing_target_ids
    )


async def test_failed_retry_chain_preserves_attempt_history_and_retryability(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="failed-retry-run")
    first = _failed_scoring_operation(
        scenario,
        operation_id="score-failed-one",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _failed_scoring_operation(
        scenario,
        operation_id="score-failed-two",
        started_at=scenario.evaluated_at + timedelta(minutes=3),
        retry_of=first,
    )

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert EvaluationDebtReason.MISSING_EVALUATION in run.reasons
    assert EvaluationDebtReason.FAILED_SCORING in run.reasons
    assert run.scoring_attempt_count == 2
    assert run.last_operation_id == "score-failed-two"
    assert run.last_operation_status is OperationStatus.FAILED
    assert run.retryable is True
    assert run.first_attempted_at == scenario.evaluated_at + timedelta(minutes=1)
    assert run.last_attempted_at == scenario.evaluated_at + timedelta(minutes=4)
    assert report.summary.failed_scoring_run_count == 1


@pytest.mark.parametrize(
    "terminal_status",
    (
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.INTERRUPTED,
    ),
)
async def test_unscoped_terminal_retry_does_not_claim_market_debt(
    tmp_path: Path,
    terminal_status: OperationStatus,
) -> None:
    scenario = await _scenario(tmp_path, run_id="terminal-retry-run")
    original = _failed_scoring_operation(
        scenario,
        operation_id="score-original-failure",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _retry_without_scoring(
        scenario,
        source_operation_id=original,
        operation_id=f"score-retry-{terminal_status.value}",
        status=terminal_status,
        created_at=scenario.evaluated_at + timedelta(minutes=3),
    )

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert run.retryable is True
    assert run.scoring_attempt_count == 1
    assert run.last_operation_id == original
    assert EvaluationDebtReason.FAILED_SCORING in run.reasons


@pytest.mark.parametrize(
    "active_status",
    (OperationStatus.QUEUED, OperationStatus.RUNNING),
)
async def test_unscoped_active_retry_does_not_claim_market_debt(
    tmp_path: Path,
    active_status: OperationStatus,
) -> None:
    scenario = await _scenario(tmp_path, run_id="active-retry-run")
    original = _failed_scoring_operation(
        scenario,
        operation_id="score-active-original",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _retry_without_scoring(
        scenario,
        source_operation_id=original,
        operation_id=f"score-retry-{active_status.value}",
        status=active_status,
        created_at=scenario.evaluated_at + timedelta(minutes=3),
    )

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert run.retryable is True
    assert run.scoring_attempt_count == 1
    assert run.last_operation_id == original


async def test_unscoped_retry_chain_does_not_claim_market_debt(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="lineage-retry-run")
    original = _failed_scoring_operation(
        scenario,
        operation_id="score-lineage-original",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    failed_retry = _retry_without_scoring(
        scenario,
        source_operation_id=original,
        operation_id="score-lineage-failed-retry",
        status=OperationStatus.FAILED,
        created_at=scenario.evaluated_at + timedelta(minutes=3),
    )
    active_retry = _retry_without_scoring(
        scenario,
        source_operation_id=failed_retry,
        operation_id="score-lineage-active-retry",
        status=OperationStatus.QUEUED,
        created_at=scenario.evaluated_at + timedelta(minutes=5),
    )

    assert read_evaluation_debt(scenario.factory).runs[0].retryable is True

    _finish_retry_without_scoring(
        scenario,
        operation_id=active_retry,
        status=OperationStatus.FAILED,
        finished_at=scenario.evaluated_at + timedelta(minutes=6),
    )
    assert read_evaluation_debt(scenario.factory).runs[0].retryable is True


async def test_successful_generic_retry_without_scoring_does_not_claim_market_debt(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="missing-success-event-run")
    original = _failed_scoring_operation(
        scenario,
        operation_id="score-success-original",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _retry_without_scoring(
        scenario,
        source_operation_id=original,
        operation_id="score-success-without-event",
        status=OperationStatus.SUCCEEDED,
        created_at=scenario.evaluated_at + timedelta(minutes=3),
    )

    run = read_evaluation_debt(scenario.factory).runs[0]

    assert run.retryable is True
    assert run.scoring_attempt_count == 1
    assert run.last_operation_id == original


async def test_active_retry_claims_debt_only_after_market_scoring_starts(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="scoped-active-retry-run")
    original = _failed_scoring_operation(
        scenario,
        operation_id="score-scoped-active-original",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _active_scoring_retry(
        scenario,
        source_operation_id=original,
        operation_id="score-scoped-active-retry",
        started_at=scenario.evaluated_at + timedelta(minutes=3),
    )

    run = read_evaluation_debt(scenario.factory).runs[0]

    assert run.retryable is False
    assert run.scoring_attempt_count == 2
    assert run.last_operation_id == "score-scoped-active-retry"
    assert EvaluationDebtReason.SCORING_IN_PROGRESS in run.reasons


async def test_interrupted_attempt_reopens_after_terminal_retry_without_scoring(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="interrupted-retry-run")
    original = _interrupted_scoring_operation(
        scenario,
        operation_id="score-interrupted-original",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )
    _retry_without_scoring(
        scenario,
        source_operation_id=original,
        operation_id="score-interrupted-terminal-retry",
        status=OperationStatus.INTERRUPTED,
        created_at=scenario.evaluated_at + timedelta(minutes=3),
    )

    run = read_evaluation_debt(scenario.factory).runs[0]

    assert run.retryable is True
    assert EvaluationDebtReason.INTERRUPTED_SCORING in run.reasons
    assert run.scoring_attempt_count == 1


async def test_failed_batch_attempt_is_attributed_to_every_persisted_run(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="batch-run-one")
    await _add_completed_run(scenario, run_id="batch-run-two")
    await _add_completed_run(scenario, run_id="batch-run-three")
    started_at = scenario.evaluated_at + timedelta(minutes=1)
    _evaluate(scenario, run_id="batch-run-two", evaluated_at=started_at)
    _failed_scoring_operation(
        scenario,
        operation_id="score-batch-failed",
        started_at=started_at,
        evaluated_run_ids=["batch-run-two"],
        failed_run_ids=["batch-run-one", "batch-run-three"],
    )

    report = read_evaluation_debt(scenario.factory)

    runs = {run.run_id: run for run in report.runs}
    for run_id in ("batch-run-one", "batch-run-three"):
        run = runs[run_id]
        assert EvaluationDebtReason.FAILED_SCORING in run.reasons
        assert run.scoring_attempt_count == 1
        assert run.first_attempted_at == started_at
        assert run.last_attempted_at == started_at + timedelta(minutes=1)
        assert run.last_operation_id == "score-batch-failed"
        assert run.retryable is True
    successful = runs["batch-run-two"]
    assert successful.status is EvaluationCoverageStatus.COMPLETE
    assert successful.is_debt is False
    assert successful.scoring_attempt_count == 1
    assert successful.first_attempted_at == started_at
    assert successful.last_attempted_at == started_at + timedelta(minutes=1)
    assert successful.last_operation_id == "score-batch-failed"
    assert successful.last_operation_status is OperationStatus.FAILED
    assert successful.retryable is False
    assert report.summary.failed_scoring_run_count == 2


async def test_interrupted_scoring_is_visible_and_not_mislabeled_as_failure(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="interrupted-run")
    _interrupted_scoring_operation(
        scenario,
        operation_id="score-interrupted",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
    )

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert EvaluationDebtReason.INTERRUPTED_SCORING in run.reasons
    assert EvaluationDebtReason.FAILED_SCORING not in run.reasons
    assert run.retryable is True
    assert report.summary.interrupted_scoring_run_count == 1


async def test_invalid_source_graph_is_blocked_instead_of_marked_retryable(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(
        tmp_path,
        run_id="invalid-source-run",
        mutation=_move_policy_after_resolution,
    )

    report = read_evaluation_debt(scenario.factory)

    run = report.runs[0]
    assert run.status is EvaluationCoverageStatus.BLOCKED
    assert run.is_debt is True
    assert run.reasons[0] is EvaluationDebtReason.INVALID_SOURCE_GRAPH
    assert run.retryable is False
    assert run.blocking_error_type == "ValueError"
    assert report.summary.blocked_run_count == 1


async def test_claimed_completion_and_corrupt_operation_history_fail_closed(
    tmp_path: Path,
) -> None:
    inconsistent = await _scenario(
        tmp_path / "inconsistent",
        run_id="inconsistent-run",
    )
    _completed_scoring_operation(
        inconsistent,
        operation_id="score-claimed-complete",
        started_at=inconsistent.evaluated_at + timedelta(minutes=1),
    )
    with pytest.raises(EvaluationDebtIntegrityError, match="claimed completion"):
        read_evaluation_debt(inconsistent.factory)

    corrupt = await _scenario(tmp_path / "corrupt", run_id="corrupt-run")
    operation_id = _failed_scoring_operation(
        corrupt,
        operation_id="score-corrupt-history",
        started_at=corrupt.evaluated_at + timedelta(minutes=1),
    )
    with corrupt.engine.begin() as connection:
        connection.exec_driver_sql("DROP TRIGGER trg_operation_events_no_update")
        connection.execute(
            text(
                "UPDATE operation_events SET event_hash = :event_hash "
                "WHERE operation_id = :operation_id AND sequence = 2"
            ),
            {"event_hash": "0" * 64, "operation_id": operation_id},
        )
    with pytest.raises(EvaluationDebtIntegrityError, match="integrity check"):
        read_evaluation_debt(corrupt.factory)


@pytest.mark.parametrize(
    "failed_run_ids",
    (
        [],
        [""],
        [" malformed-run "],
        ["malformed-run", "malformed-run"],
        ["different-run"],
        "malformed-run",
        [7],
    ),
)
async def test_malformed_failed_run_lists_fail_closed(
    tmp_path: Path,
    failed_run_ids: JsonValue,
) -> None:
    scenario = await _scenario(tmp_path, run_id="malformed-run")
    _failed_scoring_operation(
        scenario,
        operation_id="score-malformed-batch",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
        failed_run_ids=failed_run_ids,
    )

    with pytest.raises(EvaluationDebtIntegrityError, match="failed run"):
        read_evaluation_debt(scenario.factory)


@pytest.mark.parametrize(
    ("evaluated_run_count", "failed_run_count"),
    ((1, 1), (0, 2)),
)
async def test_batch_run_counts_must_match_persisted_identities(
    tmp_path: Path,
    evaluated_run_count: int,
    failed_run_count: int,
) -> None:
    scenario = await _scenario(tmp_path, run_id="counted-run")
    _failed_scoring_operation(
        scenario,
        operation_id="score-invalid-count",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
        evaluated_run_ids=[],
        failed_run_ids=["counted-run"],
        evaluated_run_count=evaluated_run_count,
        failed_run_count=failed_run_count,
    )

    with pytest.raises(EvaluationDebtIntegrityError, match="count"):
        read_evaluation_debt(scenario.factory)


async def test_batch_success_and_failure_identities_must_be_disjoint(
    tmp_path: Path,
) -> None:
    scenario = await _scenario(tmp_path, run_id="overlapping-run")
    _failed_scoring_operation(
        scenario,
        operation_id="score-overlapping-batch",
        started_at=scenario.evaluated_at + timedelta(minutes=1),
        evaluated_run_ids=["overlapping-run"],
        failed_run_ids=["overlapping-run"],
    )

    with pytest.raises(EvaluationDebtIntegrityError, match="same run"):
        read_evaluation_debt(scenario.factory)


async def _scenario(
    path: Path,
    *,
    run_id: str,
    accept: bool = True,
    mutation: Callable[[Session, str, datetime], None] | None = None,
) -> _Scenario:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await _completed_result()
    evaluated_at = _evaluation_time(result)
    blob_store = BlobStore(path / "blobs")
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(_config_payload(result))
        if mutation is None:
            ForecastRunRepository(session).save_result(
                run_id=run_id,
                config_hash=config_hash,
                result=result,
            )
        else:
            _save_with_mutation(
                session,
                run_id=run_id,
                config_hash=config_hash,
                result=result,
                mutation=lambda active: mutation(active, run_id, evaluated_at),
            )
        _append_outcome(
            session,
            blob_store,
            fetched_at=evaluated_at,
            accept=accept,
        )
    return _Scenario(
        engine=engine,
        factory=factory,
        blob_store=blob_store,
        run_id=run_id,
        evaluated_at=evaluated_at,
    )


async def _add_completed_run(scenario: _Scenario, *, run_id: str) -> None:
    result = await _completed_result()
    with session_scope(scenario.factory) as session:
        existing = session.get(ForecastRunRow, scenario.run_id)
        assert existing is not None
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=existing.config_hash,
            result=result,
        )


async def _completed_result() -> ForecastRunResult:
    return await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=_TICKER,
                title="Will the evaluation debt fixture resolve?",
                rules_primary="Resolves Yes if the fixture condition is met.",
                settlement_sources=("Fixture authority",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.45,
                    no_ask=0.58,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run(_TICKER)


def _config_payload(result: ForecastRunResult) -> dict[str, JsonValue]:
    return {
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


def _evaluation_time(result: ForecastRunResult) -> datetime:
    completed_at = max(
        event.completed_at
        for event in result.stage_events
        if event.completed_at is not None
    )
    return completed_at + timedelta(days=2)


def _append_outcome(
    session: Session,
    blob_store: BlobStore,
    *,
    fetched_at: datetime,
    accept: bool,
) -> None:
    operation_id = "outcome-source-operation"
    operations = OperationRepository(session)
    operations.submit(
        operation_id=operation_id,
        kind=OperationKind.OUTCOME_SYNC,
        idempotency_key=operation_id,
        request={"limit": 1},
        created_at=fetched_at - timedelta(minutes=2),
    )
    claimed = operations.claim_next(started_at=fetched_at - timedelta(minutes=1))
    assert claimed is not None and claimed.operation_id == operation_id
    operations.mark_succeeded(operation_id, completed_at=fetched_at)

    payload: dict[str, JsonValue] = {
        "market": {
            "ticker": _TICKER,
            "status": "finalized",
            "result": "yes",
            "settlement_ts": (fetched_at - timedelta(days=1)).isoformat(),
        }
    }
    artifact_hash = blob_store.put_json(payload)
    ArtifactRepository(session, blob_store).register_blob(
        artifact_hash,
        content_type="application/json",
        created_at=fetched_at,
    )
    outcomes = OutcomeRepository(session, blob_store)
    observation = outcomes.append_observation(
        OutcomeObservationInput(
            observation_id="accepted-outcome-observation",
            operation_id=operation_id,
            market_ticker=_TICKER,
            payload_ticker=_TICKER,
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
    if accept:
        outcomes.accept_outcome(
            observation.observation_id,
            market_ticker=_TICKER,
            accepted_at=fetched_at,
        )


def _evaluate(
    scenario: _Scenario,
    *,
    run_id: str | None = None,
    evaluated_at: datetime | None = None,
) -> None:
    with session_scope(scenario.factory) as session:
        EvaluationRepository(session).evaluate_accepted_run(
            run_id or scenario.run_id,
            evaluated_at=evaluated_at or scenario.evaluated_at,
        )


def _save_with_mutation(
    session: Session,
    *,
    run_id: str,
    config_hash: str,
    result: ForecastRunResult,
    mutation: Callable[[Session], None],
) -> None:
    mutated = False

    def before_terminal(
        active_session: Session,
        _flush_context: object,
        _instances: object,
    ) -> None:
        nonlocal mutated
        run = active_session.get(ForecastRunRow, run_id)
        if mutated or run is None or run.status != RunStatus.COMPLETED.value:
            return
        mutation(active_session)
        mutated = True

    event.listen(session, "before_flush", before_terminal)
    try:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )
    finally:
        event.remove(session, "before_flush", before_terminal)
    assert mutated


def _remove_forecast_reveal(
    session: Session,
    run_id: str,
    _evaluated_at: datetime,
) -> None:
    session.execute(
        delete(MarketRevealRow)
        .where(
            MarketRevealRow.run_id == run_id,
            MarketRevealRow.purpose == "forecast",
        )
        .execution_options(synchronize_session=False)
    )


def _move_policy_after_resolution(
    session: Session,
    run_id: str,
    evaluated_at: datetime,
) -> None:
    decision_id = session.scalar(
        select(PolicyDecisionRow.id)
        .where(PolicyDecisionRow.run_id == run_id)
        .order_by(PolicyDecisionRow.id)
        .limit(1)
    )
    assert decision_id is not None
    session.execute(
        update(PolicyDecisionRow)
        .where(PolicyDecisionRow.id == decision_id)
        .values(decided_at=evaluated_at - timedelta(days=1))
        .execution_options(synchronize_session=False)
    )


def _failed_scoring_operation(
    scenario: _Scenario,
    *,
    operation_id: str,
    started_at: datetime,
    retry_of: str | None = None,
    evaluated_run_ids: JsonValue | None = None,
    failed_run_ids: JsonValue | None = None,
    evaluated_run_count: int | None = None,
    failed_run_count: int | None = None,
) -> str:
    with session_scope(scenario.factory) as session:
        operations = OperationRepository(session)
        if retry_of is None:
            operations.submit(
                operation_id=operation_id,
                kind=OperationKind.OUTCOME_SYNC,
                idempotency_key=operation_id,
                request={"limit": 1},
                created_at=started_at - timedelta(seconds=1),
            )
        else:
            operations.retry_terminal(
                retry_of,
                new_operation_id=operation_id,
                idempotency_key=operation_id,
                created_at=started_at - timedelta(seconds=1),
            )
        claimed = operations.claim_next(started_at=started_at)
        assert claimed is not None and claimed.operation_id == operation_id
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.RUNNING,
            payload={"market_ticker": _TICKER},
            created_at=started_at,
        )
        failed_at = started_at + timedelta(minutes=1)
        failed_payload: dict[str, JsonValue] = {
            "market_ticker": _TICKER,
            "run_id": scenario.run_id,
            "error_type": "RuntimeError",
        }
        if failed_run_ids is not None:
            persisted_evaluated_run_ids = (
                evaluated_run_ids if evaluated_run_ids is not None else []
            )
            failed_payload["evaluated_run_ids"] = persisted_evaluated_run_ids
            failed_payload["failed_run_ids"] = failed_run_ids
            inferred_evaluated_count = (
                len(persisted_evaluated_run_ids)
                if isinstance(persisted_evaluated_run_ids, list)
                else 0
            )
            inferred_failed_count = (
                len(failed_run_ids) if isinstance(failed_run_ids, list) else 0
            )
            failed_payload["evaluated_runs"] = (
                evaluated_run_count
                if evaluated_run_count is not None
                else inferred_evaluated_count
            )
            failed_payload["failed_runs"] = (
                failed_run_count
                if failed_run_count is not None
                else inferred_failed_count
            )
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.FAILED,
            payload=failed_payload,
            created_at=failed_at,
        )
        operations.mark_failed(
            operation_id,
            error_type="OutcomeSyncPartialError",
            error_message="Scoring failed.",
            failed_at=failed_at,
        )
    return operation_id


def _interrupted_scoring_operation(
    scenario: _Scenario,
    *,
    operation_id: str,
    started_at: datetime,
) -> str:
    with session_scope(scenario.factory) as session:
        operations = OperationRepository(session)
        operations.submit(
            operation_id=operation_id,
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key=operation_id,
            request={"limit": 1},
            created_at=started_at - timedelta(seconds=1),
        )
        claimed = operations.claim_next(started_at=started_at)
        assert claimed is not None and claimed.operation_id == operation_id
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.RUNNING,
            payload={"market_ticker": _TICKER, "run_id": scenario.run_id},
            created_at=started_at,
        )
        operations.mark_interrupted(
            operation_id,
            interrupted_at=started_at + timedelta(minutes=1),
        )
    return operation_id


def _retry_without_scoring(
    scenario: _Scenario,
    *,
    source_operation_id: str,
    operation_id: str,
    status: OperationStatus,
    created_at: datetime,
) -> str:
    with session_scope(scenario.factory) as session:
        operations = OperationRepository(session)
        operations.retry_terminal(
            source_operation_id,
            new_operation_id=operation_id,
            idempotency_key=operation_id,
            created_at=created_at,
        )
        if status is not OperationStatus.QUEUED:
            _finish_retry_operation(
                operations,
                operation_id=operation_id,
                status=status,
                finished_at=created_at + timedelta(minutes=1),
            )
    return operation_id


def _active_scoring_retry(
    scenario: _Scenario,
    *,
    source_operation_id: str,
    operation_id: str,
    started_at: datetime,
) -> None:
    with session_scope(scenario.factory) as session:
        operations = OperationRepository(session)
        operations.retry_terminal(
            source_operation_id,
            new_operation_id=operation_id,
            idempotency_key=operation_id,
            created_at=started_at - timedelta(seconds=1),
        )
        claimed = operations.claim_next(started_at=started_at)
        assert claimed is not None and claimed.operation_id == operation_id
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.RUNNING,
            payload={"market_ticker": _TICKER},
            created_at=started_at,
        )


def _finish_retry_without_scoring(
    scenario: _Scenario,
    *,
    operation_id: str,
    status: OperationStatus,
    finished_at: datetime,
) -> None:
    with session_scope(scenario.factory) as session:
        _finish_retry_operation(
            OperationRepository(session),
            operation_id=operation_id,
            status=status,
            finished_at=finished_at,
        )


def _finish_retry_operation(
    operations: OperationRepository,
    *,
    operation_id: str,
    status: OperationStatus,
    finished_at: datetime,
) -> None:
    if status is OperationStatus.CANCELLED:
        operations.request_cancellation(operation_id, requested_at=finished_at)
        return
    claimed = operations.claim_next(started_at=finished_at - timedelta(seconds=1))
    assert claimed is not None and claimed.operation_id == operation_id
    if status is OperationStatus.RUNNING:
        return
    if status is OperationStatus.FAILED:
        operations.mark_failed(
            operation_id,
            error_type="TransientRetryError",
            error_message="Retry failed before scoring started.",
            failed_at=finished_at,
        )
        return
    if status is OperationStatus.INTERRUPTED:
        operations.mark_interrupted(operation_id, interrupted_at=finished_at)
        return
    if status is OperationStatus.SUCCEEDED:
        operations.mark_succeeded(operation_id, completed_at=finished_at)
        return
    raise AssertionError(f"unsupported retry status: {status}")


def _completed_scoring_operation(
    scenario: _Scenario,
    *,
    operation_id: str,
    started_at: datetime,
) -> None:
    with session_scope(scenario.factory) as session:
        operations = OperationRepository(session)
        operations.submit(
            operation_id=operation_id,
            kind=OperationKind.OUTCOME_SYNC,
            idempotency_key=operation_id,
            request={"limit": 1},
            created_at=started_at - timedelta(seconds=1),
        )
        claimed = operations.claim_next(started_at=started_at)
        assert claimed is not None and claimed.operation_id == operation_id
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.RUNNING,
            payload={"market_ticker": _TICKER},
            created_at=started_at,
        )
        completed_at = started_at + timedelta(minutes=1)
        operations.record_stage(
            operation_id,
            stage_name="outcome_evaluation",
            status=StageStatus.COMPLETED,
            payload={"market_ticker": _TICKER, "evaluated_runs": 1},
            created_at=completed_at,
        )
        operations.mark_succeeded(operation_id, completed_at=completed_at)
