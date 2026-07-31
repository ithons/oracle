from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

from pydantic import AwareDatetime, Field
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.time import normalize_utc, utc_now
from oracle.core.types import JsonValue, OracleModel, RunStatus, StageStatus
from oracle.evaluation.policy import evaluate_policy_decision
from oracle.evaluation.schemas import EvaluationExclusionV2, ForecastEvaluationV2
from oracle.persistence.models import (
    EvaluationRecordRow,
    ForecastRunRow,
    OperationKind,
    OperationRow,
    OperationStatus,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
)
from oracle.persistence.repositories import (
    EvaluationConflictError,
    EvaluationProvenanceError,
    OperationDetailRecord,
    OperationRepository,
    OperationStateError,
    _derive_run_evaluations,
    _evaluation_derivation,
    _evaluation_record_from_row,
    _policy_decision_from_row,
    _policy_evaluation_from_row,
)


class EvaluationCoverageStatus(StrEnum):
    NO_ACCEPTED_OUTCOME = "no_accepted_outcome"
    COMPLETE = "complete"
    COMPLETE_WITH_EXCLUSIONS = "complete_with_exclusions"
    DEBT = "debt"
    BLOCKED = "blocked"


class EvaluationDebtReason(StrEnum):
    MISSING_EVALUATION = "missing_evaluation"
    PARTIAL_TARGET_COVERAGE = "partial_target_coverage"
    MISSING_POLICY_EVALUATION = "missing_policy_evaluation"
    FAILED_SCORING = "failed_scoring"
    INTERRUPTED_SCORING = "interrupted_scoring"
    SCORING_IN_PROGRESS = "scoring_in_progress"
    INVALID_SOURCE_GRAPH = "invalid_source_graph"


class EvaluationDebtIntegrityError(RuntimeError):
    pass


class EvaluationDebtViewTooLargeError(RuntimeError):
    pass


EVALUATION_DEBT_VIEW_LIMIT = 500


class EvaluationRunCoverage(OracleModel):
    run_id: str
    market_ticker: str
    status: EvaluationCoverageStatus
    is_debt: bool
    reasons: tuple[EvaluationDebtReason, ...] = ()
    retryable: bool
    accepted_outcome_at: AwareDatetime | None = None
    eligible_at: AwareDatetime | None = None
    first_attempted_at: AwareDatetime | None = None
    last_attempted_at: AwareDatetime | None = None
    expected_target_count: int | None = Field(default=None, ge=0)
    stored_target_count: int = Field(ge=0)
    scored_target_count: int = Field(ge=0)
    excluded_target_count: int = Field(ge=0)
    missing_target_ids: tuple[str, ...] = ()
    expected_policy_count: int | None = Field(default=None, ge=0)
    stored_policy_count: int = Field(ge=0)
    missing_policy_decision_ids: tuple[str, ...] = ()
    scoring_attempt_count: int = Field(ge=0)
    last_operation_id: str | None = None
    last_operation_status: OperationStatus | None = None
    blocking_error_type: str | None = None


class EvaluationMarketDebt(OracleModel):
    market_ticker: str
    completed_run_count: int = Field(ge=1)
    debt_run_count: int = Field(ge=0)
    retryable_debt_run_count: int = Field(ge=0)
    blocked_run_count: int = Field(ge=0)
    no_accepted_outcome_run_count: int = Field(ge=0)
    excluded_target_count: int = Field(ge=0)
    reasons: tuple[EvaluationDebtReason, ...] = ()
    earliest_eligible_at: AwareDatetime | None = None
    first_attempted_at: AwareDatetime | None = None
    last_attempted_at: AwareDatetime | None = None


class EvaluationDebtSummary(OracleModel):
    completed_run_count: int = Field(ge=0)
    market_count: int = Field(ge=0)
    debt_run_count: int = Field(ge=0)
    debt_market_count: int = Field(ge=0)
    retryable_debt_run_count: int = Field(ge=0)
    blocked_run_count: int = Field(ge=0)
    no_accepted_outcome_run_count: int = Field(ge=0)
    complete_run_count: int = Field(ge=0)
    complete_with_exclusions_run_count: int = Field(ge=0)
    scored_target_count: int = Field(ge=0)
    excluded_target_count: int = Field(ge=0)
    missing_target_count: int = Field(ge=0)
    missing_policy_evaluation_count: int = Field(ge=0)
    failed_scoring_run_count: int = Field(ge=0)
    interrupted_scoring_run_count: int = Field(ge=0)


class EvaluationDebtReport(OracleModel):
    observed_at: AwareDatetime
    summary: EvaluationDebtSummary
    markets: tuple[EvaluationMarketDebt, ...]
    runs: tuple[EvaluationRunCoverage, ...]
    total_run_count: int = Field(ge=0)
    filtered_run_count: int = Field(ge=0)
    limit: int = Field(ge=1, le=500)
    offset: int = Field(ge=0)


@dataclass(frozen=True, slots=True)
class _ScoringAttempt:
    operation_id: str
    operation_status: OperationStatus
    market_ticker: str
    run_id: str | None
    started_at: datetime
    observed_at: datetime | None
    stage_status: StageStatus
    retried_by_operation_id: str | None
    error_type: str | None


class EvaluationDebtRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def list_run_coverage(self) -> tuple[EvaluationRunCoverage, ...]:
        self._session.flush()
        runs = tuple(
            self._session.scalars(
                select(ForecastRunRow)
                .where(ForecastRunRow.status == RunStatus.COMPLETED.value)
                .order_by(
                    ForecastRunRow.created_at,
                    ForecastRunRow.id,
                )
            )
        )
        attempts_by_market = self._scoring_attempts_by_market()
        return tuple(
            self._run_coverage(run, attempts_by_market.get(_run_market(run), ()))
            for run in runs
        )

    def _run_coverage(
        self,
        run: ForecastRunRow,
        market_attempts: tuple[_ScoringAttempt, ...],
    ) -> EvaluationRunCoverage:
        market_ticker = _run_market(run)
        outcome = self._session.get(OutcomeRow, market_ticker)
        stored_rows = tuple(
            self._session.scalars(
                select(EvaluationRecordRow)
                .where(EvaluationRecordRow.run_id == run.id)
                .order_by(EvaluationRecordRow.id)
            )
        )
        stored_policy_rows = tuple(
            self._session.scalars(
                select(PolicyEvaluationRow)
                .where(PolicyEvaluationRow.run_id == run.id)
                .order_by(PolicyEvaluationRow.decision_id)
            )
        )
        if outcome is None:
            if stored_rows or stored_policy_rows:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} has evaluation records without an accepted outcome"
                )
            return EvaluationRunCoverage(
                run_id=run.id,
                market_ticker=market_ticker,
                status=EvaluationCoverageStatus.NO_ACCEPTED_OUTCOME,
                is_debt=False,
                retryable=False,
                stored_target_count=0,
                scored_target_count=0,
                excluded_target_count=0,
                stored_policy_count=0,
                scoring_attempt_count=0,
            )

        accepted_at = _utc(outcome.accepted_at)
        eligible_at = max(accepted_at, _utc(run.completed_at or run.created_at))
        attempts = tuple(
            attempt
            for attempt in market_attempts
            if attempt.started_at >= eligible_at
            and (attempt.run_id is None or attempt.run_id == run.id)
        )
        try:
            expected = _derive_run_evaluations(
                self._session,
                run,
                outcome,
                evaluated_at=eligible_at,
            )
            decisions = tuple(
                _policy_decision_from_row(row)
                for row in self._session.scalars(
                    select(PolicyDecisionRow)
                    .where(PolicyDecisionRow.run_id == run.id)
                    .order_by(PolicyDecisionRow.id)
                )
            )
            expected_policy = {
                decision.decision_id: evaluate_policy_decision(
                    decision,
                    outcome=bool(outcome.outcome),
                    resolved_at=_utc(outcome.resolved_at),
                )
                for decision in decisions
            }
        except (EvaluationProvenanceError, ValueError) as exc:
            return self._blocked_coverage(
                run=run,
                market_ticker=market_ticker,
                accepted_at=accepted_at,
                eligible_at=eligible_at,
                attempts=attempts,
                stored_rows=stored_rows,
                stored_policy_rows=stored_policy_rows,
                error=exc,
            )

        expected_by_id = {record.evaluation_id: (record, source) for record, source in expected}
        if len(expected_by_id) != len(expected):
            raise EvaluationDebtIntegrityError(
                f"run {run.id!r} derives duplicate evaluation identities"
            )
        stored_by_id = {row.id: row for row in stored_rows}
        if len(stored_by_id) != len(stored_rows):
            raise EvaluationDebtIntegrityError(
                f"run {run.id!r} stores duplicate evaluation identities"
            )
        unexpected = set(stored_by_id) - set(expected_by_id)
        if unexpected:
            raise EvaluationDebtIntegrityError(
                f"run {run.id!r} stores evaluations outside the accepted outcome graph"
            )

        parsed_records: list[ForecastEvaluationV2 | EvaluationExclusionV2] = []
        for evaluation_id, row in stored_by_id.items():
            expected_record, source = expected_by_id[evaluation_id]
            try:
                record = _evaluation_record_from_row(row)
            except EvaluationConflictError as exc:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} contains an invalid evaluation record"
                ) from exc
            derivation = _evaluation_derivation(expected_record, source)
            if (
                row.source_hash != derivation.source_hash
                or row.derivation_hash != derivation.derivation_hash
                or row.derivation_json != derivation.derivation_payload
            ):
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} evaluation derivation disagrees with immutable sources"
                )
            parsed_records.append(record)

        stored_policy = {}
        for policy_row in stored_policy_rows:
            if policy_row.decision_id in stored_policy:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} stores duplicate policy evaluation identities"
                )
            try:
                stored_policy[policy_row.decision_id] = _policy_evaluation_from_row(policy_row)
            except (ValueError, TypeError) as exc:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} contains an invalid policy evaluation"
                ) from exc
        unexpected_policy = set(stored_policy) - set(expected_policy)
        if unexpected_policy:
            raise EvaluationDebtIntegrityError(
                f"run {run.id!r} stores policy evaluations without source decisions"
            )
        for decision_id, evaluation in stored_policy.items():
            if evaluation != expected_policy[decision_id]:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} policy evaluation disagrees with accepted truth"
                )

        missing_target_ids = tuple(sorted(set(expected_by_id) - set(stored_by_id)))
        missing_policy_ids = tuple(sorted(set(expected_policy) - set(stored_policy)))
        scored_count = sum(isinstance(record, ForecastEvaluationV2) for record in parsed_records)
        excluded_count = sum(isinstance(record, EvaluationExclusionV2) for record in parsed_records)
        reasons: list[EvaluationDebtReason] = []
        if missing_target_ids:
            reasons.append(
                EvaluationDebtReason.MISSING_EVALUATION
                if not stored_rows
                else EvaluationDebtReason.PARTIAL_TARGET_COVERAGE
            )
        if missing_policy_ids:
            reasons.append(EvaluationDebtReason.MISSING_POLICY_EVALUATION)

        if not reasons:
            self._assert_no_completed_attempt_claim_mismatch(run.id, attempts, debt=False)
            first_attempted_at, last_attempted_at = _attempt_window(
                stored_rows=stored_rows,
                attempts=attempts,
            )
            return EvaluationRunCoverage(
                run_id=run.id,
                market_ticker=market_ticker,
                status=(
                    EvaluationCoverageStatus.COMPLETE_WITH_EXCLUSIONS
                    if excluded_count
                    else EvaluationCoverageStatus.COMPLETE
                ),
                is_debt=False,
                retryable=False,
                accepted_outcome_at=accepted_at,
                eligible_at=eligible_at,
                first_attempted_at=first_attempted_at,
                last_attempted_at=last_attempted_at,
                expected_target_count=len(expected_by_id),
                stored_target_count=len(stored_rows),
                scored_target_count=scored_count,
                excluded_target_count=excluded_count,
                expected_policy_count=len(expected_policy),
                stored_policy_count=len(stored_policy),
                scoring_attempt_count=len(attempts),
                last_operation_id=attempts[-1].operation_id if attempts else None,
                last_operation_status=(attempts[-1].operation_status if attempts else None),
            )

        self._assert_no_completed_attempt_claim_mismatch(run.id, attempts, debt=True)
        reasons.extend(_attempt_reasons(attempts))
        latest = attempts[-1] if attempts else None
        first_attempted_at, last_attempted_at = _attempt_window(
            stored_rows=stored_rows,
            attempts=attempts,
        )
        return EvaluationRunCoverage(
            run_id=run.id,
            market_ticker=market_ticker,
            status=EvaluationCoverageStatus.DEBT,
            is_debt=True,
            reasons=_unique_reasons(reasons),
            retryable=_is_retryable(latest),
            accepted_outcome_at=accepted_at,
            eligible_at=eligible_at,
            first_attempted_at=first_attempted_at,
            last_attempted_at=last_attempted_at,
            expected_target_count=len(expected_by_id),
            stored_target_count=len(stored_rows),
            scored_target_count=scored_count,
            excluded_target_count=excluded_count,
            missing_target_ids=missing_target_ids,
            expected_policy_count=len(expected_policy),
            stored_policy_count=len(stored_policy),
            missing_policy_decision_ids=missing_policy_ids,
            scoring_attempt_count=len(attempts),
            last_operation_id=latest.operation_id if latest is not None else None,
            last_operation_status=latest.operation_status if latest is not None else None,
        )

    def _blocked_coverage(
        self,
        *,
        run: ForecastRunRow,
        market_ticker: str,
        accepted_at: datetime,
        eligible_at: datetime,
        attempts: tuple[_ScoringAttempt, ...],
        stored_rows: tuple[EvaluationRecordRow, ...],
        stored_policy_rows: tuple[PolicyEvaluationRow, ...],
        error: Exception,
    ) -> EvaluationRunCoverage:
        for row in stored_rows:
            try:
                _evaluation_record_from_row(row)
            except EvaluationConflictError as exc:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} contains an invalid evaluation record"
                ) from exc
        for policy_row in stored_policy_rows:
            try:
                _policy_evaluation_from_row(policy_row)
            except (TypeError, ValueError) as exc:
                raise EvaluationDebtIntegrityError(
                    f"run {run.id!r} contains an invalid policy evaluation"
                ) from exc
        latest = attempts[-1] if attempts else None
        first_attempted_at, last_attempted_at = _attempt_window(
            stored_rows=stored_rows,
            attempts=attempts,
        )
        return EvaluationRunCoverage(
            run_id=run.id,
            market_ticker=market_ticker,
            status=EvaluationCoverageStatus.BLOCKED,
            is_debt=True,
            reasons=_unique_reasons(
                [EvaluationDebtReason.INVALID_SOURCE_GRAPH, *_attempt_reasons(attempts)]
            ),
            retryable=False,
            accepted_outcome_at=accepted_at,
            eligible_at=eligible_at,
            first_attempted_at=first_attempted_at,
            last_attempted_at=last_attempted_at,
            stored_target_count=len(stored_rows),
            scored_target_count=sum(row.status == "scored" for row in stored_rows),
            excluded_target_count=sum(row.status == "excluded" for row in stored_rows),
            stored_policy_count=len(stored_policy_rows),
            scoring_attempt_count=len(attempts),
            last_operation_id=latest.operation_id if latest is not None else None,
            last_operation_status=latest.operation_status if latest is not None else None,
            blocking_error_type=type(error).__name__,
        )

    @staticmethod
    def _assert_no_completed_attempt_claim_mismatch(
        run_id: str,
        attempts: tuple[_ScoringAttempt, ...],
        *,
        debt: bool,
    ) -> None:
        if debt and any(attempt.stage_status is StageStatus.COMPLETED for attempt in attempts):
            raise EvaluationDebtIntegrityError(
                f"run {run_id!r} remains incomplete after scoring claimed completion"
            )

    def _scoring_attempts_by_market(self) -> dict[str, tuple[_ScoringAttempt, ...]]:
        operation_ids = tuple(
            self._session.scalars(
                select(OperationRow.id)
                .where(OperationRow.kind == OperationKind.OUTCOME_SYNC.value)
                .order_by(OperationRow.created_at, OperationRow.id)
            )
        )
        repository = OperationRepository(self._session)
        details: dict[str, OperationDetailRecord] = {}
        attempts: dict[str, list[_ScoringAttempt]] = defaultdict(list)
        for operation_id in operation_ids:
            try:
                detail = repository.get_detail(operation_id)
            except OperationStateError as exc:
                raise EvaluationDebtIntegrityError(
                    f"outcome operation {operation_id!r} failed its integrity check"
                ) from exc
            if detail is None:
                raise EvaluationDebtIntegrityError(
                    f"outcome operation {operation_id!r} disappeared during debt inspection"
                )
            details[operation_id] = detail
            for attempt in _operation_scoring_attempts(detail):
                if attempt.run_id is not None:
                    run = self._session.get(ForecastRunRow, attempt.run_id)
                    if run is None or run.market_ticker != attempt.market_ticker:
                        raise EvaluationDebtIntegrityError(
                            f"outcome operation {operation_id!r} names an invalid scoring run"
                        )
                attempts[attempt.market_ticker].append(attempt)
        return {
            market_ticker: tuple(
                sorted(
                    (
                        _resolve_retry_lineage(attempt, details=details)
                        for attempt in items
                    ),
                    key=_attempt_sort_key,
                )
            )
            for market_ticker, items in attempts.items()
        }


def read_evaluation_debt(
    session_factory: sessionmaker[Session],
    *,
    statuses: tuple[EvaluationCoverageStatus, ...] | None = None,
    market: str | None = None,
    retryable: bool | None = None,
    limit: int = EVALUATION_DEBT_VIEW_LIMIT,
    offset: int = 0,
    clock: Callable[[], datetime] = utc_now,
) -> EvaluationDebtReport:
    if limit != EVALUATION_DEBT_VIEW_LIMIT:
        raise ValueError("evaluation debt views require limit 500")
    if offset != 0:
        raise ValueError("evaluation debt views require offset 0")
    normalized_market = market.strip() if market is not None else None
    if normalized_market is not None and not 1 <= len(normalized_market) <= 128:
        raise ValueError("market must contain from 1 through 128 characters")
    with session_factory() as session:
        _materialize_consistent_read(session)
        runs = EvaluationDebtRepository(session).list_run_coverage()
    global_markets = _summarize_markets(runs)
    summary = _summarize_runs(runs, global_markets)
    selected_statuses = frozenset(statuses or ())
    filtered_runs = tuple(
        run
        for run in runs
        if (not selected_statuses or run.status in selected_statuses)
        and (normalized_market is None or run.market_ticker == normalized_market)
        and (retryable is None or run.retryable is retryable)
    )
    if len(filtered_runs) > EVALUATION_DEBT_VIEW_LIMIT:
        raise EvaluationDebtViewTooLargeError(
            "evaluation debt view exceeds its bounded response"
        )
    return EvaluationDebtReport(
        observed_at=_utc(clock()),
        summary=summary,
        markets=_summarize_markets(filtered_runs),
        runs=filtered_runs,
        total_run_count=len(runs),
        filtered_run_count=len(filtered_runs),
        limit=limit,
        offset=offset,
    )


def _materialize_consistent_read(session: Session) -> None:
    connection = session.connection()
    if connection.dialect.name != "sqlite":
        return
    driver_connection = connection.connection.driver_connection
    # sqlite3 legacy transaction control does not start a transaction for SELECT.
    if getattr(driver_connection, "in_transaction", None) is False:
        connection.exec_driver_sql("BEGIN")


def _operation_scoring_attempts(
    detail: OperationDetailRecord,
) -> tuple[_ScoringAttempt, ...]:
    operation = detail.operation
    open_attempts: dict[str, tuple[datetime, str | None, str | None]] = {}
    attempts: list[_ScoringAttempt] = []
    for event in detail.events:
        if event.stage_name != "outcome_evaluation":
            continue
        market_ticker = event.payload.get("market_ticker")
        if not isinstance(market_ticker, str) or not market_ticker.strip():
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has an unscoped evaluation event"
            )
        run_id_value = event.payload.get("run_id")
        if run_id_value is not None and (
            not isinstance(run_id_value, str)
            or not run_id_value
            or run_id_value != run_id_value.strip()
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has an invalid evaluation run"
            )
        evaluated_run_ids = _event_run_ids(
            event.payload,
            key="evaluated_run_ids",
            allow_empty=True,
            operation_id=operation.operation_id,
        )
        failed_run_ids = _event_run_ids(
            event.payload,
            key="failed_run_ids",
            allow_empty=False,
            operation_id=operation.operation_id,
        )
        _validate_event_run_count(
            event.payload,
            run_ids=evaluated_run_ids,
            count_key="evaluated_runs",
            operation_id=operation.operation_id,
        )
        _validate_event_run_count(
            event.payload,
            run_ids=failed_run_ids,
            count_key="failed_runs",
            operation_id=operation.operation_id,
        )
        if (
            evaluated_run_ids is not None
            and failed_run_ids is not None
            and set(evaluated_run_ids) & set(failed_run_ids)
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} attributes scoring "
                "success and failure to the same run"
            )
        error_type_value = event.payload.get("error_type")
        if error_type_value is not None and not isinstance(error_type_value, str):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has an invalid scoring error"
            )
        stage_status = event.stage_status
        if (
            (evaluated_run_ids is not None or failed_run_ids is not None)
            and stage_status is StageStatus.RUNNING
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} records terminal runs "
                "while scoring is still running"
            )
        if failed_run_ids is not None and stage_status is not StageStatus.FAILED:
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} records failed runs "
                "outside a failed scoring event"
            )
        if stage_status is StageStatus.RUNNING:
            if market_ticker in open_attempts:
                raise EvaluationDebtIntegrityError(
                    f"outcome operation {operation.operation_id!r} starts scoring twice"
                )
            open_attempts[market_ticker] = (event.created_at, run_id_value, error_type_value)
            continue
        if stage_status not in {StageStatus.COMPLETED, StageStatus.FAILED}:
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has an invalid scoring stage"
            )
        if stage_status is StageStatus.FAILED and (
            (evaluated_run_ids is None) != (failed_run_ids is None)
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has incomplete run attribution"
            )
        opened = open_attempts.pop(market_ticker, None)
        if opened is None:
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} closes scoring before starting it"
            )
        started_at, started_run_id, started_error_type = opened
        if started_run_id is not None and run_id_value not in {None, started_run_id}:
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} changes scoring runs mid-attempt"
            )
        singular_run_id = run_id_value or started_run_id
        if (
            failed_run_ids is not None
            and singular_run_id is not None
            and failed_run_ids[0] != singular_run_id
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} has incoherent failed run IDs"
            )
        if evaluated_run_ids is None and failed_run_ids is None:
            attempts.append(
                _ScoringAttempt(
                    operation_id=operation.operation_id,
                    operation_status=operation.status,
                    market_ticker=market_ticker,
                    run_id=singular_run_id,
                    started_at=_utc(started_at),
                    observed_at=_utc(event.created_at),
                    stage_status=stage_status,
                    retried_by_operation_id=detail.lineage.retried_by_operation_id,
                    error_type=error_type_value or started_error_type,
                )
            )
            continue
        attempts.extend(
            _ScoringAttempt(
                operation_id=operation.operation_id,
                operation_status=operation.status,
                market_ticker=market_ticker,
                run_id=attributed_run_id,
                started_at=_utc(started_at),
                observed_at=_utc(event.created_at),
                stage_status=StageStatus.COMPLETED,
                retried_by_operation_id=detail.lineage.retried_by_operation_id,
                error_type=None,
            )
            for attributed_run_id in evaluated_run_ids or ()
        )
        attempts.extend(
            _ScoringAttempt(
                operation_id=operation.operation_id,
                operation_status=operation.status,
                market_ticker=market_ticker,
                run_id=attributed_run_id,
                started_at=_utc(started_at),
                observed_at=_utc(event.created_at),
                stage_status=StageStatus.FAILED,
                retried_by_operation_id=detail.lineage.retried_by_operation_id,
                error_type=error_type_value or started_error_type,
            )
            for attributed_run_id in failed_run_ids or ()
        )

    if open_attempts:
        if operation.status is OperationStatus.SUCCEEDED:
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation.operation_id!r} succeeded with open scoring work"
            )
        for market_ticker, (started_at, run_id, error_type) in open_attempts.items():
            stage_status = (
                StageStatus.RUNNING
                if operation.status
                in {
                    OperationStatus.QUEUED,
                    OperationStatus.RUNNING,
                    OperationStatus.CANCEL_REQUESTED,
                }
                else StageStatus.FAILED
            )
            attempts.append(
                _ScoringAttempt(
                    operation_id=operation.operation_id,
                    operation_status=operation.status,
                    market_ticker=market_ticker,
                    run_id=run_id,
                    started_at=_utc(started_at),
                    observed_at=(
                        _utc(operation.completed_at)
                        if operation.completed_at is not None
                        else None
                    ),
                    stage_status=stage_status,
                    retried_by_operation_id=detail.lineage.retried_by_operation_id,
                    error_type=error_type or operation.error_type,
                )
            )
    return tuple(attempts)


def _event_run_ids(
    payload: dict[str, JsonValue],
    *,
    key: str,
    allow_empty: bool,
    operation_id: str,
) -> tuple[str, ...] | None:
    if key not in payload:
        return None
    raw_ids = payload[key]
    label = key.replace("_", " ")
    if not isinstance(raw_ids, list) or (not allow_empty and not raw_ids):
        raise EvaluationDebtIntegrityError(
            f"outcome operation {operation_id!r} has invalid {label}"
        )
    run_ids: list[str] = []
    for raw_id in raw_ids:
        if (
            not isinstance(raw_id, str)
            or not raw_id
            or raw_id != raw_id.strip()
        ):
            raise EvaluationDebtIntegrityError(
                f"outcome operation {operation_id!r} has invalid {label}"
            )
        run_ids.append(raw_id)
    if len(set(run_ids)) != len(run_ids):
        raise EvaluationDebtIntegrityError(
            f"outcome operation {operation_id!r} has duplicate {label}"
        )
    return tuple(run_ids)


def _validate_event_run_count(
    payload: dict[str, JsonValue],
    *,
    run_ids: tuple[str, ...] | None,
    count_key: str,
    operation_id: str,
) -> None:
    if run_ids is None:
        return
    count = payload.get(count_key)
    if isinstance(count, bool) or not isinstance(count, int) or count != len(run_ids):
        label = count_key.replace("_", " ")
        raise EvaluationDebtIntegrityError(
            f"outcome operation {operation_id!r} has an invalid {label} count"
        )


def _attempt_reasons(
    attempts: tuple[_ScoringAttempt, ...],
) -> tuple[EvaluationDebtReason, ...]:
    if not attempts:
        return ()
    latest = attempts[-1]
    if latest.stage_status is StageStatus.RUNNING:
        return (EvaluationDebtReason.SCORING_IN_PROGRESS,)
    if latest.operation_status in {
        OperationStatus.INTERRUPTED,
        OperationStatus.CANCELLED,
    }:
        return (EvaluationDebtReason.INTERRUPTED_SCORING,)
    if latest.stage_status is StageStatus.FAILED:
        return (EvaluationDebtReason.FAILED_SCORING,)
    return ()


def _resolve_retry_lineage(
    attempt: _ScoringAttempt,
    *,
    details: dict[str, OperationDetailRecord],
) -> _ScoringAttempt:
    successor_id = attempt.retried_by_operation_id
    if successor_id is None:
        return attempt
    visited = {attempt.operation_id}
    while successor_id is not None:
        if successor_id in visited:
            raise EvaluationDebtIntegrityError("scoring retry lineage contains a cycle")
        visited.add(successor_id)
        successor = details.get(successor_id)
        if successor is None:
            raise EvaluationDebtIntegrityError("scoring retry lineage is incomplete")
        if _operation_has_scoring_attempt(
            successor,
            market_ticker=attempt.market_ticker,
            run_id=attempt.run_id,
        ):
            return attempt
        status = successor.operation.status
        if status in {
            OperationStatus.QUEUED,
            OperationStatus.RUNNING,
            OperationStatus.CANCEL_REQUESTED,
        }:
            return attempt
        if status is OperationStatus.SUCCEEDED:
            raise EvaluationDebtIntegrityError(
                "successful scoring retry has no evaluation event for its market"
            )
        successor_id = successor.lineage.retried_by_operation_id
    return replace(attempt, retried_by_operation_id=None)


def _operation_has_scoring_attempt(
    detail: OperationDetailRecord,
    *,
    market_ticker: str,
    run_id: str | None,
) -> bool:
    return any(
        attempt.market_ticker == market_ticker
        and (
            (run_id is None and attempt.run_id is None)
            or (
                run_id is not None
                and (attempt.run_id is None or attempt.run_id == run_id)
            )
        )
        for attempt in _operation_scoring_attempts(detail)
    )


def _is_retryable(attempt: _ScoringAttempt | None) -> bool:
    if attempt is None:
        return True
    if attempt.stage_status is StageStatus.RUNNING:
        return False
    if attempt.retried_by_operation_id is not None:
        return False
    return attempt.error_type != "OperationIntegrityError"


def _attempt_window(
    *,
    stored_rows: tuple[EvaluationRecordRow, ...],
    attempts: tuple[_ScoringAttempt, ...],
) -> tuple[datetime | None, datetime | None]:
    first_candidates = [_utc(row.evaluated_at) for row in stored_rows]
    first_candidates.extend(attempt.started_at for attempt in attempts)
    last_candidates = [_utc(row.evaluated_at) for row in stored_rows]
    last_candidates.extend(
        attempt.observed_at or attempt.started_at
        for attempt in attempts
    )
    return (
        min(first_candidates) if first_candidates else None,
        max(last_candidates) if last_candidates else None,
    )


def _summarize_markets(
    runs: tuple[EvaluationRunCoverage, ...],
) -> tuple[EvaluationMarketDebt, ...]:
    grouped: dict[str, list[EvaluationRunCoverage]] = defaultdict(list)
    for run in runs:
        grouped[run.market_ticker].append(run)
    summaries: list[EvaluationMarketDebt] = []
    for market_ticker, items in sorted(grouped.items()):
        debt = tuple(item for item in items if item.is_debt)
        eligible = tuple(
            item.eligible_at for item in debt if item.eligible_at is not None
        )
        attempted_first = tuple(
            item.first_attempted_at
            for item in debt
            if item.first_attempted_at is not None
        )
        attempted_last = tuple(
            item.last_attempted_at
            for item in debt
            if item.last_attempted_at is not None
        )
        summaries.append(
            EvaluationMarketDebt(
                market_ticker=market_ticker,
                completed_run_count=len(items),
                debt_run_count=len(debt),
                retryable_debt_run_count=sum(item.retryable for item in debt),
                blocked_run_count=sum(
                    item.status is EvaluationCoverageStatus.BLOCKED for item in items
                ),
                no_accepted_outcome_run_count=sum(
                    item.status is EvaluationCoverageStatus.NO_ACCEPTED_OUTCOME
                    for item in items
                ),
                excluded_target_count=sum(item.excluded_target_count for item in items),
                reasons=_unique_reasons(
                    [reason for item in debt for reason in item.reasons]
                ),
                earliest_eligible_at=min(eligible) if eligible else None,
                first_attempted_at=(
                    min(attempted_first) if attempted_first else None
                ),
                last_attempted_at=max(attempted_last) if attempted_last else None,
            )
        )
    return tuple(summaries)


def _summarize_runs(
    runs: tuple[EvaluationRunCoverage, ...],
    markets: tuple[EvaluationMarketDebt, ...],
) -> EvaluationDebtSummary:
    return EvaluationDebtSummary(
        completed_run_count=len(runs),
        market_count=len(markets),
        debt_run_count=sum(run.is_debt for run in runs),
        debt_market_count=sum(market.debt_run_count > 0 for market in markets),
        retryable_debt_run_count=sum(run.is_debt and run.retryable for run in runs),
        blocked_run_count=sum(
            run.status is EvaluationCoverageStatus.BLOCKED for run in runs
        ),
        no_accepted_outcome_run_count=sum(
            run.status is EvaluationCoverageStatus.NO_ACCEPTED_OUTCOME for run in runs
        ),
        complete_run_count=sum(
            run.status is EvaluationCoverageStatus.COMPLETE for run in runs
        ),
        complete_with_exclusions_run_count=sum(
            run.status is EvaluationCoverageStatus.COMPLETE_WITH_EXCLUSIONS
            for run in runs
        ),
        scored_target_count=sum(run.scored_target_count for run in runs),
        excluded_target_count=sum(run.excluded_target_count for run in runs),
        missing_target_count=sum(len(run.missing_target_ids) for run in runs),
        missing_policy_evaluation_count=sum(
            len(run.missing_policy_decision_ids) for run in runs
        ),
        failed_scoring_run_count=sum(
            EvaluationDebtReason.FAILED_SCORING in run.reasons for run in runs
        ),
        interrupted_scoring_run_count=sum(
            EvaluationDebtReason.INTERRUPTED_SCORING in run.reasons for run in runs
        ),
    )


def _run_market(run: ForecastRunRow) -> str:
    if run.market_ticker is None:
        raise EvaluationDebtIntegrityError(
            f"completed run {run.id!r} has no market ticker"
        )
    return run.market_ticker


def _attempt_sort_key(attempt: _ScoringAttempt) -> tuple[datetime, str]:
    return attempt.started_at, attempt.operation_id


def _unique_reasons(
    reasons: list[EvaluationDebtReason],
) -> tuple[EvaluationDebtReason, ...]:
    return tuple(dict.fromkeys(reasons))


def _utc(value: datetime) -> datetime:
    try:
        return normalize_utc(value)
    except ValueError as exc:
        raise EvaluationDebtIntegrityError("debt timestamps must include a UTC offset") from exc
