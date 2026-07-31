from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from typing import cast

from sqlalchemy import and_, delete, exists, func, or_, select
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue, RecommendationAction, RunStatus, StageStatus
from oracle.evaluation.policy import (
    PRODUCTION_POLICY_ID,
    TRADE_CANDIDATE_POLICY_ID,
    PolicyDecision,
    PolicyDecisionEvaluation,
    PolicyDecisionSource,
    PolicyPerformanceSummary,
    evaluate_policy_decision,
    summarize_all_policies,
)
from oracle.evaluation.schemas import ForecastEvaluation, MarketOutcome
from oracle.evaluation.service import evaluate_probability
from oracle.evidence.schemas import EvidenceGraph, ResearchCoverage, ResearchTaskStatus
from oracle.forecasting.schemas import Critique, ForecastEstimate, GenerationMode
from oracle.llm.provider import LLMCallRecord
from oracle.market.ingestion import MarketIngestionResult
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    ForecastRunResult,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AgentRow,
    AgentRunRow,
    AggregationRow,
    ArtifactRow,
    CacheEntryRow,
    ConfigSnapshotRow,
    CritiqueRow,
    EvaluationRow,
    EvidenceClaimRow,
    EvidenceEdgeRow,
    ForecastRow,
    ForecastRunRow,
    LLMCallRow,
    MarketRevealRow,
    MarketRow,
    MarketSnapshotRow,
    OperationEventKind,
    OperationEventRow,
    OperationKind,
    OperationRow,
    OperationStatus,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
    RecommendationRow,
    ResearchQualityReportRow,
    ResearchTaskRow,
    RunStageRow,
    SourceFetchRow,
    SourceRow,
    ToolCallRow,
)
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    MarketReveal,
    Recommendation,
    RecommendationSide,
    ShadowPolicyResult,
    TradeCandidate,
)
from oracle.research.quality import ResearchQualityReport
from oracle.research.schemas import ResearchPlan
from oracle.tools.schemas import ToolExecutionResult


@dataclass(frozen=True, slots=True)
class RunOutcomeCandidate:
    run_id: str
    market_ticker: str


@dataclass(frozen=True, slots=True)
class OperationRecord:
    operation_id: str
    kind: OperationKind
    status: OperationStatus
    idempotency_key: str
    request: dict[str, JsonValue]
    result: dict[str, JsonValue] | None
    run_id: str | None
    current_stage: str | None
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    cancel_requested_at: datetime | None
    error_type: str | None
    error_message: str | None
    acknowledged_at: datetime | None
    retry_of_operation_id: str | None


@dataclass(frozen=True, slots=True)
class OperationEventRecord:
    operation_id: str
    sequence: int
    event_kind: OperationEventKind
    operation_status: OperationStatus | None
    stage_name: str | None
    stage_status: StageStatus | None
    payload: dict[str, JsonValue]
    created_at: datetime


@dataclass(frozen=True, slots=True)
class OperationLineageRecord:
    root_operation_id: str
    retry_of_operation_id: str | None
    retried_by_operation_id: str | None
    attempt: int


@dataclass(frozen=True, slots=True)
class OperationDetailRecord:
    operation: OperationRecord
    events: tuple[OperationEventRecord, ...]
    lineage: OperationLineageRecord


class OperationStateError(ValueError):
    pass


class OutcomeConflictError(ValueError):
    pass


class ConfigSnapshotRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save(self, payload: dict[str, JsonValue]) -> str:
        digest = build_config_hash(payload)
        if self._session.get(ConfigSnapshotRow, digest) is None:
            self._session.add(
                ConfigSnapshotRow(
                    hash=digest,
                    payload=_json_object(payload),
                    created_at=utc_now(),
                )
            )
        return digest


class OperationRepository:
    """Durable state for one local worker.

    Request, result, event, and error payloads are persisted verbatim. Callers must remove
    credentials and other sensitive values before passing them to this repository.
    """

    def __init__(self, session: Session) -> None:
        self._session = session

    def submit(
        self,
        *,
        operation_id: str,
        kind: OperationKind,
        idempotency_key: str,
        request: Mapping[str, JsonValue],
        run_id: str | None = None,
        created_at: datetime | None = None,
    ) -> OperationRecord:
        _require_nonempty("operation ID", operation_id)
        _require_nonempty("idempotency key", idempotency_key)
        request_payload = dict(request)
        request_hash = sha256_json(request_payload)
        existing = self._operation_for_idempotency_key(idempotency_key)
        if existing is not None:
            if (
                existing.kind != kind.value
                or existing.request_hash != request_hash
                or (run_id is not None and existing.run_id != run_id)
            ):
                raise OperationStateError(
                    f"idempotency key {idempotency_key!r} was already used for "
                    "a different operation"
                )
            return _operation_record(existing)
        if self._operation_for_id(operation_id) is not None:
            raise OperationStateError(f"operation {operation_id!r} already exists")
        if run_id is not None and self._session.get(ForecastRunRow, run_id) is None:
            raise OperationStateError(f"unknown forecast run: {run_id}")

        timestamp = created_at or utc_now()
        row = OperationRow(
            id=operation_id,
            kind=kind.value,
            status=OperationStatus.QUEUED.value,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            request_payload=_json_object(request_payload),
            result_payload=None,
            run_id=run_id,
            current_stage=None,
            created_at=timestamp,
            started_at=None,
            completed_at=None,
            cancel_requested_at=None,
            error_type=None,
            error_message=None,
            acknowledged_at=None,
            retry_of_operation_id=None,
        )
        self._session.add(row)
        self._session.flush()
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.QUEUED,
            created_at=timestamp,
        )
        return _operation_record(row)

    def retry_terminal(
        self,
        operation_id: str,
        *,
        new_operation_id: str,
        idempotency_key: str,
        created_at: datetime | None = None,
    ) -> OperationRecord:
        _require_nonempty("operation ID", new_operation_id)
        _require_nonempty("idempotency key", idempotency_key)
        source = self._require_operation(operation_id)
        if not OperationStatus(source.status).is_terminal:
            raise OperationStateError(
                f"operation {operation_id!r} must be terminal before it can be retried"
            )
        if idempotency_key == source.idempotency_key:
            raise OperationStateError("a retry requires a fresh idempotency key")

        existing = self._operation_for_idempotency_key(idempotency_key)
        if existing is not None:
            if existing.retry_of_operation_id != source.id:
                raise OperationStateError(
                    f"idempotency key {idempotency_key!r} was already used for "
                    "a different operation"
                )
            return _operation_record(existing)

        successor = self._retry_for_operation_id(source.id)
        if successor is not None:
            raise OperationStateError(
                f"operation {operation_id!r} was already retried as {successor.id!r}"
            )
        if self._operation_for_id(new_operation_id) is not None:
            raise OperationStateError(f"operation {new_operation_id!r} already exists")

        timestamp = created_at or utc_now()
        row = OperationRow(
            id=new_operation_id,
            kind=source.kind,
            status=OperationStatus.QUEUED.value,
            idempotency_key=idempotency_key,
            request_hash=source.request_hash,
            request_payload=_json_object(_json_diagnostics(source.request_payload)),
            result_payload=None,
            run_id=None,
            current_stage=None,
            created_at=timestamp,
            started_at=None,
            completed_at=None,
            cancel_requested_at=None,
            error_type=None,
            error_message=None,
            acknowledged_at=None,
            retry_of_operation_id=source.id,
        )
        self._session.add(row)
        self._session.flush()
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.QUEUED,
            payload={"retry_of_operation_id": source.id},
            created_at=timestamp,
        )
        self._append_event(
            source,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus(source.status),
            payload={
                "action": "retried",
                "retried_by_operation_id": row.id,
            },
            created_at=timestamp,
        )
        return _operation_record(row)

    def get(self, operation_id: str) -> OperationRecord | None:
        row = self._operation_for_id(operation_id)
        return _operation_record(row) if row is not None else None

    def get_by_idempotency_key(self, idempotency_key: str) -> OperationRecord | None:
        row = self._operation_for_idempotency_key(idempotency_key)
        return _operation_record(row) if row is not None else None

    def get_detail(self, operation_id: str) -> OperationDetailRecord | None:
        row = self._operation_for_id(operation_id)
        if row is None:
            return None
        return OperationDetailRecord(
            operation=_operation_record(row),
            events=self.list_events(operation_id, limit=None),
            lineage=self._lineage_record(row),
        )

    def list_operations(
        self,
        *,
        statuses: tuple[OperationStatus, ...] | None = None,
        kinds: tuple[OperationKind, ...] | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[OperationRecord, ...]:
        _validate_page(limit=limit, offset=offset)
        statement = select(OperationRow)
        if statuses is not None:
            if not statuses:
                return ()
            statement = statement.where(
                OperationRow.status.in_(status.value for status in statuses)
            )
        if kinds is not None:
            if not kinds:
                return ()
            statement = statement.where(OperationRow.kind.in_(kind.value for kind in kinds))
        rows = self._session.scalars(
            statement.order_by(OperationRow.created_at.desc(), OperationRow.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return tuple(_operation_record(row) for row in rows)

    def list_active_operations(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[OperationRecord, ...]:
        return self.list_operations(
            statuses=(
                OperationStatus.QUEUED,
                OperationStatus.RUNNING,
                OperationStatus.CANCEL_REQUESTED,
            ),
            limit=limit,
            offset=offset,
        )

    def claim_next(self, *, started_at: datetime | None = None) -> OperationRecord | None:
        executing = self._session.scalar(
            select(OperationRow.id)
            .where(
                OperationRow.status.in_(
                    (
                        OperationStatus.RUNNING.value,
                        OperationStatus.CANCEL_REQUESTED.value,
                    )
                )
            )
            .limit(1)
        )
        if executing is not None:
            return None
        row = self._session.scalar(
            select(OperationRow)
            .where(OperationRow.status == OperationStatus.QUEUED.value)
            .order_by(OperationRow.created_at, OperationRow.id)
            .limit(1)
        )
        if row is None:
            return None
        timestamp = started_at or utc_now()
        row.status = OperationStatus.RUNNING.value
        row.started_at = timestamp
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.RUNNING,
            created_at=timestamp,
        )
        return _operation_record(row)

    def link_run(self, operation_id: str, run_id: str) -> OperationRecord:
        row = self._require_operation(operation_id)
        if self._session.get(ForecastRunRow, run_id) is None:
            raise OperationStateError(f"unknown forecast run: {run_id}")
        if row.run_id is not None and row.run_id != run_id:
            raise OperationStateError(
                f"operation {operation_id!r} is already linked to run {row.run_id!r}"
            )
        row.run_id = run_id
        self._session.flush()
        return _operation_record(row)

    def record_stage(
        self,
        operation_id: str,
        *,
        stage_name: str,
        status: StageStatus,
        payload: Mapping[str, JsonValue] | None = None,
        created_at: datetime | None = None,
    ) -> OperationEventRecord:
        _require_nonempty("stage name", stage_name)
        row = self._require_operation(operation_id)
        operation_status = OperationStatus(row.status)
        if operation_status not in {
            OperationStatus.RUNNING,
            OperationStatus.CANCEL_REQUESTED,
        }:
            raise OperationStateError(
                f"operation {operation_id!r} cannot record a stage while {row.status}"
            )
        row.current_stage = stage_name
        return self._append_event(
            row,
            event_kind=OperationEventKind.STAGE,
            operation_status=operation_status,
            stage_name=stage_name,
            stage_status=status,
            payload=payload,
            created_at=created_at or utc_now(),
        )

    def request_cancellation(
        self,
        operation_id: str,
        *,
        requested_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        status = OperationStatus(row.status)
        if status.is_terminal or status is OperationStatus.CANCEL_REQUESTED:
            return _operation_record(row)

        timestamp = requested_at or utc_now()
        row.cancel_requested_at = timestamp
        if status is OperationStatus.QUEUED:
            row.status = OperationStatus.CANCELLED.value
            row.completed_at = timestamp
            next_status = OperationStatus.CANCELLED
        elif status is OperationStatus.RUNNING:
            row.status = OperationStatus.CANCEL_REQUESTED.value
            next_status = OperationStatus.CANCEL_REQUESTED
        else:
            raise OperationStateError(
                f"operation {operation_id!r} cannot request cancellation while {row.status}"
            )
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=next_status,
            created_at=timestamp,
        )
        return _operation_record(row)

    def acknowledge_terminal(
        self,
        operation_id: str,
        *,
        acknowledged_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        if not OperationStatus(row.status).is_terminal:
            raise OperationStateError(
                f"operation {operation_id!r} must be terminal before acknowledgement"
            )
        if row.acknowledged_at is None:
            timestamp = acknowledged_at or utc_now()
            row.acknowledged_at = timestamp
            self._append_event(
                row,
                event_kind=OperationEventKind.STATUS,
                operation_status=OperationStatus(row.status),
                payload={"action": "acknowledged"},
                created_at=timestamp,
            )
        return _operation_record(row)

    def mark_succeeded(
        self,
        operation_id: str,
        *,
        result: Mapping[str, JsonValue] | None = None,
        completed_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_status(operation_id, {OperationStatus.RUNNING})
        timestamp = completed_at or utc_now()
        row.status = OperationStatus.SUCCEEDED.value
        row.result_payload = _json_object(dict(result)) if result is not None else None
        row.completed_at = timestamp
        row.error_type = None
        row.error_message = None
        self._require_completed_linked_run(row)
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.SUCCEEDED,
            created_at=timestamp,
        )
        return _operation_record(row)

    def mark_failed(
        self,
        operation_id: str,
        *,
        error_type: str,
        error_message: str,
        failed_at: datetime | None = None,
    ) -> OperationRecord:
        _require_nonempty("error type", error_type)
        _require_nonempty("error message", error_message)
        row = self._require_status(
            operation_id,
            {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED},
        )
        timestamp = failed_at or utc_now()
        row.status = OperationStatus.FAILED.value
        row.completed_at = timestamp
        row.error_type = error_type
        row.error_message = error_message
        self._fail_linked_run(
            row,
            failed_at=timestamp,
            error_type=error_type,
            error_message=error_message,
        )
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.FAILED,
            payload={"error_type": error_type, "error_message": error_message},
            created_at=timestamp,
        )
        return _operation_record(row)

    def mark_cancelled(
        self,
        operation_id: str,
        *,
        cancelled_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        if OperationStatus(row.status) is OperationStatus.CANCELLED:
            return _operation_record(row)
        row = self._require_status(
            operation_id,
            {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED},
        )
        timestamp = cancelled_at or utc_now()
        row.status = OperationStatus.CANCELLED.value
        row.completed_at = timestamp
        self._fail_linked_run(
            row,
            failed_at=timestamp,
            error_type="CancelledError",
            error_message="Forecast execution was cancelled before completion.",
        )
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.CANCELLED,
            created_at=timestamp,
        )
        return _operation_record(row)

    def reconcile_interrupted(
        self,
        *,
        interrupted_at: datetime | None = None,
    ) -> tuple[OperationRecord, ...]:
        timestamp = interrupted_at or utc_now()
        rows = self._session.scalars(
            select(OperationRow)
            .where(
                OperationRow.status.in_(
                    (
                        OperationStatus.QUEUED.value,
                        OperationStatus.RUNNING.value,
                        OperationStatus.CANCEL_REQUESTED.value,
                    )
                )
            )
            .order_by(OperationRow.created_at, OperationRow.id)
        ).all()
        reconciled: list[OperationRecord] = []
        for row in rows:
            row.status = OperationStatus.INTERRUPTED.value
            row.completed_at = timestamp
            row.error_type = "ProcessInterrupted"
            row.error_message = "The local Oracle process stopped before this work completed."
            self._append_event(
                row,
                event_kind=OperationEventKind.STATUS,
                operation_status=OperationStatus.INTERRUPTED,
                payload={
                    "error_type": row.error_type,
                    "error_message": row.error_message,
                },
                created_at=timestamp,
            )
            self._fail_linked_run(
                row,
                failed_at=timestamp,
                error_type="ProcessInterrupted",
                error_message=row.error_message,
            )
            reconciled.append(_operation_record(row))
        return tuple(reconciled)

    def list_events(
        self,
        operation_id: str,
        *,
        after_sequence: int = 0,
        limit: int | None = 500,
    ) -> tuple[OperationEventRecord, ...]:
        if after_sequence < 0:
            raise ValueError("after_sequence must be nonnegative")
        if limit is not None and limit <= 0:
            raise ValueError("limit must be positive")
        if self._operation_for_id(operation_id) is None:
            raise OperationStateError(f"unknown operation: {operation_id}")
        statement = (
            select(OperationEventRow)
            .where(
                OperationEventRow.operation_id == operation_id,
                OperationEventRow.sequence > after_sequence,
            )
            .order_by(OperationEventRow.sequence)
        )
        if limit is not None:
            statement = statement.limit(limit)
        rows = self._session.scalars(statement)
        return tuple(_operation_event_record(row) for row in rows)

    def _operation_for_id(self, operation_id: str) -> OperationRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OperationRow) and row.id == operation_id
            ),
            None,
        )
        return pending or self._session.get(OperationRow, operation_id)

    def _operation_for_idempotency_key(self, key: str) -> OperationRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OperationRow) and row.idempotency_key == key
            ),
            None,
        )
        if pending is not None:
            return pending
        return self._session.scalar(
            select(OperationRow).where(OperationRow.idempotency_key == key)
        )

    def _retry_for_operation_id(self, operation_id: str) -> OperationRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OperationRow)
                and row.retry_of_operation_id == operation_id
            ),
            None,
        )
        if pending is not None:
            return pending
        return self._session.scalar(
            select(OperationRow).where(
                OperationRow.retry_of_operation_id == operation_id
            )
        )

    def _lineage_record(self, operation: OperationRow) -> OperationLineageRecord:
        root = operation
        attempt = 1
        visited = {root.id}
        while root.retry_of_operation_id is not None:
            parent = self._operation_for_id(root.retry_of_operation_id)
            if parent is None:
                raise OperationStateError(
                    f"operation {root.id!r} has missing retry parent "
                    f"{root.retry_of_operation_id!r}"
                )
            if parent.id in visited:
                raise OperationStateError("operation retry lineage contains a cycle")
            visited.add(parent.id)
            root = parent
            attempt += 1
        successor = self._retry_for_operation_id(operation.id)
        return OperationLineageRecord(
            root_operation_id=root.id,
            retry_of_operation_id=operation.retry_of_operation_id,
            retried_by_operation_id=successor.id if successor is not None else None,
            attempt=attempt,
        )

    def _require_operation(self, operation_id: str) -> OperationRow:
        row = self._operation_for_id(operation_id)
        if row is None:
            raise OperationStateError(f"unknown operation: {operation_id}")
        return row

    def _require_status(
        self,
        operation_id: str,
        expected: set[OperationStatus],
    ) -> OperationRow:
        row = self._require_operation(operation_id)
        if OperationStatus(row.status) not in expected:
            allowed = ", ".join(sorted(status.value for status in expected))
            raise OperationStateError(
                f"operation {operation_id!r} is {row.status}; expected {allowed}"
            )
        return row

    def _append_event(
        self,
        operation: OperationRow,
        *,
        event_kind: OperationEventKind,
        operation_status: OperationStatus | None,
        created_at: datetime,
        stage_name: str | None = None,
        stage_status: StageStatus | None = None,
        payload: Mapping[str, JsonValue] | None = None,
    ) -> OperationEventRecord:
        latest = self._session.scalar(
            select(func.max(OperationEventRow.sequence)).where(
                OperationEventRow.operation_id == operation.id
            )
        )
        row = OperationEventRow(
            operation_id=operation.id,
            sequence=int(latest or 0) + 1,
            event_kind=event_kind.value,
            operation_status=(
                operation_status.value if operation_status is not None else None
            ),
            stage_name=stage_name,
            stage_status=stage_status.value if stage_status is not None else None,
            payload=_json_object(dict(payload or {})),
            created_at=created_at,
        )
        self._session.add(row)
        self._session.flush()
        return _operation_event_record(row)

    def _require_completed_linked_run(self, operation: OperationRow) -> None:
        if operation.run_id is None:
            return
        run = self._session.get(ForecastRunRow, operation.run_id)
        if run is None or run.status != RunStatus.COMPLETED.value:
            status = "missing" if run is None else run.status
            raise OperationStateError(
                f"operation {operation.id!r} cannot succeed while linked run "
                f"{operation.run_id!r} is {status}"
            )

    def _fail_linked_run(
        self,
        operation: OperationRow,
        *,
        failed_at: datetime,
        error_type: str,
        error_message: str,
    ) -> None:
        if operation.run_id is None:
            return
        run = self._session.get(ForecastRunRow, operation.run_id)
        if run is None or run.status != RunStatus.RUNNING.value:
            return
        run.status = RunStatus.FAILED.value
        run.completed_at = failed_at
        run.error_type = error_type
        run.error_message = error_message


class ForecastRunRepository:
    def __init__(self, session: Session, blob_store: BlobStore | None = None) -> None:
        self._session = session
        self._blob_store = blob_store
        self._saved_agent_ids: set[str] = set()
        self._saved_source_ids: set[str] = set()

    def save_result(
        self,
        *,
        run_id: str,
        config_hash: str,
        result: ForecastRunResult,
    ) -> None:
        now = utc_now()
        created_at, completed_at = _run_timestamps(result, fallback=now)
        question = result.question
        run = self._run_for_id(run_id)
        if run is None:
            self.start_run(
                run_id=run_id,
                requested_market=question.market_ticker,
                config_hash=config_hash,
                started_at=created_at,
                execution_mode=result.execution_mode,
            )
            run = self._require_running_run(run_id)
        elif run.status != RunStatus.RUNNING.value:
            raise ValueError(
                f"forecast run {run_id!r} is already {run.status}; run traces are immutable"
            )
        elif run.config_hash != config_hash:
            raise ValueError(f"forecast run {run_id!r} cannot change config hash")
        elif run.execution_mode != result.execution_mode.value:
            raise ValueError(f"forecast run {run_id!r} cannot change execution mode")

        run.status = RunStatus.COMPLETED.value
        run.completed_at = completed_at
        run.error_type = None
        run.error_message = None
        self._session.flush()
        self.save_llm_calls(run_id=run_id, calls=result.llm_calls)
        self.save_stage_events(
            run_id=run_id,
            events=result.stage_events,
            output_hashes=_stage_output_hashes(result),
        )
        self._save_checkpoint(run_id, _checkpoint_from_result(result))

    def start_run(
        self,
        *,
        run_id: str,
        requested_market: str,
        config_hash: str,
        started_at: datetime,
        execution_mode: RunExecutionMode = RunExecutionMode.UNSPECIFIED,
    ) -> None:
        self._ensure_new_run(run_id)
        self._session.add(
            ForecastRunRow(
                id=run_id,
                requested_market=requested_market,
                market_ticker=None,
                status=RunStatus.RUNNING.value,
                execution_mode=execution_mode.value,
                config_hash=config_hash,
                created_at=started_at,
                completed_at=None,
                error_type=None,
                error_message=None,
            )
        )
        self._session.flush()

    def mark_failed(
        self,
        *,
        run_id: str,
        failed_at: datetime,
        error_type: str,
        error_message: str,
        stage_events: tuple[StageTelemetryEvent, ...] = (),
        llm_calls: tuple[LLMCallRecord, ...] = (),
        checkpoint: ForecastRunCheckpoint | None = None,
    ) -> None:
        run = self._require_running_run(run_id)
        run.status = RunStatus.FAILED.value
        run.completed_at = failed_at
        run.error_type = error_type
        run.error_message = error_message
        self.save_llm_calls(run_id=run_id, calls=llm_calls)
        self.save_stage_events(
            run_id=run_id,
            events=stage_events,
            output_hashes=(
                _checkpoint_output_hashes(checkpoint) if checkpoint is not None else None
            ),
        )
        if checkpoint is not None:
            if run.execution_mode != checkpoint.execution_mode.value:
                raise ValueError(f"forecast run {run_id!r} cannot change execution mode")
            self._save_checkpoint(run_id, checkpoint)

    def save_stage_events(
        self,
        *,
        run_id: str,
        events: tuple[StageTelemetryEvent, ...],
        output_hashes: Mapping[str, str] | None = None,
    ) -> None:
        if self._run_for_id(run_id) is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        hashes = output_hashes or {}
        saved_names: set[str] = set()
        for event in events:
            if event.status == "started":
                continue
            if event.stage_name in saved_names or self._stage_exists(run_id, event.stage_name):
                raise ValueError(f"duplicate terminal stage event {event.stage_name!r}")
            saved_names.add(event.stage_name)
            self._session.add(
                RunStageRow(
                    run_id=run_id,
                    name=event.stage_name,
                    status=event.status,
                    input_hash=None,
                    output_hash=(
                        hashes.get(event.stage_name)
                        if event.status == StageStatus.COMPLETED.value
                        else None
                    ),
                    retry_count=0,
                    started_at=event.started_at,
                    completed_at=event.completed_at,
                    duration_ms=event.duration_ms,
                    error_type=event.error_type,
                    error_message=event.error_message,
                )
            )

    def save_llm_calls(self, *, run_id: str, calls: tuple[LLMCallRecord, ...]) -> None:
        if self._run_for_id(run_id) is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        sequences: set[int] = set()
        for call in calls:
            if call.sequence in sequences or self._llm_call_exists(run_id, call.sequence):
                raise ValueError(f"duplicate LLM call sequence {call.sequence} for run {run_id!r}")
            sequences.add(call.sequence)
            self._session.add(
                LLMCallRow(
                    run_id=run_id,
                    sequence=call.sequence,
                    prompt_name=call.prompt_name,
                    prompt_version=call.prompt_version,
                    provider=call.provider,
                    model=call.model,
                    input_hash=call.input_hash,
                    output_hash=call.output_hash,
                    latency_ms=call.latency_ms,
                    input_tokens=call.token_input,
                    output_tokens=call.token_output,
                    retry_count=call.retry_count,
                    status=call.status,
                    error_type=call.error_type,
                    error_message=call.error_message,
                    raw_artifact_hash=call.raw_artifact_hash,
                    metadata_json=_json_object(call.metadata),
                )
            )
        if calls:
            self._session.flush()

    def _ensure_new_run(self, run_id: str) -> None:
        if self._run_for_id(run_id) is not None:
            raise ValueError(f"forecast run {run_id!r} already exists; run traces are immutable")

    def _run_for_id(self, run_id: str) -> ForecastRunRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, ForecastRunRow) and row.id == run_id
            ),
            None,
        )
        return pending or self._session.get(ForecastRunRow, run_id)

    def _require_running_run(self, run_id: str) -> ForecastRunRow:
        run = self._run_for_id(run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        if run.status != RunStatus.RUNNING.value:
            raise ValueError(
                f"forecast run {run_id!r} is already {run.status}; run traces are immutable"
            )
        return run

    def _stage_exists(self, run_id: str, stage_name: str) -> bool:
        pending = any(
            isinstance(row, RunStageRow) and row.run_id == run_id and row.name == stage_name
            for row in self._session.new
        )
        if pending:
            return True
        return (
            self._session.scalar(
                select(RunStageRow.id).where(
                    RunStageRow.run_id == run_id,
                    RunStageRow.name == stage_name,
                )
            )
            is not None
        )

    def _llm_call_exists(self, run_id: str, sequence: int) -> bool:
        pending = any(
            isinstance(row, LLMCallRow) and row.run_id == run_id and row.sequence == sequence
            for row in self._session.new
        )
        return pending or self._session.get(LLMCallRow, (run_id, sequence)) is not None

    def _save_checkpoint(
        self,
        run_id: str,
        checkpoint: ForecastRunCheckpoint,
    ) -> None:
        question = checkpoint.question
        if question is not None:
            _save_market_row(
                self._session,
                ticker=question.market_ticker,
                event_ticker=question.event_ticker,
                title=question.title,
                rules=question.resolution_criteria,
                settlement_sources=question.settlement_sources,
                category=question.category,
                close_time=question.close_time,
                expected_expiration_time=question.expected_expiration_time,
            )
            run = self._run_for_id(run_id)
            if run is None:
                raise ValueError(f"unknown forecast run: {run_id}")
            run.market_ticker = question.market_ticker
            self._session.flush()

        if checkpoint.research_plan is not None:
            coverage = (
                checkpoint.evidence.research_coverage
                if checkpoint.evidence is not None
                else None
            )
            self._save_research_plan(run_id, checkpoint.research_plan, coverage)
        if checkpoint.evidence is not None:
            self._save_evidence(run_id, checkpoint.evidence)
        if checkpoint.research_quality is not None:
            self._save_research_quality_report(run_id, checkpoint.research_quality)
        self._save_tool_results(run_id, checkpoint.tool_results)
        if checkpoint.blind_forecasts is not None:
            self._save_forecasts(run_id, checkpoint.blind_forecasts)
        if checkpoint.critiques is not None:
            self._save_critiques(run_id, checkpoint.critiques)
        if checkpoint.blind_revisions is not None:
            self._save_forecasts(run_id, checkpoint.blind_revisions)
        if checkpoint.raw_aggregation is not None:
            self._save_aggregation(run_id, checkpoint.raw_aggregation)
        if checkpoint.market_reveal is not None:
            self._save_market_reveal(
                run_id,
                checkpoint.market_reveal,
                purpose="forecast",
            )
        if checkpoint.decision_market_reveal is not None:
            self._save_market_reveal(
                run_id,
                checkpoint.decision_market_reveal,
                purpose="decision",
            )
        if checkpoint.market_aware_revisions is not None:
            self._save_forecasts(run_id, checkpoint.market_aware_revisions)
        if checkpoint.final_aggregation is not None:
            self._save_aggregation(run_id, checkpoint.final_aggregation)
        if checkpoint.recommendation is not None:
            if question is None:
                raise ValueError("a checkpoint recommendation requires a compiled question")
            reveal = checkpoint.decision_market_reveal or checkpoint.market_reveal
            if reveal is None:
                raise ValueError("a checkpoint recommendation requires a market reveal")
            self._save_recommendation(
                run_id,
                checkpoint.recommendation,
                market_ticker=question.market_ticker,
                domain=question.category,
                decided_at=reveal.revealed_at,
            )

    def _save_research_plan(
        self,
        run_id: str,
        plan: ResearchPlan,
        coverage: ResearchCoverage | None,
    ) -> None:
        coverage_by_task = (
            {task.task_id: task for task in coverage.tasks} if coverage is not None else {}
        )
        plan_task_ids = {task.task_id for task in plan.tasks}
        if coverage is not None and set(coverage_by_task) != plan_task_ids:
            raise ValueError("research coverage task IDs must match the research plan")
        for task in plan.tasks:
            observed = coverage_by_task.get(task.task_id)
            self._session.add(
                ResearchTaskRow(
                    run_id=run_id,
                    id=task.task_id,
                    question=task.question,
                    tool_policy={
                        "priority": task.priority.value,
                        "tool_domains": list(task.tool_domains),
                        "freshness_required": task.freshness_required,
                        "dedup_key": task.dedup_key,
                    },
                    status=observed.status.value if observed is not None else task.status.value,
                    coverage_json=(
                        _json_object(observed.model_dump(mode="json"))
                        if observed is not None
                        else None
                    ),
                    result_artifact_hash=None,
                )
            )

    def _save_evidence(self, run_id: str, graph: EvidenceGraph) -> None:
        for source in graph.sources:
            self._save_source(
                source_id=source.source_id,
                canonical_uri=source.uri,
                publisher=source.publisher,
                title=source.title,
                credibility_prior=source.credibility,
            )
        self._session.flush()
        for fetch in graph.fetches:
            self._save_artifact_if_available(fetch.raw_artifact_hash, "application/json")
            self._session.add(
                SourceFetchRow(
                    run_id=run_id,
                    id=fetch.fetch_id,
                    source_id=fetch.source_id,
                    fetched_at=fetch.fetched_at,
                    published_at=fetch.published_at,
                    content_hash=fetch.content_hash,
                    raw_artifact_hash=fetch.raw_artifact_hash,
                    metadata_json=_json_object(fetch.metadata),
                )
            )
        self._session.flush()
        for claim in graph.claims:
            self._session.add(
                EvidenceClaimRow(
                    id=claim.claim_id,
                    run_id=run_id,
                    source_id=claim.source_id,
                    fetch_id=claim.fetch_id,
                    text=claim.text,
                    supporting_excerpt=claim.supporting_excerpt,
                    excerpt_verified=int(claim.excerpt_verified),
                    provenance_issue=(
                        claim.provenance_issue.value
                        if claim.provenance_issue is not None
                        else None
                    ),
                    stance=claim.stance.value,
                    confidence=claim.confidence,
                    credibility=claim.credibility,
                    recency=claim.recency,
                    importance=claim.importance,
                    extracted_at=claim.extracted_at,
                )
            )
        self._session.flush()
        for edge in graph.edges:
            self._session.add(
                EvidenceEdgeRow(
                    run_id=run_id,
                    source_claim_id=edge.source_claim_id,
                    target_claim_id=edge.target_claim_id,
                    edge_type=edge.edge_type.value,
                    confidence=edge.confidence,
                )
            )

    def _save_research_quality_report(
        self,
        run_id: str,
        report: ResearchQualityReport,
    ) -> None:
        pending = any(
            isinstance(row, ResearchQualityReportRow) and row.run_id == run_id
            for row in self._session.new
        )
        if pending or self._session.get(ResearchQualityReportRow, run_id) is not None:
            raise ValueError(f"research quality report already exists for run {run_id!r}")
        self._session.add(
            ResearchQualityReportRow(
                run_id=run_id,
                version=report.version,
                status=report.status.value,
                issues_json=[
                    _json_object(issue.model_dump(mode="json")) for issue in report.issues
                ],
                metrics_json=_json_object(report.metrics.model_dump(mode="json")),
                generated_at=report.generated_at,
            )
        )

    def _save_tool_results(
        self,
        run_id: str,
        results: tuple[ToolExecutionResult, ...],
    ) -> None:
        if not results:
            return
        for result in results:
            output_payload = result.payload.model_dump(mode="json")
            output_hash = sha256_json(_json_value(output_payload))
            self._session.add(
                ToolCallRow(
                    id=_tool_call_id(run_id, result),
                    run_id=run_id,
                    tool_id=result.request.tool_id,
                    phase=result.request.phase.value,
                    input_hash=sha256_json(_json_value(result.request.model_dump(mode="json"))),
                    output_hash=output_hash,
                    error=result.error,
                    latency_ms=result.latency_ms,
                )
            )
            if result.artifact_hash is None:
                continue
            self._save_artifact_if_available(result.artifact_hash, "application/json")
            self._session.merge(
                CacheEntryRow(
                    key=result.cache_key,
                    namespace=result.request.tool_id,
                    visibility_phase=result.visibility.value,
                    artifact_hash=result.artifact_hash,
                    created_at=result.cache_created_at or utc_now(),
                    expires_at=result.cache_expires_at,
                )
            )

    def _save_forecasts(self, run_id: str, forecasts: tuple[ForecastEstimate, ...]) -> None:
        for forecast in forecasts:
            self._save_agent(
                agent_id=forecast.agent_id,
                name=forecast.agent_name
                or forecast.agent_id.replace("_", " ").title(),
                role=forecast.role.value,
                version=forecast.agent_spec_hash or "unknown",
            )
        self._session.flush()
        for forecast in forecasts:
            agent_run_id = f"agent-run:{forecast.forecast_id}"
            payload = forecast.model_dump(mode="json")
            linked_call = self._linked_forecast_call(run_id, forecast)
            self._session.add(
                AgentRunRow(
                    run_id=run_id,
                    id=agent_run_id,
                    agent_id=forecast.agent_id,
                    phase=forecast.phase.value,
                    generation_mode=forecast.generation_mode.value,
                    llm_call_sequence=forecast.llm_call_sequence,
                    agent_spec_hash=forecast.agent_spec_hash,
                    input_hash=(
                        linked_call.input_hash
                        if linked_call is not None
                        else sha256_json(_json_value(forecast.evidence_ids))
                    ),
                    output_hash=sha256_json(_json_value(payload)),
                    model=(
                        linked_call.model
                        if linked_call is not None
                        else "deterministic"
                        if forecast.generation_mode is GenerationMode.DETERMINISTIC
                        else None
                    ),
                    latency_ms=(
                        linked_call.latency_ms if linked_call is not None else None
                    ),
                )
            )
        self._session.flush()
        for forecast in forecasts:
            agent_run_id = f"agent-run:{forecast.forecast_id}"
            payload = forecast.model_dump(mode="json")
            self._session.add(
                ForecastRow(
                    run_id=run_id,
                    id=forecast.forecast_id,
                    agent_run_id=agent_run_id,
                    phase=forecast.phase.value,
                    probability=forecast.probability,
                    interval_lower=forecast.interval_lower,
                    interval_upper=forecast.interval_upper,
                    confidence=forecast.confidence,
                    payload=_json_object(payload),
                    locked=int(forecast.locked),
                )
            )
        self._session.flush()

    def _save_critiques(self, run_id: str, critiques: tuple[Critique, ...]) -> None:
        for critique in critiques:
            linked_call = self._linked_critique_call(run_id, critique)
            self._save_agent(
                agent_id=critique.critic_agent_id,
                name=critique.critic_agent_id.replace("_", " ").title(),
                role="critic",
                version=(
                    sha256_json(
                        {
                            "prompt_name": linked_call.prompt_name,
                            "prompt_version": linked_call.prompt_version,
                        }
                    )
                    if linked_call is not None
                    else "unknown"
                ),
            )
        self._session.flush()
        for critique in critiques:
            self._linked_critique_call(run_id, critique)
            self._session.add(
                CritiqueRow(
                    run_id=run_id,
                    id=critique.critique_id,
                    critic_agent_id=critique.critic_agent_id,
                    target_forecast_id=critique.target_forecast_id,
                    generation_mode=critique.generation_mode.value,
                    llm_call_sequence=critique.llm_call_sequence,
                    payload=_json_object(critique.model_dump(mode="json")),
                )
            )

    def _save_agent(
        self,
        *,
        agent_id: str,
        name: str,
        role: str,
        version: str,
    ) -> None:
        if agent_id in self._saved_agent_ids:
            return
        self._saved_agent_ids.add(agent_id)
        if self._session.get(AgentRow, agent_id) is not None:
            return
        self._session.add(
            AgentRow(
                id=agent_id,
                name=name,
                role=role,
                version=version,
            )
        )

    def _linked_forecast_call(
        self,
        run_id: str,
        forecast: ForecastEstimate,
    ) -> LLMCallRow | None:
        if forecast.llm_call_sequence is None:
            return None
        if forecast.generation_mode is not GenerationMode.LLM:
            raise ValueError("only LLM forecasts may reference an LLM call")
        call = self._session.get(LLMCallRow, (run_id, forecast.llm_call_sequence))
        if call is None:
            raise ValueError(
                f"forecast {forecast.forecast_id!r} references an unknown LLM call"
            )
        metadata = call.metadata_json
        if (
            call.status != "completed"
            or metadata.get("agent_id") != forecast.agent_id
            or metadata.get("phase") != forecast.phase.value
        ):
            raise ValueError(
                f"forecast {forecast.forecast_id!r} LLM call provenance does not match"
            )
        return call

    def _linked_critique_call(
        self,
        run_id: str,
        critique: Critique,
    ) -> LLMCallRow | None:
        if critique.llm_call_sequence is None:
            return None
        if critique.generation_mode not in {GenerationMode.LLM, GenerationMode.FALLBACK}:
            raise ValueError("only LLM or fallback critiques may reference an LLM call")
        call = self._session.get(LLMCallRow, (run_id, critique.llm_call_sequence))
        if call is None:
            raise ValueError(
                f"critique {critique.critique_id!r} references an unknown LLM call"
            )
        expected_status = (
            "failed" if critique.generation_mode is GenerationMode.FALLBACK else "completed"
        )
        metadata = call.metadata_json
        if (
            call.status != expected_status
            or metadata.get("critic_agent_id") != critique.critic_agent_id
            or metadata.get("target_forecast_id") != critique.target_forecast_id
        ):
            raise ValueError(
                f"critique {critique.critique_id!r} LLM call provenance does not match"
            )
        return call

    def _save_source(
        self,
        *,
        source_id: str,
        canonical_uri: str,
        publisher: str | None,
        title: str | None,
        credibility_prior: float,
    ) -> None:
        if source_id in self._saved_source_ids:
            return
        self._saved_source_ids.add(source_id)
        existing = self._session.get(SourceRow, source_id)
        if existing is not None:
            if existing.canonical_uri != canonical_uri:
                raise ValueError(
                    f"source {source_id!r} changed canonical URI from "
                    f"{existing.canonical_uri!r} to {canonical_uri!r}"
                )
            return
        self._session.add(
            SourceRow(
                id=source_id,
                canonical_uri=canonical_uri,
                publisher=publisher,
                title=title,
                credibility_prior=credibility_prior,
            )
        )

    def _save_artifact_if_available(self, digest: str, content_type: str) -> None:
        if self._blob_store is None:
            return
        if self._session.get(ArtifactRow, digest) is not None:
            return
        self._session.add(
            ArtifactRow(
                sha256=digest,
                content_type=content_type,
                byte_count=self._blob_store.byte_count(digest),
                created_at=utc_now(),
            )
        )

    def _save_aggregation(self, run_id: str, aggregation: AggregationResult) -> None:
        self._session.add(
            AggregationRow(
                run_id=run_id,
                phase=aggregation.phase.value,
                method=aggregation.method,
                probability=aggregation.probability,
                interval_lower=aggregation.interval_lower,
                interval_upper=aggregation.interval_upper,
                weights=aggregation.weights,
                diagnostics=_json_object(aggregation.diagnostics),
            )
        )

    def _save_market_reveal(
        self,
        run_id: str,
        reveal: MarketReveal,
        *,
        purpose: str,
    ) -> None:
        self._session.add(
            MarketRevealRow(
                run_id=run_id,
                purpose=purpose,
                revealed_at=reveal.revealed_at,
                yes_bid=reveal.yes_bid,
                yes_ask=reveal.yes_ask,
                no_bid=reveal.no_bid,
                no_ask=reveal.no_ask,
                depth=reveal.depth,
                spread=reveal.spread,
                payload=_json_object(reveal.model_dump(mode="json")),
            )
        )

    def _save_recommendation(
        self,
        run_id: str,
        recommendation: Recommendation,
        *,
        market_ticker: str,
        domain: str | None,
        decided_at: datetime,
    ) -> None:
        self._session.add(
            RecommendationRow(
                run_id=run_id,
                action=recommendation.action.value,
                executable_price=recommendation.executable_price,
                expected_edge=recommendation.expected_edge,
                conservative_edge=recommendation.conservative_edge,
                diagnostics=_json_object(recommendation.diagnostics),
            )
        )
        for decision in _policy_decisions_from_recommendation(
            run_id=run_id,
            market_ticker=market_ticker,
            domain=domain,
            decided_at=decided_at,
            recommendation=recommendation,
        ):
            self._session.add(_policy_decision_row(decision))


class MarketSnapshotRepository:
    def __init__(self, session: Session, blob_store: BlobStore) -> None:
        self._session = session
        self._blob_store = blob_store

    def save_ingestion(self, result: MarketIngestionResult) -> None:
        self._save_market(result.market)
        self._save_artifact(result.raw_market_hash, "application/json")
        if result.raw_orderbook_hash is not None:
            self._save_artifact(result.raw_orderbook_hash, "application/json")
        self._session.add(
            MarketSnapshotRow(
                market_ticker=result.market.ticker,
                fetched_at=result.fetched_at,
                visibility_phase=result.visibility.value,
                raw_artifact_hash=result.raw_market_hash,
                price_fields=_price_fields(result.market.price_snapshot),
                orderbook_artifact_hash=result.raw_orderbook_hash,
            )
        )

    def _save_market(self, market: KalshiMarket) -> None:
        _save_market_row(
            self._session,
            ticker=market.ticker,
            event_ticker=market.event_ticker,
            title=market.title,
            rules=_market_rules(market),
            settlement_sources=market.settlement_sources,
            category=market.category,
            close_time=market.close_time,
            expected_expiration_time=market.expected_expiration_time,
        )

    def _save_artifact(self, digest: str, content_type: str) -> None:
        self._session.merge(
            ArtifactRow(
                sha256=digest,
                content_type=content_type,
                byte_count=self._blob_store.byte_count(digest),
                created_at=utc_now(),
            )
        )
        self._session.flush()


class EvaluationRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save_outcome(self, outcome: MarketOutcome) -> None:
        existing = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OutcomeRow) and row.market_ticker == outcome.market_ticker
            ),
            None,
        ) or self._session.get(OutcomeRow, outcome.market_ticker)
        if existing is not None:
            if bool(existing.outcome) != outcome.outcome:
                raise OutcomeConflictError(
                    f"market {outcome.market_ticker!r} already has outcome "
                    f"{bool(existing.outcome)}; refusing conflicting outcome {outcome.outcome}"
                )
            return
        self._session.add(
            OutcomeRow(
                market_ticker=outcome.market_ticker,
                resolved_at=outcome.resolved_at,
                outcome=int(outcome.outcome),
                settlement_payload=_json_object(outcome.settlement_payload),
            )
        )

    def list_completed_runs(self, *, limit: int = 100) -> tuple[RunOutcomeCandidate, ...]:
        if limit <= 0:
            raise ValueError("limit must be positive")
        rows = self._session.execute(
            select(ForecastRunRow.id, ForecastRunRow.market_ticker)
            .where(ForecastRunRow.status == RunStatus.COMPLETED.value)
            .order_by(ForecastRunRow.created_at)
            .limit(limit)
        ).tuples()
        return tuple(
            RunOutcomeCandidate(run_id=run_id, market_ticker=market_ticker)
            for run_id, market_ticker in rows
            if market_ticker is not None
        )

    def evaluate_run(self, run_id: str) -> tuple[ForecastEvaluation, ...]:
        self._session.flush()
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        market_ticker = run.market_ticker
        if market_ticker is None:
            raise ValueError(f"forecast run {run_id} has no resolved market")
        outcome_row = self._session.get(OutcomeRow, market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {market_ticker}")
        outcome = MarketOutcome(
            market_ticker=outcome_row.market_ticker,
            resolved_at=outcome_row.resolved_at,
            outcome=bool(outcome_row.outcome),
            settlement_payload=_json_value(outcome_row.settlement_payload),
        )
        aggregation_rows = tuple(
            self._session.scalars(select(AggregationRow).where(AggregationRow.run_id == run_id))
        )
        evaluations = tuple(
            evaluate_probability(
                run_id=run_id,
                market_ticker=market_ticker,
                phase=aggregation.phase,
                probability=aggregation.probability,
                outcome=outcome,
            )
            for aggregation in aggregation_rows
        )
        self._replace_evaluations(run_id, evaluations)
        self._replace_policy_evaluations(
            run_id,
            tuple(
                evaluate_policy_decision(
                    decision,
                    outcome=outcome.outcome,
                    resolved_at=outcome.resolved_at,
                )
                for decision in self.list_policy_decisions(run_id=run_id)
            ),
        )
        return evaluations

    def evaluate_policy_decisions(self, run_id: str) -> tuple[PolicyDecisionEvaluation, ...]:
        self._session.flush()
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        market_ticker = run.market_ticker
        if market_ticker is None:
            raise ValueError(f"forecast run {run_id} has no resolved market")
        outcome_row = self._session.get(OutcomeRow, market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {market_ticker}")
        outcome = MarketOutcome(
            market_ticker=outcome_row.market_ticker,
            resolved_at=outcome_row.resolved_at,
            outcome=bool(outcome_row.outcome),
            settlement_payload=_json_value(outcome_row.settlement_payload),
        )
        evaluations = tuple(
            evaluate_policy_decision(
                decision,
                outcome=outcome.outcome,
                resolved_at=outcome.resolved_at,
            )
            for decision in self.list_policy_decisions(run_id=run_id)
        )
        self._replace_policy_evaluations(run_id, evaluations)
        return evaluations

    def list_policy_decisions(
        self,
        *,
        run_id: str | None = None,
        limit: int | None = None,
    ) -> tuple[PolicyDecision, ...]:
        self._session.flush()
        statement = select(PolicyDecisionRow).order_by(PolicyDecisionRow.decided_at)
        if run_id is not None:
            statement = statement.where(PolicyDecisionRow.run_id == run_id)
        if limit is not None:
            if limit <= 0:
                raise ValueError("limit must be positive")
            statement = statement.limit(limit)
        return tuple(_policy_decision_from_row(row) for row in self._session.scalars(statement))

    def list_policy_evaluations(
        self,
        *,
        run_id: str | None = None,
        limit: int | None = None,
    ) -> tuple[PolicyDecisionEvaluation, ...]:
        self._session.flush()
        statement = select(PolicyEvaluationRow).order_by(PolicyEvaluationRow.decided_at)
        if run_id is not None:
            statement = statement.where(PolicyEvaluationRow.run_id == run_id)
        if limit is not None:
            if limit <= 0:
                raise ValueError("limit must be positive")
            statement = statement.limit(limit)
        return tuple(_policy_evaluation_from_row(row) for row in self._session.scalars(statement))

    def summarize_policy_performance(self) -> tuple[PolicyPerformanceSummary, ...]:
        return summarize_all_policies(
            self.list_policy_decisions(),
            self.list_policy_evaluations(),
        )

    def _replace_evaluations(
        self,
        run_id: str,
        evaluations: tuple[ForecastEvaluation, ...],
    ) -> None:
        self._session.flush()
        self._session.execute(delete(EvaluationRow).where(EvaluationRow.run_id == run_id))
        for evaluation in evaluations:
            self._session.add(
                EvaluationRow(
                    run_id=evaluation.run_id,
                    phase=evaluation.phase,
                    brier_score=evaluation.brier_score,
                    log_loss=evaluation.log_loss,
                    calibration_bucket=evaluation.calibration_bucket,
                    payload=_json_object(evaluation.model_dump(mode="json")),
                )
            )

    def _replace_policy_evaluations(
        self,
        run_id: str,
        evaluations: tuple[PolicyDecisionEvaluation, ...],
    ) -> None:
        self._session.flush()
        self._session.execute(
            delete(PolicyEvaluationRow).where(PolicyEvaluationRow.run_id == run_id)
        )
        for evaluation in evaluations:
            self._session.add(_policy_evaluation_row(evaluation))


class InspectionRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def list_runs(
        self,
        *,
        limit: int = 50,
        offset: int = 0,
        query: str | None = None,
        statuses: tuple[RunStatus, ...] | None = None,
        outcome_available: bool | None = None,
        attention_only: bool = False,
    ) -> tuple[dict[str, JsonValue], ...]:
        _validate_page(limit=limit, offset=offset)
        statement = select(ForecastRunRow).outerjoin(
            MarketRow,
            MarketRow.ticker == ForecastRunRow.market_ticker,
        )
        conditions = _run_listing_conditions(
            query=query,
            statuses=statuses,
            outcome_available=outcome_available,
            attention_only=attention_only,
        )
        if conditions is None:
            return ()
        statement = statement.where(*conditions)
        rows = self._session.scalars(
            statement.order_by(
                ForecastRunRow.created_at.desc(),
                ForecastRunRow.id.desc(),
            )
            .limit(limit)
            .offset(offset)
        )
        return tuple(self._run_summary_payload(run) for run in rows)

    def count_runs(
        self,
        *,
        query: str | None = None,
        statuses: tuple[RunStatus, ...] | None = None,
        outcome_available: bool | None = None,
        attention_only: bool = False,
    ) -> int:
        conditions = _run_listing_conditions(
            query=query,
            statuses=statuses,
            outcome_available=outcome_available,
            attention_only=attention_only,
        )
        if conditions is None:
            return 0
        count = self._session.scalar(
            select(func.count(ForecastRunRow.id))
            .select_from(ForecastRunRow)
            .outerjoin(MarketRow, MarketRow.ticker == ForecastRunRow.market_ticker)
            .where(*conditions)
        )
        return int(count or 0)

    def list_market_runs(
        self,
        market_ticker: str,
        *,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[dict[str, JsonValue], ...]:
        _validate_page(limit=limit, offset=offset)
        rows = self._session.scalars(
            select(ForecastRunRow)
            .where(
                or_(
                    ForecastRunRow.market_ticker == market_ticker,
                    ForecastRunRow.requested_market == market_ticker,
                )
            )
            .order_by(ForecastRunRow.created_at.desc(), ForecastRunRow.id.desc())
            .limit(limit)
            .offset(offset)
        )
        return tuple(self._run_summary_payload(run) for run in rows)

    def market_exists(self, market_ticker: str) -> bool:
        if self._session.get(MarketRow, market_ticker) is not None:
            return True
        run_id = self._session.scalar(
            select(ForecastRunRow.id)
            .where(
                or_(
                    ForecastRunRow.market_ticker == market_ticker,
                    ForecastRunRow.requested_market == market_ticker,
                )
            )
            .limit(1)
        )
        return run_id is not None

    def get_run_detail(self, run_id: str) -> dict[str, JsonValue] | None:
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            return None
        market = (
            self._session.get(MarketRow, run.market_ticker)
            if run.market_ticker is not None
            else None
        )
        config_snapshot = self._session.get(ConfigSnapshotRow, run.config_hash)
        recommendation = self._session.scalar(
            select(RecommendationRow)
            .where(RecommendationRow.run_id == run_id)
            .order_by(RecommendationRow.id.desc())
        )
        research_quality = self._session.get(ResearchQualityReportRow, run_id)
        market_reveals = self._session.scalars(
            select(MarketRevealRow)
            .where(MarketRevealRow.run_id == run_id)
            .order_by(MarketRevealRow.revealed_at, MarketRevealRow.id)
        ).all()
        forecasts = self._session.scalars(
            select(ForecastRow)
            .where(ForecastRow.run_id == run_id)
            .order_by(ForecastRow.phase, ForecastRow.id)
        ).all()
        evidence = (
            self._session.execute(
                select(EvidenceClaimRow, SourceRow, SourceFetchRow)
                .join(SourceRow, SourceRow.id == EvidenceClaimRow.source_id)
                .outerjoin(
                    SourceFetchRow,
                    (SourceFetchRow.run_id == EvidenceClaimRow.run_id)
                    & (SourceFetchRow.id == EvidenceClaimRow.fetch_id),
                )
                .where(EvidenceClaimRow.run_id == run_id)
                .order_by(EvidenceClaimRow.extracted_at, EvidenceClaimRow.id)
            )
            .tuples()
            .all()
        )
        tool_calls = self._session.scalars(
            select(ToolCallRow)
            .where(ToolCallRow.run_id == run_id)
            .order_by(ToolCallRow.phase, ToolCallRow.tool_id, ToolCallRow.id)
        ).all()
        llm_calls = self._session.scalars(
            select(LLMCallRow).where(LLMCallRow.run_id == run_id).order_by(LLMCallRow.sequence)
        ).all()
        policy_decisions = self._session.scalars(
            select(PolicyDecisionRow)
            .where(PolicyDecisionRow.run_id == run_id)
            .order_by(
                PolicyDecisionRow.decided_at,
                PolicyDecisionRow.source,
                PolicyDecisionRow.policy_id,
                PolicyDecisionRow.id,
            )
        ).all()
        outcome = (
            self._session.get(OutcomeRow, run.market_ticker)
            if run.market_ticker is not None
            else None
        )
        research_tasks = self._session.scalars(
            select(ResearchTaskRow)
            .where(ResearchTaskRow.run_id == run_id)
            .order_by(ResearchTaskRow.id)
        ).all()
        research_task_count = len(research_tasks)
        research_failure_count = self._count(
            (ResearchTaskRow.run_id == run_id)
            & (ResearchTaskRow.status == ResearchTaskStatus.FAILED.value)
        )
        research_degraded_count = self._count(
            (ResearchTaskRow.run_id == run_id)
            & (ResearchTaskRow.status == ResearchTaskStatus.DEGRADED.value)
        )
        evaluations = self._session.scalars(
            select(EvaluationRow)
            .where(EvaluationRow.run_id == run_id)
            .order_by(EvaluationRow.phase, EvaluationRow.id)
        ).all()
        return {
            "id": run.id,
            "requested_market": run.requested_market,
            "market_ticker": run.market_ticker,
            "status": run.status,
            "execution_mode": run.execution_mode,
            "error_type": run.error_type,
            "error_message": run.error_message,
            "config_hash": run.config_hash,
            "config_snapshot": (
                _config_snapshot_row_payload(config_snapshot)
                if config_snapshot is not None
                else None
            ),
            "created_at": _iso_or_none(run.created_at),
            "completed_at": _iso_or_none(run.completed_at),
            "market": _market_row_payload(market),
            "stages": [
                _stage_row_payload(stage)
                for stage in self._session.scalars(
                    select(RunStageRow)
                    .where(RunStageRow.run_id == run_id)
                    .order_by(RunStageRow.started_at, RunStageRow.id)
                )
            ],
            "aggregations": [
                _aggregation_row_payload(aggregation)
                for aggregation in self._session.scalars(
                    select(AggregationRow)
                    .where(AggregationRow.run_id == run_id)
                    .order_by(AggregationRow.id)
                )
            ],
            "recommendation": (
                _recommendation_row_payload(recommendation) if recommendation is not None else None
            ),
            "research_quality": (
                _research_quality_row_payload(research_quality)
                if research_quality is not None
                else None
            ),
            "market_reveals": [_market_reveal_row_payload(row) for row in market_reveals],
            "forecasts": [_forecast_row_payload(row) for row in forecasts],
            "evidence_claims": [
                _evidence_claim_row_payload(claim, source, fetch)
                for claim, source, fetch in evidence
            ],
            "research_tasks": [
                _research_task_row_payload(task) for task in research_tasks
            ],
            "tool_calls": [_tool_call_row_payload(row) for row in tool_calls],
            "llm_calls": [_llm_call_row_payload(row) for row in llm_calls],
            "policy_decisions": [_policy_decision_row_payload(row) for row in policy_decisions],
            "outcome": _outcome_row_payload(outcome) if outcome is not None else None,
            "evaluations": [_evaluation_row_payload(row) for row in evaluations],
            "counts": {
                "research_tasks": research_task_count,
                "research_failures": research_failure_count,
                "research_degraded": research_degraded_count,
                "research_incomplete": self._count(
                    (ResearchTaskRow.run_id == run_id)
                    & (ResearchTaskRow.status != ResearchTaskStatus.COMPLETED.value)
                ),
                "forecasts": len(forecasts),
                "evidence_claims": len(evidence),
                "tool_calls": len(tool_calls),
                "tool_failures": sum(row.error is not None for row in tool_calls),
                "llm_calls": len(llm_calls),
                "llm_failures": sum(row.status == "failed" for row in llm_calls),
                "policy_decisions": len(policy_decisions),
                "evaluations": len(evaluations),
            },
        }

    def get_run_evaluations(self, run_id: str) -> tuple[dict[str, JsonValue], ...] | None:
        if self._session.get(ForecastRunRow, run_id) is None:
            return None
        rows = self._session.scalars(
            select(EvaluationRow)
            .where(EvaluationRow.run_id == run_id)
            .order_by(EvaluationRow.phase, EvaluationRow.id)
        )
        return tuple(_evaluation_row_payload(row) for row in rows)

    def get_market_outcome(self, market_ticker: str) -> dict[str, JsonValue] | None:
        outcome = self._session.get(OutcomeRow, market_ticker)
        if outcome is None:
            return None
        return _outcome_row_payload(outcome)

    def _count(self, criterion: ColumnElement[bool]) -> int:
        count = self._session.scalar(select(func.count()).where(criterion))
        return int(count or 0)

    def _run_summary_payload(self, run: ForecastRunRow) -> dict[str, JsonValue]:
        market = (
            self._session.get(MarketRow, run.market_ticker)
            if run.market_ticker is not None
            else None
        )
        final_aggregation = self._session.scalar(
            select(AggregationRow)
            .where(
                AggregationRow.run_id == run.id,
                AggregationRow.phase == ForecastPhase.MARKET_AWARE.value,
            )
            .order_by(AggregationRow.id.desc())
        )
        raw_aggregation = self._session.scalar(
            select(AggregationRow)
            .where(
                AggregationRow.run_id == run.id,
                AggregationRow.phase == ForecastPhase.BLIND_REVISION.value,
            )
            .order_by(AggregationRow.id.desc())
        )
        recommendation = self._session.scalar(
            select(RecommendationRow)
            .where(RecommendationRow.run_id == run.id)
            .order_by(RecommendationRow.id.desc())
        )
        research_quality = self._session.get(ResearchQualityReportRow, run.id)
        outcome = (
            self._session.get(OutcomeRow, run.market_ticker)
            if run.market_ticker is not None
            else None
        )
        research_task_count = self._count(ResearchTaskRow.run_id == run.id)
        evidence_claim_count = self._count(EvidenceClaimRow.run_id == run.id)
        tool_call_count = self._count(ToolCallRow.run_id == run.id)
        evaluation_count = self._count(EvaluationRow.run_id == run.id)
        return {
            "id": run.id,
            "requested_market": run.requested_market,
            "market_ticker": run.market_ticker,
            "title": market.title if market is not None else run.requested_market,
            "status": run.status,
            "execution_mode": run.execution_mode,
            "config_hash": run.config_hash,
            "error_type": run.error_type,
            "created_at": _iso_or_none(run.created_at),
            "completed_at": _iso_or_none(run.completed_at),
            "raw_blind_probability": (
                raw_aggregation.probability if raw_aggregation is not None else None
            ),
            "final_probability": (
                final_aggregation.probability if final_aggregation is not None else None
            ),
            "recommendation": recommendation.action if recommendation is not None else None,
            "recommendation_rejection_reason": (
                _recommendation_rejection_reason(recommendation)
                if recommendation is not None
                else None
            ),
            "research_quality_status": (
                research_quality.status if research_quality is not None else None
            ),
            "research_failure_count": self._count(
                (ResearchTaskRow.run_id == run.id)
                & (ResearchTaskRow.status == ResearchTaskStatus.FAILED.value)
            ),
            "research_degraded_count": self._count(
                (ResearchTaskRow.run_id == run.id)
                & (ResearchTaskRow.status == ResearchTaskStatus.DEGRADED.value)
            ),
            "research_incomplete_count": self._count(
                (ResearchTaskRow.run_id == run.id)
                & (ResearchTaskRow.status != ResearchTaskStatus.COMPLETED.value)
            ),
            "research_task_count": research_task_count,
            "evidence_claim_count": evidence_claim_count,
            "tool_call_count": tool_call_count,
            "tool_failure_count": self._count(
                (ToolCallRow.run_id == run.id) & ToolCallRow.error.is_not(None)
            ),
            "outcome_available": outcome is not None,
            "outcome": bool(outcome.outcome) if outcome is not None else None,
            "evaluation_available": evaluation_count > 0,
            "evaluation_count": evaluation_count,
        }


def build_run_id(market_ticker: str, payload: object) -> str:
    return sha256_json(
        {
            "market_ticker": market_ticker,
            "payload": _json_value(payload),
            "created_at": utc_now().isoformat(),
        }
    )[:32]


def build_config_hash(config: object) -> str:
    return sha256_json(_json_value(config))


def _run_timestamps(
    result: ForecastRunResult,
    *,
    fallback: datetime,
) -> tuple[datetime, datetime]:
    started_at = min(
        (event.started_at for event in result.stage_events),
        default=fallback,
    )
    completed_at = max(
        (event.completed_at for event in result.stage_events if event.completed_at is not None),
        default=fallback,
    )
    return started_at, completed_at


def _checkpoint_from_result(result: ForecastRunResult) -> ForecastRunCheckpoint:
    return ForecastRunCheckpoint(
        execution_mode=result.execution_mode,
        question=result.question,
        research_plan=result.research_plan,
        evidence=result.evidence,
        research_quality=result.research_quality,
        tool_results=result.tool_results,
        blind_forecasts=result.blind_forecasts,
        critiques=result.critiques,
        blind_revisions=result.blind_revisions,
        raw_aggregation=result.raw_aggregation,
        market_reveal=result.market_reveal,
        decision_market_reveal=result.decision_market_reveal,
        market_aware_revisions=result.market_aware_revisions,
        final_aggregation=result.final_aggregation,
        recommendation=result.recommendation,
    )


def _stage_output_hashes(result: ForecastRunResult) -> dict[str, str]:
    return _checkpoint_output_hashes(_checkpoint_from_result(result))


def _checkpoint_output_hashes(
    checkpoint: ForecastRunCheckpoint,
) -> dict[str, str]:
    outputs: dict[str, object] = {}
    if checkpoint.question is not None:
        outputs["question_compilation"] = checkpoint.question.model_dump(mode="json")
    if checkpoint.research_plan is not None:
        outputs["research_planning"] = checkpoint.research_plan.model_dump(mode="json")
    if checkpoint.evidence is not None:
        outputs["evidence_gathering"] = checkpoint.evidence.model_dump(mode="json")
    if checkpoint.research_quality is not None:
        outputs["research_quality_gate"] = checkpoint.research_quality.model_dump(mode="json")
    if checkpoint.blind_forecasts is not None:
        outputs["blind_forecasting"] = [
            forecast.model_dump(mode="json") for forecast in checkpoint.blind_forecasts
        ]
    if checkpoint.critiques is not None:
        outputs["peer_critique"] = [
            critique.model_dump(mode="json") for critique in checkpoint.critiques
        ]
    if checkpoint.blind_revisions is not None:
        outputs["blind_revision"] = [
            forecast.model_dump(mode="json") for forecast in checkpoint.blind_revisions
        ]
    if checkpoint.raw_aggregation is not None:
        outputs["raw_aggregation"] = checkpoint.raw_aggregation.model_dump(mode="json")
    if checkpoint.market_reveal is not None:
        outputs["market_reveal"] = checkpoint.market_reveal.model_dump(mode="json")
    if checkpoint.market_aware_revisions is not None:
        outputs["market_aware_revision"] = [
            forecast.model_dump(mode="json")
            for forecast in checkpoint.market_aware_revisions
        ]
    if checkpoint.final_aggregation is not None:
        outputs["final_aggregation"] = checkpoint.final_aggregation.model_dump(mode="json")
    if checkpoint.recommendation is not None:
        outputs["recommendation"] = checkpoint.recommendation.model_dump(mode="json")
    if checkpoint.decision_market_reveal is not None:
        outputs["recommendation_market_refresh"] = (
            checkpoint.decision_market_reveal.model_dump(mode="json")
        )
    return {name: sha256_json(_json_value(output)) for name, output in outputs.items()}


def _market_rules(market: KalshiMarket) -> str | None:
    parts = [part for part in (market.rules_primary, market.rules_secondary) if part]
    return "\n\n".join(parts) if parts else None


def _save_market_row(
    session: Session,
    *,
    ticker: str,
    event_ticker: str | None,
    title: str,
    rules: str | None,
    settlement_sources: tuple[str, ...],
    category: str | None,
    close_time: datetime | None,
    expected_expiration_time: datetime | None,
) -> None:
    session.merge(
        MarketRow(
            ticker=ticker,
            event_ticker=event_ticker,
            title=title,
            rules=rules,
            settlement_sources=list(settlement_sources),
            category=category,
            close_time=close_time,
            expected_expiration_time=expected_expiration_time,
        )
    )
    session.flush()


def _price_fields(snapshot: PriceSnapshot | None) -> dict[str, float | None]:
    if snapshot is None:
        return {}
    return {
        "yes_bid": snapshot.yes_bid,
        "yes_ask": snapshot.yes_ask,
        "no_bid": snapshot.no_bid,
        "no_ask": snapshot.no_ask,
        "last_price": snapshot.last_price,
        "volume": snapshot.volume,
        "open_interest": snapshot.open_interest,
        "liquidity": snapshot.liquidity,
    }


def _tool_call_id(run_id: str, result: ToolExecutionResult) -> str:
    digest = sha256_json(
        {
            "run_id": run_id,
            "request_id": result.request.request_id,
            "cache_key": result.cache_key,
        }
    )
    return f"toolcall_{digest[:24]}"


def _policy_decisions_from_recommendation(
    *,
    run_id: str,
    market_ticker: str,
    domain: str | None,
    decided_at: datetime,
    recommendation: Recommendation,
) -> tuple[PolicyDecision, ...]:
    diagnostics = recommendation.diagnostics
    audit = diagnostics.get("edge_audit")
    audit_payload = audit if isinstance(audit, dict) else {}
    primary_reason = _edge_audit_reason(audit_payload)
    production_side = _recommendation_side(recommendation.action, audit_payload)
    decisions = [
        PolicyDecision(
            decision_id=_policy_decision_id(
                run_id=run_id,
                source=PolicyDecisionSource.PRODUCTION,
                policy_id=PRODUCTION_POLICY_ID,
            ),
            run_id=run_id,
            market_ticker=market_ticker,
            policy_id=PRODUCTION_POLICY_ID,
            source=PolicyDecisionSource.PRODUCTION,
            action=recommendation.action,
            side=production_side,
            executable_price=recommendation.executable_price,
            fee_per_contract=_selected_fee_per_contract(
                audit_payload,
                side=production_side,
                action=recommendation.action,
            ),
            point_edge=recommendation.expected_edge,
            conservative_edge=recommendation.conservative_edge,
            primary_rejection_reason=primary_reason,
            domain=domain,
            decided_at=decided_at,
            diagnostics=_json_diagnostics(recommendation.model_dump(mode="json")),
        )
    ]
    decisions.extend(
        _shadow_policy_decision(
            run_id=run_id,
            market_ticker=market_ticker,
            domain=domain,
            decided_at=decided_at,
            fee_per_contract=_selected_fee_per_contract(
                audit_payload,
                side=policy.side,
                action=policy.action,
            ),
            policy=policy,
        )
        for policy in _shadow_policy_results(diagnostics)
    )
    candidate = _trade_candidate(diagnostics)
    if candidate is not None:
        decisions.append(
            PolicyDecision(
                decision_id=_policy_decision_id(
                    run_id=run_id,
                    source=PolicyDecisionSource.TRADE_CANDIDATE,
                    policy_id=TRADE_CANDIDATE_POLICY_ID,
                ),
                run_id=run_id,
                market_ticker=market_ticker,
                policy_id=TRADE_CANDIDATE_POLICY_ID,
                source=PolicyDecisionSource.TRADE_CANDIDATE,
                action=candidate.action,
                side=candidate.side,
                executable_price=candidate.executable_price,
                fee_per_contract=_selected_fee_per_contract(
                    audit_payload,
                    side=candidate.side,
                    action=candidate.action,
                ),
                point_edge=candidate.point_edge,
                conservative_edge=candidate.conservative_edge,
                primary_rejection_reason=primary_reason,
                domain=domain,
                decided_at=decided_at,
                diagnostics=_json_diagnostics(candidate.model_dump(mode="json")),
            )
        )
    return tuple(decisions)


def _shadow_policy_decision(
    *,
    run_id: str,
    market_ticker: str,
    domain: str | None,
    decided_at: datetime,
    fee_per_contract: float,
    policy: ShadowPolicyResult,
) -> PolicyDecision:
    return PolicyDecision(
        decision_id=_policy_decision_id(
            run_id=run_id,
            source=PolicyDecisionSource.SHADOW,
            policy_id=policy.policy_id.value,
        ),
        run_id=run_id,
        market_ticker=market_ticker,
        policy_id=policy.policy_id.value,
        source=PolicyDecisionSource.SHADOW,
        action=policy.action,
        side=policy.side,
        executable_price=policy.executable_price,
        fee_per_contract=fee_per_contract,
        point_edge=policy.expected_edge,
        conservative_edge=policy.conservative_edge,
        primary_rejection_reason=policy.primary_rejection_reason,
        domain=domain,
        decided_at=decided_at,
        diagnostics=_json_diagnostics(policy.model_dump(mode="json")),
    )


def _shadow_policy_results(
    diagnostics: dict[str, JsonValue],
) -> tuple[ShadowPolicyResult, ...]:
    raw = diagnostics.get("shadow_policies")
    if not isinstance(raw, list):
        return ()
    policies: list[ShadowPolicyResult] = []
    for item in raw:
        if isinstance(item, dict):
            policies.append(ShadowPolicyResult.model_validate(item))
    return tuple(policies)


def _trade_candidate(diagnostics: dict[str, JsonValue]) -> TradeCandidate | None:
    raw = diagnostics.get("trade_candidate")
    if not isinstance(raw, dict):
        return None
    return TradeCandidate.model_validate(raw)


def _edge_audit_reason(
    audit_payload: dict[str, JsonValue],
) -> EdgeAuditRejectionReason | None:
    raw = audit_payload.get("primary_rejection_reason")
    if not isinstance(raw, str):
        return None
    return EdgeAuditRejectionReason(raw)


def _recommendation_side(
    action: object,
    audit_payload: dict[str, JsonValue],
) -> RecommendationSide | None:
    if action == "BUY YES" or action is RecommendationAction.BUY_YES:
        return RecommendationSide.YES
    if action == "BUY NO" or action is RecommendationAction.BUY_NO:
        return RecommendationSide.NO
    raw = audit_payload.get("primary_blocked_side")
    if not isinstance(raw, str):
        return None
    return RecommendationSide(raw)


def _selected_fee_per_contract(
    audit_payload: dict[str, JsonValue],
    *,
    side: RecommendationSide | None,
    action: RecommendationAction,
) -> float:
    if side is None:
        if action is not RecommendationAction.NO_EDGE:
            raise ValueError("a buy policy decision is missing its selected side")
        return 0.0
    raw_side = audit_payload.get(side.value.lower())
    if not isinstance(raw_side, dict):
        if action is RecommendationAction.NO_EDGE:
            return 0.0
        raise ValueError(f"recommendation edge audit is missing the {side.value} side")
    raw_fee = raw_side.get("fee_per_contract")
    if raw_fee is None and action is RecommendationAction.NO_EDGE:
        return 0.0
    if isinstance(raw_fee, bool) or not isinstance(raw_fee, int | float):
        raise ValueError(f"recommendation edge audit has an invalid {side.value} fee")
    fee = float(raw_fee)
    if not isfinite(fee) or fee < 0.0:
        raise ValueError(f"recommendation edge audit has an invalid {side.value} fee")
    return fee


def _policy_decision_id(
    *,
    run_id: str,
    source: PolicyDecisionSource,
    policy_id: str,
) -> str:
    digest = sha256_json({"run_id": run_id, "source": source.value, "policy_id": policy_id})
    return f"policydec_{digest[:24]}"


def _policy_decision_row(decision: PolicyDecision) -> PolicyDecisionRow:
    return PolicyDecisionRow(
        id=decision.decision_id,
        run_id=decision.run_id,
        market_ticker=decision.market_ticker,
        policy_id=decision.policy_id,
        source=decision.source.value,
        action=decision.action.value,
        side=decision.side.value if decision.side is not None else None,
        executable_price=decision.executable_price,
        fee_per_contract=decision.fee_per_contract,
        point_edge=decision.point_edge,
        conservative_edge=decision.conservative_edge,
        primary_rejection_reason=(
            decision.primary_rejection_reason.value
            if decision.primary_rejection_reason is not None
            else None
        ),
        domain=decision.domain,
        decided_at=decision.decided_at,
        diagnostics=_json_object(decision.diagnostics),
    )


def _policy_decision_from_row(row: PolicyDecisionRow) -> PolicyDecision:
    return PolicyDecision(
        decision_id=row.id,
        run_id=row.run_id,
        market_ticker=row.market_ticker,
        policy_id=row.policy_id,
        source=PolicyDecisionSource(row.source),
        action=RecommendationAction(row.action),
        side=RecommendationSide(row.side) if row.side is not None else None,
        executable_price=row.executable_price,
        fee_per_contract=row.fee_per_contract,
        point_edge=row.point_edge,
        conservative_edge=row.conservative_edge,
        primary_rejection_reason=(
            EdgeAuditRejectionReason(row.primary_rejection_reason)
            if row.primary_rejection_reason is not None
            else None
        ),
        domain=row.domain,
        decided_at=row.decided_at,
        diagnostics=_json_diagnostics(row.diagnostics),
    )


def _policy_evaluation_row(evaluation: PolicyDecisionEvaluation) -> PolicyEvaluationRow:
    return PolicyEvaluationRow(
        decision_id=evaluation.decision_id,
        run_id=evaluation.run_id,
        market_ticker=evaluation.market_ticker,
        policy_id=evaluation.policy_id,
        source=evaluation.source.value,
        action=evaluation.action.value,
        side=evaluation.side.value if evaluation.side is not None else None,
        outcome=int(evaluation.outcome),
        resolved_at=evaluation.resolved_at,
        decided_at=evaluation.decided_at,
        executable_price=evaluation.executable_price,
        fee_per_contract=evaluation.fee_per_contract,
        point_edge=evaluation.point_edge,
        conservative_edge=evaluation.conservative_edge,
        primary_rejection_reason=(
            evaluation.primary_rejection_reason.value
            if evaluation.primary_rejection_reason is not None
            else None
        ),
        realized_return=evaluation.realized_return,
        hit=int(evaluation.hit) if evaluation.hit is not None else None,
    )


def _policy_evaluation_from_row(row: PolicyEvaluationRow) -> PolicyDecisionEvaluation:
    return PolicyDecisionEvaluation(
        decision_id=row.decision_id,
        run_id=row.run_id,
        market_ticker=row.market_ticker,
        policy_id=row.policy_id,
        source=PolicyDecisionSource(row.source),
        action=RecommendationAction(row.action),
        side=RecommendationSide(row.side) if row.side is not None else None,
        outcome=bool(row.outcome),
        resolved_at=row.resolved_at,
        decided_at=row.decided_at,
        executable_price=row.executable_price,
        fee_per_contract=row.fee_per_contract,
        point_edge=row.point_edge,
        conservative_edge=row.conservative_edge,
        primary_rejection_reason=(
            EdgeAuditRejectionReason(row.primary_rejection_reason)
            if row.primary_rejection_reason is not None
            else None
        ),
        realized_return=row.realized_return,
        hit=bool(row.hit) if row.hit is not None else None,
    )


def _operation_record(row: OperationRow) -> OperationRecord:
    return OperationRecord(
        operation_id=row.id,
        kind=OperationKind(row.kind),
        status=OperationStatus(row.status),
        idempotency_key=row.idempotency_key,
        request=_json_diagnostics(row.request_payload),
        result=(
            _json_diagnostics(row.result_payload)
            if row.result_payload is not None
            else None
        ),
        run_id=row.run_id,
        current_stage=row.current_stage,
        created_at=row.created_at,
        started_at=row.started_at,
        completed_at=row.completed_at,
        cancel_requested_at=row.cancel_requested_at,
        error_type=row.error_type,
        error_message=row.error_message,
        acknowledged_at=row.acknowledged_at,
        retry_of_operation_id=row.retry_of_operation_id,
    )


def _operation_event_record(row: OperationEventRow) -> OperationEventRecord:
    return OperationEventRecord(
        operation_id=row.operation_id,
        sequence=row.sequence,
        event_kind=OperationEventKind(row.event_kind),
        operation_status=(
            OperationStatus(row.operation_status)
            if row.operation_status is not None
            else None
        ),
        stage_name=row.stage_name,
        stage_status=StageStatus(row.stage_status) if row.stage_status is not None else None,
        payload=_json_diagnostics(row.payload),
        created_at=row.created_at,
    )


def _market_row_payload(market: MarketRow | None) -> dict[str, JsonValue] | None:
    if market is None:
        return None
    return {
        "ticker": market.ticker,
        "event_ticker": market.event_ticker,
        "title": market.title,
        "rules": market.rules,
        "settlement_sources": _json_value(market.settlement_sources),
        "category": market.category,
        "close_time": _iso_or_none(market.close_time),
        "expected_expiration_time": _iso_or_none(market.expected_expiration_time),
    }


def _stage_row_payload(row: RunStageRow) -> dict[str, JsonValue]:
    return {
        "name": row.name,
        "status": row.status,
        "input_hash": row.input_hash,
        "output_hash": row.output_hash,
        "retry_count": row.retry_count,
        "started_at": _iso_or_none(row.started_at),
        "completed_at": _iso_or_none(row.completed_at),
        "duration_ms": row.duration_ms,
        "error_type": row.error_type,
        "error_message": row.error_message,
    }


def _research_task_row_payload(row: ResearchTaskRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "question": row.question,
        "tool_policy": _json_value(row.tool_policy),
        "status": row.status,
        "coverage": _json_value(row.coverage_json),
        "result_artifact_hash": row.result_artifact_hash,
    }


def _aggregation_row_payload(row: AggregationRow) -> dict[str, JsonValue]:
    return {
        "phase": row.phase,
        "method": row.method,
        "probability": row.probability,
        "interval_lower": row.interval_lower,
        "interval_upper": row.interval_upper,
        "weights": _json_value(row.weights),
        "diagnostics": _json_value(row.diagnostics),
    }


def _market_reveal_row_payload(row: MarketRevealRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "purpose": row.purpose,
        "revealed_at": _iso_or_none(row.revealed_at),
        "yes_bid": row.yes_bid,
        "yes_ask": row.yes_ask,
        "no_bid": row.no_bid,
        "no_ask": row.no_ask,
        "depth": row.depth,
        "spread": row.spread,
        "payload": _json_value(row.payload),
    }


def _forecast_row_payload(row: ForecastRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "agent_run_id": row.agent_run_id,
        "phase": row.phase,
        "probability": row.probability,
        "interval_lower": row.interval_lower,
        "interval_upper": row.interval_upper,
        "confidence": row.confidence,
        "locked": bool(row.locked),
        "payload": _json_value(row.payload),
    }


def _evidence_claim_row_payload(
    claim: EvidenceClaimRow,
    source: SourceRow,
    fetch: SourceFetchRow | None,
) -> dict[str, JsonValue]:
    return {
        "id": claim.id,
        "source_id": claim.source_id,
        "fetch_id": claim.fetch_id,
        "text": claim.text,
        "supporting_excerpt": claim.supporting_excerpt,
        "excerpt_verified": bool(claim.excerpt_verified),
        "provenance_issue": claim.provenance_issue,
        "stance": claim.stance,
        "confidence": claim.confidence,
        "credibility": claim.credibility,
        "recency": claim.recency,
        "importance": claim.importance,
        "extracted_at": _iso_or_none(claim.extracted_at),
        "source": _source_row_payload(source),
        "fetch": _source_fetch_row_payload(fetch) if fetch is not None else None,
    }


def _research_quality_row_payload(
    row: ResearchQualityReportRow,
) -> dict[str, JsonValue]:
    return {
        "version": row.version,
        "status": row.status,
        "issues": _json_value(row.issues_json),
        "metrics": _json_value(row.metrics_json),
        "generated_at": _iso_or_none(row.generated_at),
    }


def _source_row_payload(row: SourceRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "canonical_uri": row.canonical_uri,
        "publisher": row.publisher,
        "title": row.title,
        "credibility_prior": row.credibility_prior,
    }


def _source_fetch_row_payload(row: SourceFetchRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "source_id": row.source_id,
        "fetched_at": _iso_or_none(row.fetched_at),
        "published_at": _iso_or_none(row.published_at),
        "content_hash": row.content_hash,
        "raw_artifact_hash": row.raw_artifact_hash,
        "metadata": _json_value(row.metadata_json),
    }


def _tool_call_row_payload(row: ToolCallRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "tool_id": row.tool_id,
        "phase": row.phase,
        "input_hash": row.input_hash,
        "output_hash": row.output_hash,
        "error": row.error,
        "latency_ms": row.latency_ms,
    }


def _llm_call_row_payload(row: LLMCallRow) -> dict[str, JsonValue]:
    return {
        "sequence": row.sequence,
        "prompt_name": row.prompt_name,
        "prompt_version": row.prompt_version,
        "provider": row.provider,
        "model": row.model,
        "input_hash": row.input_hash,
        "output_hash": row.output_hash,
        "latency_ms": row.latency_ms,
        "input_tokens": row.input_tokens,
        "output_tokens": row.output_tokens,
        "retry_count": row.retry_count,
        "status": row.status,
        "error_type": row.error_type,
        "error_message": row.error_message,
        "raw_artifact_hash": row.raw_artifact_hash,
        "metadata": _json_value(row.metadata_json),
    }


def _policy_decision_row_payload(row: PolicyDecisionRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "market_ticker": row.market_ticker,
        "policy_id": row.policy_id,
        "source": row.source,
        "action": row.action,
        "side": row.side,
        "executable_price": row.executable_price,
        "fee_per_contract": row.fee_per_contract,
        "point_edge": row.point_edge,
        "conservative_edge": row.conservative_edge,
        "primary_rejection_reason": row.primary_rejection_reason,
        "domain": row.domain,
        "decided_at": _iso_or_none(row.decided_at),
        "diagnostics": _json_value(row.diagnostics),
    }


def _recommendation_row_payload(row: RecommendationRow) -> dict[str, JsonValue]:
    return {
        "action": row.action,
        "executable_price": row.executable_price,
        "expected_edge": row.expected_edge,
        "conservative_edge": row.conservative_edge,
        "diagnostics": _json_value(row.diagnostics),
    }


def _recommendation_rejection_reason(row: RecommendationRow) -> str | None:
    audit = row.diagnostics.get("edge_audit")
    if not isinstance(audit, dict):
        return None
    reason = audit.get("primary_rejection_reason")
    return reason if isinstance(reason, str) else None


def _outcome_row_payload(row: OutcomeRow) -> dict[str, JsonValue]:
    return {
        "market_ticker": row.market_ticker,
        "resolved_at": _iso_or_none(row.resolved_at),
        "outcome": bool(row.outcome),
        "settlement_payload": _json_value(row.settlement_payload),
    }


def _evaluation_row_payload(row: EvaluationRow) -> dict[str, JsonValue]:
    return {
        "phase": row.phase,
        "brier_score": row.brier_score,
        "log_loss": row.log_loss,
        "calibration_bucket": row.calibration_bucket,
        "payload": _json_value(row.payload),
    }


def _config_snapshot_row_payload(row: ConfigSnapshotRow) -> dict[str, JsonValue]:
    return {
        "hash": row.hash,
        "payload": _json_value(row.payload),
        "created_at": _iso_or_none(row.created_at),
    }


def _iso_or_none(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _json_value(value: object) -> JsonValue:
    return cast(JsonValue, value)


def _json_object(value: object) -> dict[str, object]:
    return cast(dict[str, object], value)


def _json_diagnostics(value: object) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], value)


def _require_nonempty(label: str, value: str) -> None:
    if not value.strip():
        raise ValueError(f"{label} must not be empty")


def _validate_page(*, limit: int, offset: int) -> None:
    if limit <= 0:
        raise ValueError("limit must be positive")
    if offset < 0:
        raise ValueError("offset must be nonnegative")


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _run_listing_conditions(
    *,
    query: str | None,
    statuses: tuple[RunStatus, ...] | None,
    outcome_available: bool | None,
    attention_only: bool,
) -> tuple[ColumnElement[bool], ...] | None:
    conditions: list[ColumnElement[bool]] = []
    normalized_query = query.strip() if query is not None else ""
    if normalized_query:
        pattern = f"%{_escape_like(normalized_query)}%"
        conditions.append(
            or_(
                ForecastRunRow.id.ilike(pattern, escape="\\"),
                ForecastRunRow.requested_market.ilike(pattern, escape="\\"),
                ForecastRunRow.market_ticker.ilike(pattern, escape="\\"),
                MarketRow.title.ilike(pattern, escape="\\"),
            )
        )
    if statuses is not None:
        if not statuses:
            return None
        conditions.append(ForecastRunRow.status.in_(status.value for status in statuses))
    if outcome_available is not None:
        outcome_exists = exists().where(
            OutcomeRow.market_ticker == ForecastRunRow.market_ticker
        )
        conditions.append(outcome_exists if outcome_available else ~outcome_exists)
    if attention_only:
        incomplete_research = exists().where(
            ResearchTaskRow.run_id == ForecastRunRow.id,
            ResearchTaskRow.status != ResearchTaskStatus.COMPLETED.value,
        )
        failed_tool = exists().where(
            ToolCallRow.run_id == ForecastRunRow.id,
            ToolCallRow.error.is_not(None),
        )
        research_without_evidence = and_(
            exists().where(ResearchTaskRow.run_id == ForecastRunRow.id),
            ~exists().where(EvidenceClaimRow.run_id == ForecastRunRow.id),
        )
        missing_final = ~exists().where(
            AggregationRow.run_id == ForecastRunRow.id,
            AggregationRow.phase == ForecastPhase.MARKET_AWARE.value,
        )
        missing_recommendation = ~exists().where(
            RecommendationRow.run_id == ForecastRunRow.id
        )
        rejection_reason = RecommendationRow.diagnostics["edge_audit"][
            "primary_rejection_reason"
        ].as_string()
        unexplained_no_edge = exists().where(
            RecommendationRow.run_id == ForecastRunRow.id,
            RecommendationRow.action == RecommendationAction.NO_EDGE.value,
            or_(rejection_reason.is_(None), func.trim(rejection_reason) == ""),
        )
        conditions.append(
            or_(
                ForecastRunRow.status != RunStatus.COMPLETED.value,
                incomplete_research,
                failed_tool,
                and_(
                    ForecastRunRow.status == RunStatus.COMPLETED.value,
                    or_(
                        missing_final,
                        missing_recommendation,
                        research_without_evidence,
                        unexplained_no_edge,
                    ),
                ),
            )
        )
    return tuple(conditions)
