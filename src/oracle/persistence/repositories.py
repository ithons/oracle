from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from math import isfinite
from typing import cast

from sqlalchemy import and_, case, exists, func, or_, select
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import ColumnElement

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.time import normalize_utc, utc_iso_or_none, utc_now
from oracle.core.types import ForecastPhase, JsonValue, RecommendationAction, RunStatus, StageStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeEvidenceIntegrityError,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeProvider,
    canonical_outcome_observation,
)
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
from oracle.evaluation.schemas import (
    EVALUATOR_VERSION,
    ActualModelIdentity,
    EvaluationCohortIdentity,
    EvaluationExclusionReason,
    EvaluationExclusionV2,
    EvaluationRecordV2,
    EvaluationTargetKind,
    ForecastEvaluationV2,
    MarketOutcome,
    evaluation_target_id,
)
from oracle.evaluation.service import (
    actual_model_fingerprint,
    evaluate_target_v2,
    evaluation_cohort_id,
)
from oracle.evidence.schemas import EvidenceGraph, ResearchCoverage, ResearchTaskStatus
from oracle.forecasting.schemas import Critique, ForecastEstimate, GenerationMode
from oracle.forecasting.triage import TriageVerdict
from oracle.llm.provider import LLMCallRecord
from oracle.market.ingestion import MarketIngestionResult
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    ForecastRunResult,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.integrity import build_operation_event_hash
from oracle.persistence.models import (
    AgentRow,
    AgentRunRow,
    AggregationRow,
    ArtifactRow,
    CacheEntryRow,
    ConfigSnapshotRow,
    CritiqueRow,
    EvaluationRecordRow,
    EvidenceClaimRow,
    EvidenceEdgeRow,
    ForecastRow,
    ForecastRunRow,
    ForecastTriageRow,
    LLMCallRow,
    MarketRevealRow,
    MarketRow,
    MarketSnapshotRow,
    OperationEventKind,
    OperationEventRow,
    OperationKind,
    OperationRow,
    OperationStatus,
    OutcomeObservationRow,
    OutcomeRow,
    PolicyDecisionRow,
    PolicyEvaluationRow,
    ProviderAttemptRow,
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
from oracle.research.quality import ResearchQualityReport, ResearchQualityStatus
from oracle.research.schemas import ResearchPlan
from oracle.tools.schemas import ToolExecutionResult
from oracle.venue.kalshi.schemas import KalshiMarket, PriceSnapshot


@dataclass(frozen=True, slots=True)
class RunOutcomeCandidate:
    run_id: str
    market_ticker: str


@dataclass(frozen=True, slots=True)
class OutcomeSyncCandidate:
    market_ticker: str
    endpoint_tier: OutcomeEndpointTier
    last_attempted_at: datetime | None
    earliest_completed_at: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class OutcomeObservationInput:
    observation_id: str
    operation_id: str
    market_ticker: str
    payload_ticker: str | None
    provider: OutcomeProvider
    endpoint_tier: OutcomeEndpointTier
    attempted_at: datetime
    fetched_at: datetime | None
    http_status: int | None
    fetch_status: OutcomeFetchStatus
    provider_status: str | None
    observed_outcome: bool | None
    provider_resolved_at: datetime | None
    payload_artifact_hash: str | None
    disposition: OutcomeDisposition
    issue: OutcomeObservationIssue | None


@dataclass(frozen=True, slots=True)
class OutcomeObservationRecord:
    observation_id: str
    operation_id: str | None
    market_ticker: str
    payload_ticker: str | None
    provider: OutcomeProvider | None
    endpoint_tier: OutcomeEndpointTier | None
    attempted_at: datetime
    fetched_at: datetime | None
    http_status: int | None
    fetch_status: OutcomeFetchStatus | None
    provider_status: str | None
    observed_outcome: bool | None
    provider_resolved_at: datetime | None
    payload_artifact_hash: str | None
    disposition: OutcomeDisposition
    issue: OutcomeObservationIssue | None


@dataclass(frozen=True, slots=True)
class AcceptedOutcomeRecord:
    market_ticker: str
    outcome: bool
    resolved_at: datetime
    accepted_at: datetime
    accepted_observation_id: str


@dataclass(frozen=True, slots=True)
class OutcomeStatusRecord:
    market_ticker: str
    accepted: AcceptedOutcomeRecord | None
    latest_observation: OutcomeObservationRecord | None
    observation_count: int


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
    previous_hash: str | None
    event_hash: str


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


@dataclass(frozen=True, slots=True)
class _OperationProjection:
    kind: OperationKind
    idempotency_key: str
    request_hash: str
    result_hash: str | None
    status: OperationStatus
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
    retried_by_operation_id: str | None


class OperationStateError(ValueError):
    pass


_OPERATION_INTEGRITY_ERROR_TYPE = "OperationIntegrityError"
_OPERATION_INTEGRITY_ERROR_MESSAGE = (
    "Stored operation request failed its integrity check and was not executed."
)
_OPERATION_RESULT_INTEGRITY_ERROR_MESSAGE = (
    "Stored operation result failed its integrity check and was quarantined."
)
_OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE = (
    "Stored operation projection disagrees with its hash-chained event history."
)
_PROJECTION_SNAPSHOT_ACTION = "projection_snapshot"
_RUN_LINKED_ACTION = "run_linked"
_ACKNOWLEDGED_ACTION = "acknowledged"
_RETRIED_ACTION = "retried"
_INTEGRITY_QUARANTINE_ACTION = "integrity_quarantine"


class OutcomeConflictError(ValueError):
    pass


class OutcomeObservationRequiredError(RuntimeError):
    pass


class EvaluationProvenanceError(RuntimeError):
    pass


class EvaluationConflictError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class MarketEvaluationResult:
    market_ticker: str
    run_ids: tuple[str, ...]
    evaluations: tuple[EvaluationRecordV2, ...]
    policy_evaluations: tuple[PolicyDecisionEvaluation, ...]

    @property
    def run_count(self) -> int:
        return len(self.run_ids)

    @property
    def forecast_evaluation_count(self) -> int:
        return len(self.evaluations)

    @property
    def policy_evaluation_count(self) -> int:
        return len(self.policy_evaluations)


@dataclass(frozen=True, slots=True)
class RunEvaluationResult:
    run_id: str
    evaluations: tuple[EvaluationRecordV2, ...]
    policy_evaluations: tuple[PolicyDecisionEvaluation, ...]

    @property
    def forecast_evaluation_count(self) -> int:
        return len(self.evaluations)

    @property
    def policy_evaluation_count(self) -> int:
        return len(self.policy_evaluations)


@dataclass(frozen=True, slots=True)
class _EvaluationSource:
    source_type: str
    source_id: str | None
    source_stage_id: int | None
    derivation: dict[str, JsonValue]


@dataclass(frozen=True, slots=True)
class _EvaluationDerivation:
    source_payload: dict[str, JsonValue]
    source_hash: str
    derivation_payload: dict[str, JsonValue]
    derivation_hash: str


class ArtifactRepository:
    def __init__(self, session: Session, blob_store: BlobStore) -> None:
        self._session = session
        self._blob_store = blob_store

    def register_blob(
        self,
        digest: str,
        *,
        content_type: str,
        created_at: datetime,
    ) -> str:
        _require_sha256("artifact digest", digest)
        _require_nonempty("artifact content type", content_type)
        if len(content_type) > 128:
            raise ValueError("artifact content type must not exceed 128 characters")
        created_at_utc = _require_aware_utc("artifact created_at", created_at)
        byte_count = self._blob_store.byte_count(digest)
        existing = next(
            (
                row
                for row in self._session.new
                if isinstance(row, ArtifactRow) and row.sha256 == digest
            ),
            None,
        ) or self._session.get(ArtifactRow, digest)
        if existing is not None:
            if existing.content_type != content_type or existing.byte_count != byte_count:
                raise ValueError(
                    f"artifact {digest!r} is already registered with different metadata"
                )
            return digest
        self._session.add(
            ArtifactRow(
                sha256=digest,
                content_type=content_type,
                byte_count=byte_count,
                created_at=created_at_utc,
            )
        )
        self._session.flush()
        return digest


class ConfigSnapshotRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save(self, payload: dict[str, JsonValue]) -> str:
        digest = build_config_hash(payload)
        existing = self._session.get(ConfigSnapshotRow, digest)
        if existing is not None:
            stored_payload = _verified_config_snapshot_payload(existing)
            if stored_payload != payload:
                raise ValueError(f"config snapshot {digest!r} failed its stored integrity check")
        else:
            self._session.add(
                ConfigSnapshotRow(
                    hash=digest,
                    payload=_json_object(payload),
                    created_at=utc_now(),
                )
            )
        return digest

    def get(self, digest: str) -> dict[str, JsonValue] | None:
        row = self._session.get(ConfigSnapshotRow, digest)
        return _verified_config_snapshot_payload(row) if row is not None else None


_CLAIM_STATUSES = (
    OperationStatus.QUEUED,
    OperationStatus.RUNNING,
    OperationStatus.CANCEL_REQUESTED,
)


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
        existing = self._verified_operation_for_idempotency_key(idempotency_key)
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
            return self._record(existing)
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
            result_hash=None,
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
            payload=_operation_projection_snapshot_payload(row),
            created_at=timestamp,
        )
        return self._record(row)

    def retry_terminal(
        self,
        operation_id: str,
        *,
        new_operation_id: str,
        idempotency_key: str,
        request: Mapping[str, JsonValue] | None = None,
        created_at: datetime | None = None,
    ) -> OperationRecord:
        _require_nonempty("operation ID", new_operation_id)
        _require_nonempty("idempotency key", idempotency_key)
        source = self._require_operation(operation_id)
        integrity_issue = _operation_integrity_issue(source)
        if source.error_type == _OPERATION_INTEGRITY_ERROR_TYPE or integrity_issue is not None:
            raise OperationStateError(
                f"operation {operation_id!r} failed an integrity check and cannot be retried"
            )
        if not OperationStatus(source.status).is_terminal:
            raise OperationStateError(
                f"operation {operation_id!r} must be terminal before it can be retried"
            )
        if idempotency_key == source.idempotency_key:
            raise OperationStateError("a retry requires a fresh idempotency key")

        request_payload = (
            dict(request) if request is not None else _json_diagnostics(source.request_payload)
        )
        request_hash = sha256_json(request_payload)
        existing = self._verified_operation_for_idempotency_key(idempotency_key)
        if existing is not None:
            if existing.retry_of_operation_id != source.id or existing.request_hash != request_hash:
                raise OperationStateError(
                    f"idempotency key {idempotency_key!r} was already used for "
                    "a different operation"
                )
            return self._record(existing)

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
            request_hash=request_hash,
            request_payload=_json_object(request_payload),
            result_hash=None,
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
            payload=_operation_projection_snapshot_payload(row),
            created_at=timestamp,
        )
        self._append_event(
            source,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus(source.status),
            payload={
                "action": _RETRIED_ACTION,
                "retried_by_operation_id": row.id,
            },
            created_at=timestamp,
        )
        return self._record(row)

    def get(self, operation_id: str) -> OperationRecord | None:
        row = self._operation_for_id(operation_id)
        return self._record(row) if row is not None else None

    def get_by_idempotency_key(self, idempotency_key: str) -> OperationRecord | None:
        row = self._verified_operation_for_idempotency_key(idempotency_key)
        return self._record(row) if row is not None else None

    def get_detail(self, operation_id: str) -> OperationDetailRecord | None:
        row = self._operation_for_id(operation_id)
        if row is None:
            return None
        operation = self._record(row)
        events = self.list_events(operation_id, limit=None)
        return OperationDetailRecord(
            operation=operation,
            events=events,
            lineage=self._lineage_record(row),
        )

    def list_operations(
        self,
        *,
        statuses: tuple[OperationStatus, ...] | None = None,
        kinds: tuple[OperationKind, ...] | None = None,
        created_at_or_before: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[OperationRecord, ...]:
        _validate_page(limit=limit, offset=offset)
        snapshot = (
            _require_aware_utc("operation snapshot", created_at_or_before)
            if created_at_or_before is not None
            else None
        )
        status_filter = set(statuses) if statuses is not None else None
        kind_filter = set(kinds) if kinds is not None else None
        records = self._records_at(snapshot, statuses=statuses, kinds=kinds)
        selected = (
            record
            for record in records
            if (status_filter is None or record.status in status_filter)
            and (kind_filter is None or record.kind in kind_filter)
        )
        ordered = sorted(
            selected,
            key=lambda record: (record.created_at, record.operation_id),
            reverse=True,
        )
        return tuple(ordered[offset : offset + limit])

    def count_operations(
        self,
        *,
        statuses: tuple[OperationStatus, ...] | None = None,
        kinds: tuple[OperationKind, ...] | None = None,
        created_at_or_before: datetime | None = None,
    ) -> int:
        snapshot = (
            _require_aware_utc("operation snapshot", created_at_or_before)
            if created_at_or_before is not None
            else None
        )
        status_filter = set(statuses) if statuses is not None else None
        kind_filter = set(kinds) if kinds is not None else None
        records = self._records_at(snapshot, statuses=statuses, kinds=kinds)
        return sum(
            (status_filter is None or record.status in status_filter)
            and (kind_filter is None or record.kind in kind_filter)
            for record in records
        )

    def _records_at(
        self,
        snapshot: datetime | None,
        *,
        statuses: tuple[OperationStatus, ...] | None = None,
        kinds: tuple[OperationKind, ...] | None = None,
    ) -> tuple[OperationRecord, ...]:
        # Only candidate rows are hash-verified here; tampering with rows a query
        # cannot select is caught by the custody audit, not by every read.
        statement = select(OperationRow)
        if kinds is not None:
            statement = statement.where(OperationRow.kind.in_([kind.value for kind in kinds]))
        if snapshot is None and statuses is not None:
            statement = statement.where(
                OperationRow.status.in_([status.value for status in statuses])
            )
        rows = self._session.scalars(statement).all()
        records: list[OperationRecord] = []
        for row in rows:
            current = self._record(row)
            if snapshot is None:
                records.append(current)
                continue
            if current.created_at > snapshot:
                continue
            visible_events = tuple(
                event
                for event in self._event_rows(row.id)
                if _stored_utc(event.created_at) <= snapshot
            )
            if not visible_events:
                raise OperationStateError(
                    f"operation {row.id!r} has no event at its listing snapshot"
                )
            projection = _derive_operation_projection(row.id, visible_events)
            records.append(
                _operation_record_from_projection(
                    row,
                    projection,
                    current=current,
                )
            )
        return tuple(records)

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
        while True:
            rows = self._session.scalars(
                select(OperationRow).where(
                    OperationRow.status.in_([status.value for status in _CLAIM_STATUSES])
                )
            ).all()
            timestamp = started_at or utc_now()
            for candidate in rows:
                projection = self._projection(candidate)
                integrity_issue = self._integrity_issue(candidate, projection)
                if integrity_issue is not None:
                    self._quarantine_integrity_failure(
                        candidate,
                        projection=projection,
                        message=integrity_issue,
                        failed_at=timestamp,
                    )
            ordered = sorted(
                rows,
                key=lambda candidate: (_stored_utc(candidate.created_at), candidate.id),
            )
            if any(
                OperationStatus(candidate.status)
                in {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED}
                for candidate in ordered
            ):
                return None
            row = next(
                (
                    candidate
                    for candidate in ordered
                    if OperationStatus(candidate.status) is OperationStatus.QUEUED
                ),
                None,
            )
            if row is None:
                return None
            row.status = OperationStatus.RUNNING.value
            row.started_at = timestamp
            self._append_event(
                row,
                event_kind=OperationEventKind.STATUS,
                operation_status=OperationStatus.RUNNING,
                created_at=timestamp,
            )
            return self._record(row)

    def link_run(
        self,
        operation_id: str,
        run_id: str,
        *,
        linked_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        if self._session.get(ForecastRunRow, run_id) is None:
            raise OperationStateError(f"unknown forecast run: {run_id}")
        if row.run_id is not None and row.run_id != run_id:
            raise OperationStateError(
                f"operation {operation_id!r} is already linked to run {row.run_id!r}"
            )
        if row.run_id == run_id:
            return self._record(row)
        status = OperationStatus(row.status)
        if status not in {
            OperationStatus.RUNNING,
            OperationStatus.CANCEL_REQUESTED,
        }:
            raise OperationStateError(
                f"operation {operation_id!r} cannot link a run while {row.status}"
            )
        row.run_id = run_id
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=status,
            payload={"action": _RUN_LINKED_ACTION, "run_id": run_id},
            created_at=linked_at or utc_now(),
        )
        return self._record(row)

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
            return self._record(row)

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
            payload=(
                {"result_hash": row.result_hash}
                if next_status is OperationStatus.CANCELLED
                else None
            ),
            created_at=timestamp,
        )
        return self._record(row)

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
                payload={"action": _ACKNOWLEDGED_ACTION},
                created_at=timestamp,
            )
        return self._record(row)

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
        row.result_hash = (
            sha256_json(cast(dict[str, JsonValue], row.result_payload))
            if row.result_payload is not None
            else None
        )
        row.completed_at = timestamp
        row.error_type = None
        row.error_message = None
        self._require_completed_linked_run(row)
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.SUCCEEDED,
            payload={"result_hash": row.result_hash},
            created_at=timestamp,
        )
        return self._record(row)

    def mark_failed(
        self,
        operation_id: str,
        *,
        error_type: str,
        error_message: str,
        result: Mapping[str, JsonValue] | None = None,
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
        row.result_payload = _json_object(dict(result)) if result is not None else None
        row.result_hash = (
            sha256_json(cast(dict[str, JsonValue], row.result_payload))
            if row.result_payload is not None
            else None
        )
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
            payload={
                "error_type": error_type,
                "error_message": error_message,
                "result_hash": row.result_hash,
            },
            created_at=timestamp,
        )
        return self._record(row)

    def mark_cancelled(
        self,
        operation_id: str,
        *,
        result: Mapping[str, JsonValue] | None = None,
        cancelled_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        if OperationStatus(row.status) is OperationStatus.CANCELLED:
            return self._record(row)
        row = self._require_status(
            operation_id,
            {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED},
        )
        timestamp = cancelled_at or utc_now()
        row.status = OperationStatus.CANCELLED.value
        row.result_payload = _json_object(dict(result)) if result is not None else None
        row.result_hash = (
            sha256_json(cast(dict[str, JsonValue], row.result_payload))
            if row.result_payload is not None
            else None
        )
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
            payload={"result_hash": row.result_hash},
            created_at=timestamp,
        )
        return self._record(row)

    def mark_interrupted(
        self,
        operation_id: str,
        *,
        result: Mapping[str, JsonValue] | None = None,
        interrupted_at: datetime | None = None,
    ) -> OperationRecord:
        row = self._require_operation(operation_id)
        if OperationStatus(row.status) is OperationStatus.INTERRUPTED:
            if result is not None and row.result_payload != _json_object(dict(result)):
                raise OperationStateError(
                    f"operation {operation_id!r} already has a different interrupted result"
                )
            return self._record(row)
        row = self._require_status(
            operation_id,
            {
                OperationStatus.QUEUED,
                OperationStatus.RUNNING,
                OperationStatus.CANCEL_REQUESTED,
            },
        )
        return self._interrupt_operation(
            row,
            result=result,
            interrupted_at=interrupted_at or utc_now(),
        )

    def reconcile_interrupted(
        self,
        *,
        interrupted_at: datetime | None = None,
    ) -> tuple[OperationRecord, ...]:
        timestamp = interrupted_at or utc_now()
        rows = self._session.scalars(
            select(OperationRow).order_by(OperationRow.created_at, OperationRow.id)
        ).all()
        reconciled: list[OperationRecord] = []
        for row in rows:
            projection = self._projection(row)
            integrity_issue = self._integrity_issue(row, projection)
            if integrity_issue is not None:
                self._quarantine_integrity_failure(
                    row,
                    projection=projection,
                    message=integrity_issue,
                    failed_at=timestamp,
                )
                reconciled.append(self._record(row))
                continue
            if OperationStatus(row.status) not in {
                OperationStatus.QUEUED,
                OperationStatus.RUNNING,
                OperationStatus.CANCEL_REQUESTED,
            }:
                continue
            reconciled.append(
                self._interrupt_operation(
                    row,
                    result=None,
                    interrupted_at=timestamp,
                )
            )
        return tuple(reconciled)

    def _interrupt_operation(
        self,
        row: OperationRow,
        *,
        result: Mapping[str, JsonValue] | None,
        interrupted_at: datetime,
    ) -> OperationRecord:
        row.status = OperationStatus.INTERRUPTED.value
        row.result_payload = _json_object(dict(result)) if result is not None else None
        row.result_hash = (
            sha256_json(cast(dict[str, JsonValue], row.result_payload))
            if row.result_payload is not None
            else None
        )
        row.completed_at = interrupted_at
        row.error_type = "ProcessInterrupted"
        row.error_message = "The local Oracle process stopped before this work completed."
        self._append_event(
            row,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.INTERRUPTED,
            payload={
                "error_type": row.error_type,
                "error_message": row.error_message,
                "result_hash": row.result_hash,
            },
            created_at=interrupted_at,
        )
        self._fail_linked_run(
            row,
            failed_at=interrupted_at,
            error_type=row.error_type,
            error_message=row.error_message,
        )
        return self._record(row)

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
        rows = self._session.scalars(
            select(OperationEventRow)
            .where(OperationEventRow.operation_id == operation_id)
            .order_by(OperationEventRow.sequence)
        ).all()
        _verify_operation_event_chain(operation_id, rows)
        selected = [row for row in rows if row.sequence > after_sequence]
        if limit is not None:
            selected = selected[:limit]
        return tuple(_operation_event_record(row) for row in selected)

    def _event_rows(self, operation_id: str) -> tuple[OperationEventRow, ...]:
        rows = self._session.scalars(
            select(OperationEventRow)
            .where(OperationEventRow.operation_id == operation_id)
            .order_by(OperationEventRow.sequence)
        ).all()
        _verify_operation_event_chain(operation_id, rows)
        return tuple(rows)

    def _projection(self, row: OperationRow) -> _OperationProjection:
        return _derive_operation_projection(row.id, self._event_rows(row.id))

    def _integrity_issue(
        self,
        row: OperationRow,
        projection: _OperationProjection,
    ) -> str | None:
        issue = _operation_integrity_issue(row) or _operation_projection_issue(
            row,
            projection,
        )
        if issue is not None or _projection_is_integrity_quarantined(projection):
            return issue
        return self._retry_linkage_issue(row, projection)

    def _record(self, row: OperationRow) -> OperationRecord:
        projection = self._projection(row)
        projection_issue = _operation_projection_issue(
            row,
            projection,
        )
        if projection_issue is None and not _projection_is_integrity_quarantined(projection):
            projection_issue = self._retry_linkage_issue(row, projection)
        if projection_issue is not None:
            raise OperationStateError(
                f"operation {row.id!r} failed its stored integrity check: {projection_issue}"
            )
        return _operation_record(row)

    def _retry_linkage_issue(
        self,
        row: OperationRow,
        projection: _OperationProjection,
    ) -> str | None:
        if projection.retry_of_operation_id is not None:
            parent = self._operation_for_id(projection.retry_of_operation_id)
            if parent is None:
                return _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE
            parent_projection = self._projection(parent)
            if (
                _operation_projection_issue(parent, parent_projection) is not None
                or parent_projection.retried_by_operation_id != row.id
            ):
                return _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE
        if projection.retried_by_operation_id is not None:
            successor = self._operation_for_id(projection.retried_by_operation_id)
            if successor is None:
                return _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE
            successor_projection = self._projection(successor)
            if (
                _operation_projection_issue(successor, successor_projection) is not None
                or successor_projection.retry_of_operation_id != row.id
            ):
                return _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE
        return None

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

    def _verified_operation_for_idempotency_key(self, key: str) -> OperationRow | None:
        row = self._session.scalars(
            select(OperationRow).where(OperationRow.idempotency_key == key)
        ).one_or_none()
        if row is None:
            return None
        if self._record(row).idempotency_key != key:
            raise OperationStateError(
                f"operation {row.id!r} failed its stored integrity check: idempotency key"
            )
        return row

    def _retry_for_operation_id(self, operation_id: str) -> OperationRow | None:
        source = self._operation_for_id(operation_id)
        if source is None:
            return None
        projection = self._projection(source)
        projection_issue = _operation_projection_issue(
            source,
            projection,
        ) or self._retry_linkage_issue(source, projection)
        if projection_issue is not None:
            raise OperationStateError(
                f"operation {source.id!r} failed its stored integrity check: {projection_issue}"
            )
        if projection.retried_by_operation_id is None:
            return None
        successor = self._operation_for_id(projection.retried_by_operation_id)
        if successor is None:
            raise OperationStateError(f"operation {source.id!r} has a missing retry successor")
        return successor

    def _lineage_record(self, operation: OperationRow) -> OperationLineageRecord:
        root = operation
        attempt = 1
        visited = {root.id}
        while root.retry_of_operation_id is not None:
            parent = self._operation_for_id(root.retry_of_operation_id)
            if parent is None:
                raise OperationStateError(
                    f"operation {root.id!r} has missing retry parent {root.retry_of_operation_id!r}"
                )
            if parent.id in visited:
                raise OperationStateError("operation retry lineage contains a cycle")
            self._record(parent)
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
        self._record(row)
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

    def _quarantine_integrity_failure(
        self,
        operation: OperationRow,
        *,
        projection: _OperationProjection,
        message: str,
        failed_at: datetime,
    ) -> None:
        _restore_operation_projection(operation, projection)
        operation.status = OperationStatus.FAILED.value
        operation.completed_at = failed_at
        operation.error_type = _OPERATION_INTEGRITY_ERROR_TYPE
        operation.error_message = message
        self._fail_linked_run(
            operation,
            failed_at=failed_at,
            error_type=_OPERATION_INTEGRITY_ERROR_TYPE,
            error_message=message,
        )
        self._append_event(
            operation,
            event_kind=OperationEventKind.STATUS,
            operation_status=OperationStatus.FAILED,
            payload={
                "action": _INTEGRITY_QUARANTINE_ACTION,
                "error_type": _OPERATION_INTEGRITY_ERROR_TYPE,
                "error_message": message,
            },
            created_at=failed_at,
        )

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
        existing = self._session.scalars(
            select(OperationEventRow)
            .where(OperationEventRow.operation_id == operation.id)
            .order_by(OperationEventRow.sequence)
        ).all()
        _verify_operation_event_chain(operation.id, existing)
        previous = existing[-1] if existing else None
        timestamp = _require_aware_utc("operation event created_at", created_at)
        if previous is not None and timestamp < _stored_utc(previous.created_at):
            raise OperationStateError(
                f"operation {operation.id!r} event timestamp precedes its event history"
            )
        sequence = previous.sequence + 1 if previous is not None else 1
        previous_hash = previous.event_hash if previous is not None else None
        event_payload = dict(payload or {})
        event_hash = build_operation_event_hash(
            operation_id=operation.id,
            sequence=sequence,
            event_kind=event_kind.value,
            operation_status=(operation_status.value if operation_status is not None else None),
            stage_name=stage_name,
            stage_status=stage_status.value if stage_status is not None else None,
            payload=event_payload,
            created_at=timestamp,
            previous_hash=previous_hash,
        )
        row = OperationEventRow(
            operation_id=operation.id,
            sequence=sequence,
            event_kind=event_kind.value,
            operation_status=(operation_status.value if operation_status is not None else None),
            stage_name=stage_name,
            stage_status=stage_status.value if stage_status is not None else None,
            payload=_json_object(event_payload),
            created_at=timestamp,
            previous_hash=previous_hash,
            event_hash=event_hash,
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

        self.save_llm_calls(run_id=run_id, calls=result.llm_calls)
        self.save_stage_events(
            run_id=run_id,
            events=result.stage_events,
            output_hashes=_stage_output_hashes(result),
        )
        self._save_checkpoint(run_id, _checkpoint_from_result(result))
        self._session.flush()
        run.status = RunStatus.COMPLETED.value
        run.completed_at = completed_at
        run.error_type = None
        run.error_message = None
        self._session.flush()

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
        if checkpoint is not None and run.execution_mode != checkpoint.execution_mode.value:
            raise ValueError(f"forecast run {run_id!r} cannot change execution mode")
        self.save_llm_calls(run_id=run_id, calls=llm_calls)
        self.save_stage_events(
            run_id=run_id,
            events=stage_events,
            output_hashes=(
                _checkpoint_output_hashes(checkpoint) if checkpoint is not None else None
            ),
        )
        if checkpoint is not None:
            self._save_checkpoint(run_id, checkpoint)
        self._session.flush()
        run.status = RunStatus.FAILED.value
        run.completed_at = failed_at
        run.error_type = error_type
        run.error_message = error_message
        self._session.flush()

    def save_stage_events(
        self,
        *,
        run_id: str,
        events: tuple[StageTelemetryEvent, ...],
        output_hashes: Mapping[str, str] | None = None,
    ) -> None:
        self._require_running_run(run_id)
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
        self._require_running_run(run_id)
        provider_attempt_ids: set[str] = set()
        for call in calls:
            attempt = self._require_provider_attempt_for_run(
                run_id,
                call.provider_attempt_id,
            )
            if attempt is None:
                continue
            if attempt.attempt_id in provider_attempt_ids:
                raise ValueError(f"provider attempt {attempt.attempt_id!r} cannot be reused")
            provider_attempt_ids.add(attempt.attempt_id)
            if attempt.provider != "vertex" or attempt.provider_operation != "generate_content":
                raise ValueError(
                    f"provider attempt {attempt.attempt_id!r} cannot correlate to an LLM call"
                )
            if call.provider != "vertex-gemini" or call.model != attempt.model:
                raise ValueError(f"LLM call does not match provider attempt {attempt.attempt_id!r}")
            self._require_unclaimed_provider_attempt(attempt.attempt_id)
        sequences: set[int] = set()
        for call in calls:
            if call.sequence in sequences or self._llm_call_exists(run_id, call.sequence):
                raise ValueError(f"duplicate LLM call sequence {call.sequence} for run {run_id!r}")
            sequences.add(call.sequence)
            self._session.add(
                LLMCallRow(
                    run_id=run_id,
                    sequence=call.sequence,
                    provider_attempt_id=call.provider_attempt_id,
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
                    provider_request_count=call.provider_request_count,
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

    def _require_provider_attempt_for_run(
        self,
        run_id: str,
        provider_attempt_id: str | None,
    ) -> ProviderAttemptRow | None:
        if provider_attempt_id is None:
            return None
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, ProviderAttemptRow) and row.attempt_id == provider_attempt_id
            ),
            None,
        )
        attempt = pending or self._session.get(ProviderAttemptRow, provider_attempt_id)
        if attempt is None:
            raise ValueError(f"unknown provider attempt: {provider_attempt_id}")
        if attempt.run_id != run_id:
            raise ValueError(
                f"provider attempt {provider_attempt_id!r} belongs to run "
                f"{attempt.run_id!r}, not {run_id!r}"
            )
        return attempt

    def _require_unclaimed_provider_attempt(self, provider_attempt_id: str) -> None:
        pending = any(
            isinstance(row, (LLMCallRow, ToolCallRow))
            and row.provider_attempt_id == provider_attempt_id
            for row in self._session.new
        )
        stored = any(
            self._session.scalar(
                select(table.provider_attempt_id).where(
                    table.provider_attempt_id == provider_attempt_id
                )
            )
            is not None
            for table in (LLMCallRow, ToolCallRow)
        )
        if pending or stored:
            raise ValueError(f"provider attempt {provider_attempt_id!r} is already correlated")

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

        if checkpoint.triage is not None:
            self._save_triage(run_id, checkpoint.triage)
        if checkpoint.research_plan is not None:
            coverage = (
                checkpoint.evidence.research_coverage if checkpoint.evidence is not None else None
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

    def _save_triage(self, run_id: str, verdict: TriageVerdict) -> None:
        self._session.add(
            ForecastTriageRow(
                run_id=run_id,
                worth_forecasting=verdict.worth_forecasting,
                rule_risk_flags=[flag.value for flag in verdict.rule_risk_flags],
                llm_call_sequence=verdict.llm_call_sequence,
                payload=_json_object(verdict.model_dump(mode="json")),
                created_at=utc_now(),
            )
        )
        self._session.flush()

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
                        claim.provenance_issue.value if claim.provenance_issue is not None else None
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
        if self._blob_store is None:
            raise ValueError("tool result persistence requires a blob store")
        provider_attempt_ids: set[str] = set()
        for result in results:
            attempt = self._require_provider_attempt_for_run(
                run_id,
                result.provider_attempt_id,
            )
            if attempt is None:
                continue
            if result.cached:
                raise ValueError("cached tool results cannot claim provider attempts")
            if attempt.attempt_id in provider_attempt_ids:
                raise ValueError(f"provider attempt {attempt.attempt_id!r} cannot be reused")
            provider_attempt_ids.add(attempt.attempt_id)
            expected_operation = {
                "web_search": "search",
                "web_fetch": "scrape",
            }.get(result.request.tool_id)
            if attempt.provider != "firecrawl" or attempt.provider_operation != expected_operation:
                raise ValueError(
                    f"provider attempt {attempt.attempt_id!r} cannot correlate "
                    f"to tool {result.request.tool_id!r}"
                )
            self._require_unclaimed_provider_attempt(attempt.attempt_id)
        for result in results:
            output_payload = result.payload.model_dump(mode="json")
            json_payload = _json_value(output_payload)
            output_hash = self._blob_store.put_json(json_payload)
            if output_hash != sha256_json(json_payload):
                raise ValueError("tool result payload hash is inconsistent")
            self._save_artifact_if_available(output_hash, "application/json")
            if result.artifact_hash is not None and result.artifact_hash != output_hash:
                raise ValueError("tool result cache artifact does not match its payload")
            self._session.add(
                ToolCallRow(
                    id=_tool_call_id(run_id, result),
                    run_id=run_id,
                    provider_attempt_id=result.provider_attempt_id,
                    tool_id=result.request.tool_id,
                    phase=result.request.phase.value,
                    input_hash=sha256_json(_json_value(result.request.model_dump(mode="json"))),
                    output_hash=output_hash,
                    cached=result.cached,
                    succeeded=result.succeeded,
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
                name=forecast.agent_name or forecast.agent_id.replace("_", " ").title(),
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
                    latency_ms=(linked_call.latency_ms if linked_call is not None else None),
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
            raise ValueError(f"forecast {forecast.forecast_id!r} references an unknown LLM call")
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
            raise ValueError(f"critique {critique.critique_id!r} references an unknown LLM call")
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
        ArtifactRepository(self._session, self._blob_store).register_blob(
            digest,
            content_type=content_type,
            created_at=utc_now(),
        )

    def _save_aggregation(self, run_id: str, aggregation: AggregationResult) -> None:
        payload = aggregation.model_dump(mode="json")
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
                payload=_json_object(payload),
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


class OutcomeRepository:
    def __init__(self, session: Session, blob_store: BlobStore | None = None) -> None:
        self._session = session
        self._blob_store = blob_store

    def append_observation(
        self,
        observation: OutcomeObservationInput,
    ) -> OutcomeObservationRecord:
        candidate = _validated_outcome_observation(observation)
        self._session.flush()
        if self._session.get(MarketRow, candidate.market_ticker) is None:
            raise ValueError(f"unknown market: {candidate.market_ticker}")
        if candidate.operation_id is not None:
            operation = self._session.get(OperationRow, candidate.operation_id)
            if operation is None:
                raise ValueError(f"unknown operation: {candidate.operation_id}")
            if OperationKind(operation.kind) is not OperationKind.OUTCOME_SYNC:
                raise ValueError("outcome observations require an outcome_sync operation")
        if (
            candidate.payload_artifact_hash is not None
            and self._session.get(ArtifactRow, candidate.payload_artifact_hash) is None
        ):
            raise ValueError(f"unknown payload artifact: {candidate.payload_artifact_hash}")

        existing = self._observation_for_id(candidate.observation_id)
        if existing is not None:
            stored = _outcome_observation_record(existing)
            if stored != candidate:
                raise OutcomeConflictError(
                    f"outcome observation {candidate.observation_id!r} already exists "
                    "with different immutable fields"
                )
            return stored
        logical_existing = self._observation_for_operation_market(
            candidate.operation_id,
            candidate.market_ticker,
        )
        if logical_existing is not None:
            stored = _outcome_observation_record(logical_existing)
            if not _same_logical_observation(stored, candidate):
                raise OutcomeConflictError(
                    f"operation {candidate.operation_id!r} already observed market "
                    f"{candidate.market_ticker!r} with different immutable fields"
                )
            return stored

        row = OutcomeObservationRow(
            id=candidate.observation_id,
            operation_id=candidate.operation_id,
            market_ticker=candidate.market_ticker,
            payload_ticker=candidate.payload_ticker,
            provider=candidate.provider.value if candidate.provider is not None else None,
            endpoint_tier=(
                candidate.endpoint_tier.value if candidate.endpoint_tier is not None else None
            ),
            attempted_at=candidate.attempted_at,
            fetched_at=candidate.fetched_at,
            http_status=candidate.http_status,
            fetch_status=(
                candidate.fetch_status.value if candidate.fetch_status is not None else None
            ),
            provider_status=candidate.provider_status,
            observed_outcome=(
                int(candidate.observed_outcome) if candidate.observed_outcome is not None else None
            ),
            provider_resolved_at=candidate.provider_resolved_at,
            payload_artifact_hash=candidate.payload_artifact_hash,
            disposition=candidate.disposition.value,
            issue=candidate.issue.value if candidate.issue is not None else None,
        )
        self._session.add(row)
        self._session.flush()
        return _outcome_observation_record(row)

    def accept_outcome(
        self,
        observation_id: str,
        *,
        market_ticker: str,
        accepted_at: datetime,
    ) -> AcceptedOutcomeRecord:
        accepted_at_utc = _require_aware_utc("accepted_at", accepted_at)
        observation = self.verify_observation_evidence(observation_id)
        if observation.market_ticker != market_ticker:
            raise OutcomeConflictError(
                f"observation {observation_id!r} belongs to "
                f"{observation.market_ticker!r}, not {market_ticker!r}"
            )
        if (
            observation.disposition is not OutcomeDisposition.ACCEPTED
            or observation.observed_outcome is None
            or observation.provider_resolved_at is None
            or observation.fetched_at is None
        ):
            raise ValueError(
                f"observation {observation_id!r} is not eligible to become an accepted outcome"
            )
        if observation.fetched_at > accepted_at_utc:
            raise ValueError("accepted_at must not precede the observation fetch")

        existing = self._outcome_for_market(market_ticker)
        if existing is not None:
            accepted = _accepted_outcome_record(existing)
            if accepted.accepted_observation_id == observation_id:
                return accepted
            if (
                accepted.outcome == observation.observed_outcome
                and accepted.resolved_at == observation.provider_resolved_at
            ):
                return accepted
            raise OutcomeConflictError(
                f"market {market_ticker!r} already has accepted outcome "
                f"{accepted.outcome} at {accepted.resolved_at.isoformat()}; refusing "
                f"conflicting outcome {observation.observed_outcome} at "
                f"{observation.provider_resolved_at.isoformat()}"
            )

        if (
            observation.operation_id is None
            or observation.provider is None
            or observation.endpoint_tier is None
            or observation.fetch_status is not OutcomeFetchStatus.FETCHED
            or observation.payload_artifact_hash is None
            or self._session.get(ArtifactRow, observation.payload_artifact_hash) is None
        ):
            raise ValueError(
                f"observation {observation_id!r} lacks artifact-backed provider provenance"
            )
        outcome = OutcomeRow(
            market_ticker=market_ticker,
            resolved_at=observation.provider_resolved_at,
            outcome=int(observation.observed_outcome),
            accepted_observation_id=observation_id,
            accepted_at=accepted_at_utc,
            settlement_payload={},
        )
        self._session.add(outcome)
        self._session.flush()
        return _accepted_outcome_record(outcome)

    def verify_observation_evidence(
        self,
        observation_id: str,
    ) -> OutcomeObservationRecord:
        row = self._observation_for_id(observation_id)
        if row is None:
            raise ValueError(f"unknown outcome observation: {observation_id}")
        observation = _outcome_observation_record(row)
        blob_store = self._blob_store
        if blob_store is None:
            raise OutcomeEvidenceIntegrityError(
                "outcome acceptance requires a BlobStore evidence verifier"
            )
        artifact_hash = observation.payload_artifact_hash
        if artifact_hash is None:
            raise OutcomeEvidenceIntegrityError("outcome observation has no raw evidence artifact")
        artifact = self._session.get(ArtifactRow, artifact_hash)
        if artifact is None or artifact.content_type != "application/json":
            raise OutcomeEvidenceIntegrityError(
                "outcome observation has no registered JSON evidence artifact"
            )
        if (
            observation.provider is None
            or observation.endpoint_tier is None
            or observation.fetch_status is None
        ):
            raise OutcomeEvidenceIntegrityError(
                "outcome observation has incomplete provider provenance"
            )
        try:
            raw_payload = blob_store.get_json(artifact_hash)
            byte_count = blob_store.byte_count(artifact_hash)
        except (OSError, UnicodeError, ValueError) as exc:
            raise OutcomeEvidenceIntegrityError(
                "outcome observation raw evidence is missing or corrupt"
            ) from exc
        if artifact.byte_count != byte_count:
            raise OutcomeEvidenceIntegrityError(
                "outcome observation artifact metadata disagrees with its blob"
            )
        canonical = canonical_outcome_observation(
            requested_ticker=observation.market_ticker,
            provider=observation.provider,
            endpoint_tier=observation.endpoint_tier,
            attempted_at=observation.attempted_at,
            fetched_at=observation.fetched_at,
            http_status_code=observation.http_status,
            fetch_status=observation.fetch_status,
            raw_payload=raw_payload,
        )
        stored = (
            observation.payload_ticker,
            observation.provider_status,
            observation.observed_outcome,
            observation.provider_resolved_at,
            observation.disposition,
            observation.issue,
        )
        derived = (
            canonical.payload_ticker,
            canonical.provider_status,
            canonical.outcome,
            canonical.resolved_at,
            canonical.disposition,
            canonical.issue,
        )
        if stored != derived:
            raise OutcomeEvidenceIntegrityError(
                "persisted outcome columns disagree with raw evidence"
            )
        return observation

    def append_and_accept_outcome(
        self,
        observation: OutcomeObservationInput,
        *,
        accepted_at: datetime,
    ) -> tuple[OutcomeObservationRecord, AcceptedOutcomeRecord]:
        with self._session.begin_nested():
            stored = self.append_observation(observation)
            accepted = self.accept_outcome(
                stored.observation_id,
                market_ticker=stored.market_ticker,
                accepted_at=accepted_at,
            )
        return stored, accepted

    def get_observation(self, observation_id: str) -> OutcomeObservationRecord | None:
        row = self._observation_for_id(observation_id)
        return _outcome_observation_record(row) if row is not None else None

    def list_observations(
        self,
        *,
        market_ticker: str | None = None,
        operation_id: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OutcomeObservationRecord, ...]:
        _validate_page(limit=limit, offset=offset)
        statement = select(OutcomeObservationRow)
        if market_ticker is not None:
            statement = statement.where(OutcomeObservationRow.market_ticker == market_ticker)
        if operation_id is not None:
            statement = statement.where(OutcomeObservationRow.operation_id == operation_id)
        rows = self._session.scalars(
            statement.order_by(
                OutcomeObservationRow.attempted_at.desc(),
                OutcomeObservationRow.id.desc(),
            )
            .limit(limit)
            .offset(offset)
        )
        return tuple(_outcome_observation_record(row) for row in rows)

    def get_accepted_outcome(self, market_ticker: str) -> AcceptedOutcomeRecord | None:
        row = self._outcome_for_market(market_ticker)
        return _accepted_outcome_record(row) if row is not None else None

    def get_status(self, market_ticker: str) -> OutcomeStatusRecord | None:
        accepted = self.get_accepted_outcome(market_ticker)
        latest = self._session.scalar(
            select(OutcomeObservationRow)
            .where(OutcomeObservationRow.market_ticker == market_ticker)
            .order_by(
                OutcomeObservationRow.attempted_at.desc(),
                OutcomeObservationRow.id.desc(),
            )
            .limit(1)
        )
        count = self._session.scalar(
            select(func.count())
            .select_from(OutcomeObservationRow)
            .where(OutcomeObservationRow.market_ticker == market_ticker)
        )
        if accepted is None and latest is None:
            return None
        return OutcomeStatusRecord(
            market_ticker=market_ticker,
            accepted=accepted,
            latest_observation=(
                _outcome_observation_record(latest) if latest is not None else None
            ),
            observation_count=int(count or 0),
        )

    def list_statuses(
        self,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[OutcomeStatusRecord, ...]:
        _validate_page(limit=limit, offset=offset)
        tickers = self._session.scalars(
            select(OutcomeObservationRow.market_ticker)
            .distinct()
            .order_by(OutcomeObservationRow.market_ticker)
            .limit(limit)
            .offset(offset)
        )
        statuses = (self.get_status(ticker) for ticker in tickers)
        return tuple(status for status in statuses if status is not None)

    def list_sync_candidates(
        self,
        *,
        limit: int = 100,
    ) -> tuple[OutcomeSyncCandidate, ...]:
        _validate_outcome_query_limit(limit)
        effective_completed_at = func.coalesce(
            ForecastRunRow.completed_at,
            ForecastRunRow.created_at,
        )
        completed_markets = (
            select(
                ForecastRunRow.market_ticker.label("market_ticker"),
                func.min(effective_completed_at).label("earliest_completed_at"),
            )
            .where(
                ForecastRunRow.status == RunStatus.COMPLETED.value,
                ForecastRunRow.market_ticker.is_not(None),
            )
            .group_by(ForecastRunRow.market_ticker)
            .subquery()
        )
        observation_history = (
            select(
                OutcomeObservationRow.market_ticker.label("market_ticker"),
                func.max(OutcomeObservationRow.attempted_at).label("last_attempted_at"),
                func.max(
                    case(
                        (
                            OutcomeObservationRow.endpoint_tier
                            == OutcomeEndpointTier.HISTORICAL.value,
                            1,
                        ),
                        else_=0,
                    )
                ).label("has_historical_attempt"),
                func.max(
                    case(
                        (
                            and_(
                                OutcomeObservationRow.endpoint_tier
                                == OutcomeEndpointTier.LIVE.value,
                                OutcomeObservationRow.http_status == 404,
                            ),
                            1,
                        ),
                        else_=0,
                    )
                ).label("has_live_not_found"),
            )
            .group_by(OutcomeObservationRow.market_ticker)
            .subquery()
        )
        market_ticker = completed_markets.c.market_ticker
        has_accepted_outcome = exists(
            select(OutcomeRow.market_ticker).where(OutcomeRow.market_ticker == market_ticker)
        )
        has_accepted_observation = exists(
            select(OutcomeObservationRow.id).where(
                OutcomeObservationRow.market_ticker == market_ticker,
                OutcomeObservationRow.disposition == OutcomeDisposition.ACCEPTED.value,
            )
        )
        statement = (
            select(
                market_ticker,
                completed_markets.c.earliest_completed_at,
                observation_history.c.last_attempted_at,
                observation_history.c.has_historical_attempt,
                observation_history.c.has_live_not_found,
            )
            .outerjoin(
                observation_history,
                observation_history.c.market_ticker == market_ticker,
            )
            .where(~has_accepted_outcome, ~has_accepted_observation)
            .order_by(
                case(
                    (observation_history.c.last_attempted_at.is_(None), 0),
                    else_=1,
                ),
                observation_history.c.last_attempted_at,
                completed_markets.c.earliest_completed_at,
                market_ticker,
            )
            .limit(limit)
        )
        rows = self._session.execute(statement).tuples()
        return tuple(
            OutcomeSyncCandidate(
                market_ticker=str(row.market_ticker),
                endpoint_tier=(
                    OutcomeEndpointTier.HISTORICAL
                    if bool(row.has_historical_attempt) or bool(row.has_live_not_found)
                    else OutcomeEndpointTier.LIVE
                ),
                last_attempted_at=_optional_stored_utc(row.last_attempted_at),
                earliest_completed_at=_stored_utc(row.earliest_completed_at),
            )
            for row in rows
        )

    def list_pending_acceptance_observations(
        self,
        *,
        limit: int = 100,
    ) -> tuple[OutcomeObservationRecord, ...]:
        _validate_outcome_query_limit(limit)
        accepted_outcome_exists = exists(
            select(OutcomeRow.market_ticker).where(
                OutcomeRow.market_ticker == OutcomeObservationRow.market_ticker
            )
        )
        rows = self._session.scalars(
            select(OutcomeObservationRow)
            .where(
                OutcomeObservationRow.disposition == OutcomeDisposition.ACCEPTED.value,
                OutcomeObservationRow.operation_id.is_not(None),
                OutcomeObservationRow.provider.is_not(None),
                OutcomeObservationRow.endpoint_tier.is_not(None),
                OutcomeObservationRow.fetch_status == OutcomeFetchStatus.FETCHED.value,
                OutcomeObservationRow.payload_ticker == OutcomeObservationRow.market_ticker,
                OutcomeObservationRow.fetched_at.is_not(None),
                OutcomeObservationRow.observed_outcome.is_not(None),
                OutcomeObservationRow.provider_resolved_at.is_not(None),
                OutcomeObservationRow.payload_artifact_hash.is_not(None),
                OutcomeObservationRow.issue.is_(None),
                ~accepted_outcome_exists,
            )
            .order_by(
                OutcomeObservationRow.attempted_at,
                OutcomeObservationRow.id,
            )
            .limit(limit)
        )
        return tuple(_outcome_observation_record(row) for row in rows)

    def list_completed_runs_for_market(
        self,
        market_ticker: str,
    ) -> tuple[RunOutcomeCandidate, ...]:
        _require_nonempty("market ticker", market_ticker)
        rows = self._session.execute(
            select(ForecastRunRow.id, ForecastRunRow.market_ticker)
            .where(
                ForecastRunRow.status == RunStatus.COMPLETED.value,
                ForecastRunRow.market_ticker == market_ticker,
            )
            .order_by(
                func.coalesce(
                    ForecastRunRow.completed_at,
                    ForecastRunRow.created_at,
                ),
                ForecastRunRow.created_at,
                ForecastRunRow.id,
            )
        ).tuples()
        return tuple(
            RunOutcomeCandidate(run_id=run_id, market_ticker=stored_ticker)
            for run_id, stored_ticker in rows
            if stored_ticker is not None
        )

    def list_evaluation_debt_runs(
        self,
        market_ticker: str,
        *,
        limit: int = 100,
    ) -> tuple[RunOutcomeCandidate, ...]:
        _require_nonempty("market ticker", market_ticker)
        _validate_outcome_query_limit(limit)
        self._session.flush()
        outcome = self._outcome_for_market(market_ticker)
        if outcome is None:
            return ()
        runs = self._session.scalars(
            select(ForecastRunRow)
            .where(
                ForecastRunRow.status == RunStatus.COMPLETED.value,
                ForecastRunRow.market_ticker == market_ticker,
            )
            .order_by(
                func.coalesce(
                    ForecastRunRow.completed_at,
                    ForecastRunRow.created_at,
                ),
                ForecastRunRow.created_at,
                ForecastRunRow.id,
            )
        )
        debt: list[RunOutcomeCandidate] = []
        for run in runs:
            if not self._run_has_evaluation_debt(run, outcome):
                continue
            debt.append(
                RunOutcomeCandidate(
                    run_id=run.id,
                    market_ticker=market_ticker,
                )
            )
            if len(debt) == limit:
                break
        return tuple(debt)

    def list_evaluation_debt_markets(
        self,
        *,
        limit: int = 100,
    ) -> tuple[str, ...]:
        _validate_outcome_query_limit(limit)
        self._session.flush()
        rows = self._session.execute(
            select(ForecastRunRow, OutcomeRow)
            .join(
                OutcomeRow,
                OutcomeRow.market_ticker == ForecastRunRow.market_ticker,
            )
            .where(
                ForecastRunRow.status == RunStatus.COMPLETED.value,
                ForecastRunRow.market_ticker.is_not(None),
            )
            .order_by(
                func.coalesce(
                    ForecastRunRow.completed_at,
                    ForecastRunRow.created_at,
                ),
                ForecastRunRow.market_ticker,
                ForecastRunRow.id,
            )
        ).tuples()
        debt: list[str] = []
        seen: set[str] = set()
        for run, outcome in rows:
            ticker = run.market_ticker
            if ticker is None or ticker in seen:
                continue
            if self._run_has_evaluation_debt(run, outcome):
                debt.append(ticker)
                seen.add(ticker)
                if len(debt) == limit:
                    break
        return tuple(debt)

    def _run_has_evaluation_debt(
        self,
        run: ForecastRunRow,
        outcome: OutcomeRow,
    ) -> bool:
        try:
            expected_records = _derive_run_evaluations(
                self._session,
                run,
                outcome,
                evaluated_at=_evaluation_timestamp(
                    outcome,
                    _stored_utc(outcome.accepted_at),
                ),
            )
        except (EvaluationProvenanceError, ValueError):
            return True
        expected_derivations = {
            record.evaluation_id: _evaluation_derivation(record, source)
            for record, source in expected_records
        }
        stored_rows = tuple(
            self._session.scalars(
                select(EvaluationRecordRow).where(
                    EvaluationRecordRow.run_id == run.id,
                    EvaluationRecordRow.evaluator_version == EVALUATOR_VERSION,
                    EvaluationRecordRow.outcome_observation_id == outcome.accepted_observation_id,
                )
            )
        )
        if {row.id for row in stored_rows} != set(expected_derivations):
            return True
        for row in stored_rows:
            expected = expected_derivations[row.id]
            try:
                _evaluation_record_from_row(row)
            except EvaluationConflictError:
                return True
            if (
                row.source_hash != expected.source_hash
                or row.derivation_hash != expected.derivation_hash
                or _json_value(row.derivation_json) != expected.derivation_payload
            ):
                return True

        decisions = tuple(
            _policy_decision_from_row(row)
            for row in self._session.scalars(
                select(PolicyDecisionRow).where(PolicyDecisionRow.run_id == run.id)
            )
        )
        policy_rows = tuple(
            self._session.scalars(
                select(PolicyEvaluationRow).where(PolicyEvaluationRow.run_id == run.id)
            )
        )
        if {decision.decision_id for decision in decisions} != {
            row.decision_id for row in policy_rows
        }:
            return True
        stored_policy = {row.decision_id: _policy_evaluation_from_row(row) for row in policy_rows}
        try:
            expected_policy = {
                decision.decision_id: evaluate_policy_decision(
                    decision,
                    outcome=_binary(outcome.outcome, label="accepted outcome"),
                    resolved_at=_stored_utc(outcome.resolved_at),
                )
                for decision in decisions
            }
        except ValueError:
            return True
        return stored_policy != expected_policy

    def _observation_for_id(self, observation_id: str) -> OutcomeObservationRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OutcomeObservationRow) and row.id == observation_id
            ),
            None,
        )
        return pending or self._session.get(OutcomeObservationRow, observation_id)

    def _observation_for_operation_market(
        self,
        operation_id: str | None,
        market_ticker: str,
    ) -> OutcomeObservationRow | None:
        if operation_id is None:
            return None
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OutcomeObservationRow)
                and row.operation_id == operation_id
                and row.market_ticker == market_ticker
            ),
            None,
        )
        if pending is not None:
            return pending
        return self._session.scalar(
            select(OutcomeObservationRow).where(
                OutcomeObservationRow.operation_id == operation_id,
                OutcomeObservationRow.market_ticker == market_ticker,
            )
        )

    def _outcome_for_market(self, market_ticker: str) -> OutcomeRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, OutcomeRow) and row.market_ticker == market_ticker
            ),
            None,
        )
        return pending or self._session.get(OutcomeRow, market_ticker)


class EvaluationRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save_outcome(self, outcome: MarketOutcome) -> None:
        del outcome
        raise OutcomeObservationRequiredError(
            "direct outcome writes are disabled; persist an artifact-backed observation "
            "and accept it through OutcomeRepository"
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

    def evaluate_accepted_market(
        self,
        market_ticker: str,
        *,
        evaluated_at: datetime | None = None,
    ) -> MarketEvaluationResult:
        """Evaluate every completed run without committing the surrounding transaction."""

        _require_nonempty("market ticker", market_ticker)
        self._session.flush()
        outcome_row = self._session.get(OutcomeRow, market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {market_ticker}")
        timestamp = _evaluation_timestamp(outcome_row, evaluated_at)
        runs = tuple(
            self._session.scalars(
                select(ForecastRunRow)
                .where(
                    ForecastRunRow.status == RunStatus.COMPLETED.value,
                    ForecastRunRow.market_ticker == market_ticker,
                )
                .order_by(
                    func.coalesce(
                        ForecastRunRow.completed_at,
                        ForecastRunRow.created_at,
                    ),
                    ForecastRunRow.created_at,
                    ForecastRunRow.id,
                )
            )
        )
        all_records: list[EvaluationRecordV2] = []
        all_policy_evaluations: list[PolicyDecisionEvaluation] = []
        for run in runs:
            records, policy_evaluations = self._evaluate_run_rows(
                run,
                outcome_row,
                evaluated_at=timestamp,
            )
            all_records.extend(records)
            all_policy_evaluations.extend(policy_evaluations)
        self._session.flush()
        return MarketEvaluationResult(
            market_ticker=market_ticker,
            run_ids=tuple(run.id for run in runs),
            evaluations=tuple(all_records),
            policy_evaluations=tuple(all_policy_evaluations),
        )

    def evaluate_run(
        self,
        run_id: str,
        *,
        evaluated_at: datetime | None = None,
    ) -> tuple[EvaluationRecordV2, ...]:
        return self.evaluate_accepted_run(
            run_id,
            evaluated_at=evaluated_at,
        ).evaluations

    def evaluate_accepted_run(
        self,
        run_id: str,
        *,
        evaluated_at: datetime | None = None,
        expected_market_ticker: str | None = None,
    ) -> RunEvaluationResult:
        self._session.flush()
        run = self._session.get(ForecastRunRow, run_id)
        if run is None:
            raise ValueError(f"unknown forecast run: {run_id}")
        if run.status != RunStatus.COMPLETED.value:
            raise ValueError(f"forecast run {run_id!r} is not completed")
        if run.market_ticker is None:
            raise ValueError(f"forecast run {run_id} has no resolved market")
        if expected_market_ticker is not None and run.market_ticker != expected_market_ticker:
            raise EvaluationProvenanceError(
                f"forecast run {run_id!r} no longer belongs to market {expected_market_ticker!r}"
            )
        outcome_row = self._session.get(OutcomeRow, run.market_ticker)
        if outcome_row is None:
            raise ValueError(f"no outcome recorded for market: {run.market_ticker}")
        records, policy_evaluations = self._evaluate_run_rows(
            run,
            outcome_row,
            evaluated_at=_evaluation_timestamp(outcome_row, evaluated_at),
        )
        self._session.flush()
        return RunEvaluationResult(
            run_id=run_id,
            evaluations=records,
            policy_evaluations=policy_evaluations,
        )

    def append_evaluation(
        self,
        record: EvaluationRecordV2,
        *,
        source: _EvaluationSource,
    ) -> EvaluationRecordV2:
        derivation = _evaluation_derivation(record, source)

        existing = self._evaluation_record_for_id(record.evaluation_id)
        if existing is not None:
            return _verify_existing_evaluation_record(
                existing,
                record,
                source=source,
                source_hash=derivation.source_hash,
                derivation_hash=derivation.derivation_hash,
                derivation_payload=derivation.derivation_payload,
            )

        if source.source_stage_id is not None:
            stage = self._session.get(RunStageRow, source.source_stage_id)
            if stage is None or stage.run_id != record.run_id:
                raise EvaluationProvenanceError(
                    f"evaluation source stage {source.source_stage_id} does not belong "
                    f"to run {record.run_id!r}"
                )
        row = _evaluation_record_row(
            record,
            source=source,
            source_hash=derivation.source_hash,
            derivation_hash=derivation.derivation_hash,
            derivation_payload=derivation.derivation_payload,
        )
        self._session.add(row)
        return record

    def list_evaluation_records(
        self,
        *,
        run_id: str | None = None,
        market_ticker: str | None = None,
        limit: int | None = None,
    ) -> tuple[EvaluationRecordV2, ...]:
        self._session.flush()
        statement = select(EvaluationRecordRow).order_by(
            EvaluationRecordRow.evaluated_at,
            EvaluationRecordRow.id,
        )
        if run_id is not None:
            statement = statement.where(EvaluationRecordRow.run_id == run_id)
        if market_ticker is not None:
            statement = statement.where(EvaluationRecordRow.market_ticker == market_ticker)
        if limit is not None:
            if limit <= 0:
                raise ValueError("limit must be positive")
            statement = statement.limit(limit)
        return tuple(_evaluation_record_from_row(row) for row in self._session.scalars(statement))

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
            resolved_at=_stored_utc(outcome_row.resolved_at),
            outcome=_binary(outcome_row.outcome, label="accepted outcome"),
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
        return tuple(self._append_policy_evaluation(item) for item in evaluations)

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

    def _evaluate_run_rows(
        self,
        run: ForecastRunRow,
        outcome_row: OutcomeRow,
        *,
        evaluated_at: datetime,
    ) -> tuple[
        tuple[EvaluationRecordV2, ...],
        tuple[PolicyDecisionEvaluation, ...],
    ]:
        if run.market_ticker != outcome_row.market_ticker:
            raise EvaluationProvenanceError(
                f"run {run.id!r} and accepted outcome belong to different markets"
            )
        records_with_sources = _derive_run_evaluations(
            self._session,
            run,
            outcome_row,
            evaluated_at=evaluated_at,
        )
        records = tuple(
            self.append_evaluation(record, source=source) for record, source in records_with_sources
        )
        outcome = MarketOutcome(
            market_ticker=outcome_row.market_ticker,
            resolved_at=_stored_utc(outcome_row.resolved_at),
            outcome=_binary(outcome_row.outcome, label="accepted outcome"),
            settlement_payload=_json_value(outcome_row.settlement_payload),
        )
        policy_evaluations = tuple(
            self._append_policy_evaluation(
                evaluate_policy_decision(
                    decision,
                    outcome=outcome.outcome,
                    resolved_at=outcome.resolved_at,
                )
            )
            for decision in self.list_policy_decisions(run_id=run.id)
        )
        return records, policy_evaluations

    def _evaluation_record_for_id(
        self,
        evaluation_id: str,
    ) -> EvaluationRecordRow | None:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, EvaluationRecordRow) and row.id == evaluation_id
            ),
            None,
        )
        return pending or self._session.get(EvaluationRecordRow, evaluation_id)

    def _append_policy_evaluation(
        self,
        evaluation: PolicyDecisionEvaluation,
    ) -> PolicyDecisionEvaluation:
        pending = next(
            (
                row
                for row in self._session.new
                if isinstance(row, PolicyEvaluationRow)
                and row.decision_id == evaluation.decision_id
            ),
            None,
        )
        existing = pending or self._session.get(
            PolicyEvaluationRow,
            evaluation.decision_id,
        )
        if existing is not None:
            stored = _policy_evaluation_from_row(existing)
            if stored != evaluation:
                raise EvaluationConflictError(
                    f"policy decision {evaluation.decision_id!r} already has a "
                    "different immutable evaluation"
                )
            return stored
        self._session.add(_policy_evaluation_row(evaluation))
        return evaluation


_EVALUATED_AGENT_PHASES = (
    ForecastPhase.BLIND,
    ForecastPhase.BLIND_REVISION,
    ForecastPhase.MARKET_AWARE,
)
_FORECAST_STAGE_BY_PHASE = {
    ForecastPhase.BLIND: "blind_forecasting",
    ForecastPhase.BLIND_REVISION: "blind_revision",
    ForecastPhase.MARKET_AWARE: "market_aware_revision",
}


def _evaluation_timestamp(
    outcome: OutcomeRow,
    evaluated_at: datetime | None,
) -> datetime:
    timestamp = _require_aware_utc(
        "evaluated_at",
        evaluated_at if evaluated_at is not None else utc_now(),
    )
    resolved_at = _stored_utc(outcome.resolved_at)
    accepted_at = _stored_utc(outcome.accepted_at)
    if timestamp < resolved_at:
        raise ValueError("evaluated_at must not precede market resolution")
    if timestamp < accepted_at:
        raise ValueError("evaluated_at must not precede outcome acceptance")
    return timestamp


def _validated_run_manifest(
    run: ForecastRunRow,
    snapshot: ConfigSnapshotRow | None,
) -> dict[str, JsonValue]:
    if snapshot is None:
        raise EvaluationProvenanceError(
            f"run {run.id!r} has no config snapshot for {run.config_hash!r}"
        )
    if snapshot.hash != run.config_hash:
        raise EvaluationProvenanceError(f"run {run.id!r} config snapshot identity does not match")
    payload = _json_value(snapshot.payload)
    if build_config_hash(payload) != run.config_hash:
        raise EvaluationProvenanceError(
            f"run {run.id!r} config snapshot content does not match its hash"
        )
    if not isinstance(payload, dict):
        raise EvaluationProvenanceError(f"run {run.id!r} config snapshot is not a JSON object")
    manifest = payload.get("run_manifest")
    if not isinstance(manifest, dict):
        raise EvaluationProvenanceError(f"run {run.id!r} config snapshot has no run manifest")
    manifest_mode = manifest.get("execution_mode")
    if manifest_mode != run.execution_mode:
        raise EvaluationProvenanceError(
            f"run {run.id!r} execution mode disagrees with its manifest"
        )
    try:
        RunExecutionMode(run.execution_mode)
    except ValueError as exc:
        raise EvaluationProvenanceError(
            f"run {run.id!r} has an invalid execution mode {run.execution_mode!r}"
        ) from exc
    return manifest


def _manifest_agent_ids(
    run: ForecastRunRow,
    snapshot: ConfigSnapshotRow | None,
) -> tuple[str, ...]:
    manifest = _validated_run_manifest(run, snapshot)
    roster = manifest.get("agent_roster")
    if not isinstance(roster, dict):
        raise EvaluationProvenanceError(f"run {run.id!r} manifest has no agent roster")
    agents = roster.get("agents")
    if not isinstance(agents, list) or not agents:
        raise EvaluationProvenanceError(f"run {run.id!r} manifest has no rostered agents")
    agent_ids: list[str] = []
    for index, entry in enumerate(agents):
        if not isinstance(entry, dict):
            raise EvaluationProvenanceError(f"run {run.id!r} roster entry {index} is not an object")
        raw_agent_id = entry.get("agent_id")
        if not isinstance(raw_agent_id, str) or not raw_agent_id.strip():
            raise EvaluationProvenanceError(f"run {run.id!r} roster entry {index} has no agent ID")
        agent_ids.append(raw_agent_id.strip())
    if len(agent_ids) != len(set(agent_ids)):
        raise EvaluationProvenanceError(f"run {run.id!r} manifest contains duplicate agent IDs")
    return tuple(agent_ids)


def _manifested_target_ids(agent_ids: tuple[str, ...]) -> tuple[str, ...]:
    targets = [
        evaluation_target_id(
            EvaluationTargetKind.AGENT,
            agent_id=agent_id,
            phase=phase,
        )
        for agent_id in agent_ids
        for phase in _EVALUATED_AGENT_PHASES
    ]
    targets.extend(
        (
            evaluation_target_id(EvaluationTargetKind.BLIND_AGGREGATE),
            evaluation_target_id(EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE),
            evaluation_target_id(EvaluationTargetKind.MARKET_BASELINE),
        )
    )
    return tuple(targets)


def _config_snapshot_for_run(
    session: Session,
    run: ForecastRunRow,
) -> ConfigSnapshotRow | None:
    pending = next(
        (
            row
            for row in session.new
            if isinstance(row, ConfigSnapshotRow) and row.hash == run.config_hash
        ),
        None,
    )
    return pending or session.get(ConfigSnapshotRow, run.config_hash)


def _derive_evaluation_cohort(
    session: Session,
    run: ForecastRunRow,
    *,
    manifest: dict[str, JsonValue],
) -> EvaluationCohortIdentity:
    quality = session.get(ResearchQualityReportRow, run.id)
    if quality is None:
        raise EvaluationProvenanceError(f"run {run.id!r} has no research quality report")
    try:
        quality_status = ResearchQualityStatus(quality.status)
    except ValueError as exc:
        raise EvaluationProvenanceError(
            f"run {run.id!r} has an invalid research quality status"
        ) from exc
    if quality.version < 1:
        raise EvaluationProvenanceError(f"run {run.id!r} has an invalid research quality version")

    llm_identities = {
        (row.provider, row.model, _observed_thinking_level(row.metadata_json))
        for row in session.scalars(select(LLMCallRow).where(LLMCallRow.run_id == run.id))
    }
    agent_identities = {
        (f"agent-run:{row.generation_mode}", row.model or "unrecorded", None)
        for row in session.scalars(select(AgentRunRow).where(AgentRunRow.run_id == run.id))
    }
    observed_identities = llm_identities | agent_identities
    if not observed_identities:
        raise EvaluationProvenanceError(f"run {run.id!r} has no observed model execution trace")
    model_identities = tuple(
        ActualModelIdentity(
            provider=provider,
            model=model,
            thinking_level=thinking_level,
        )
        for provider, model, thinking_level in sorted(
            observed_identities,
            key=lambda item: (item[0], item[1], item[2] or ""),
        )
    )
    domain = _observed_run_domain(session, run)
    return EvaluationCohortIdentity(
        manifest_hash=sha256_json(manifest),
        config_hash=run.config_hash,
        actual_model_fingerprint=actual_model_fingerprint(model_identities),
        research_quality_status=quality_status,
        research_quality_version=quality.version,
        execution_mode=RunExecutionMode(run.execution_mode),
        domain=domain,
    )


def _observed_run_domain(session: Session, run: ForecastRunRow) -> str | None:
    policy_domains = {
        normalized
        for value in session.scalars(
            select(PolicyDecisionRow.domain).where(PolicyDecisionRow.run_id == run.id)
        )
        if (normalized := _normalized_domain(value)) is not None
    }
    if len(policy_domains) > 1:
        raise EvaluationProvenanceError(f"run {run.id!r} policy decisions disagree about domain")
    market = session.get(MarketRow, run.market_ticker) if run.market_ticker is not None else None
    market_domain = _normalized_domain(market.category if market is not None else None)
    policy_domain = next(iter(policy_domains), None)
    if market_domain is not None and policy_domain is not None and market_domain != policy_domain:
        raise EvaluationProvenanceError(f"run {run.id!r} market and policy domains disagree")
    return policy_domain or market_domain


def _observed_thinking_level(metadata: Mapping[str, object]) -> str | None:
    for key in ("provider_thinking_level", "thinking_level"):
        value = metadata.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _normalized_domain(value: str | None) -> str | None:
    if value is None or not value.strip():
        return None
    return value.strip().casefold()


def _derive_run_evaluations(
    session: Session,
    run: ForecastRunRow,
    outcome_row: OutcomeRow,
    *,
    evaluated_at: datetime,
) -> tuple[tuple[EvaluationRecordV2, _EvaluationSource], ...]:
    if run.status != RunStatus.COMPLETED.value:
        raise EvaluationProvenanceError(f"run {run.id!r} must be completed before evaluation")
    if run.market_ticker is None or run.market_ticker != outcome_row.market_ticker:
        raise EvaluationProvenanceError(f"run {run.id!r} does not match accepted outcome market")
    snapshot = _config_snapshot_for_run(session, run)
    manifest = _validated_run_manifest(run, snapshot)
    agent_ids = _manifest_agent_ids(run, snapshot)
    cohort = _derive_evaluation_cohort(session, run, manifest=manifest)
    outcome = MarketOutcome(
        market_ticker=outcome_row.market_ticker,
        resolved_at=_stored_utc(outcome_row.resolved_at),
        outcome=_binary(outcome_row.outcome, label="accepted outcome"),
        settlement_payload=_json_value(outcome_row.settlement_payload),
    )
    stages = _run_stages_by_name(session, run.id)
    baseline, reveal_timestamp = _derive_market_baseline(
        session,
        run,
        outcome,
        outcome_observation_id=outcome_row.accepted_observation_id,
        evaluated_at=evaluated_at,
        cohort=cohort,
        stages=stages,
    )
    records = list(
        _derive_agent_evaluations(
            session,
            run,
            agent_ids=agent_ids,
            outcome=outcome,
            outcome_observation_id=outcome_row.accepted_observation_id,
            evaluated_at=evaluated_at,
            cohort=cohort,
            stages=stages,
            reveal_timestamp=reveal_timestamp,
        )
    )
    records.append(
        _derive_aggregate_evaluation(
            session,
            run,
            phase=ForecastPhase.BLIND_REVISION,
            stage_name="raw_aggregation",
            target_kind=EvaluationTargetKind.BLIND_AGGREGATE,
            outcome=outcome,
            outcome_observation_id=outcome_row.accepted_observation_id,
            evaluated_at=evaluated_at,
            cohort=cohort,
            stages=stages,
            reveal_timestamp=reveal_timestamp,
        )
    )
    records.append(
        _derive_aggregate_evaluation(
            session,
            run,
            phase=ForecastPhase.MARKET_AWARE,
            stage_name="final_aggregation",
            target_kind=EvaluationTargetKind.FINAL_PRICE_EXPOSED_AGGREGATE,
            outcome=outcome,
            outcome_observation_id=outcome_row.accepted_observation_id,
            evaluated_at=evaluated_at,
            cohort=cohort,
            stages=stages,
            reveal_timestamp=reveal_timestamp,
        )
    )
    records.append(baseline)
    expected_target_ids = _manifested_target_ids(agent_ids)
    actual_target_ids = tuple(record.target_id for record, _ in records)
    if actual_target_ids != expected_target_ids:
        raise EvaluationProvenanceError(
            f"run {run.id!r} evaluation target derivation is incomplete"
        )
    return tuple(records)


def _run_stages_by_name(session: Session, run_id: str) -> dict[str, RunStageRow]:
    rows = tuple(session.scalars(select(RunStageRow).where(RunStageRow.run_id == run_id)))
    stages = {row.name: row for row in rows}
    if len(stages) != len(rows):
        raise EvaluationProvenanceError(f"run {run_id!r} contains duplicate stage traces")
    return stages


def _derive_market_baseline(
    session: Session,
    run: ForecastRunRow,
    outcome: MarketOutcome,
    *,
    outcome_observation_id: str,
    evaluated_at: datetime,
    cohort: EvaluationCohortIdentity,
    stages: Mapping[str, RunStageRow],
) -> tuple[tuple[EvaluationRecordV2, _EvaluationSource], datetime | None]:
    reveals = tuple(
        session.scalars(
            select(MarketRevealRow)
            .where(
                MarketRevealRow.run_id == run.id,
                MarketRevealRow.purpose == "forecast",
            )
            .order_by(MarketRevealRow.id)
        )
    )
    stage = stages.get("market_reveal")
    explicit_exclusion: EvaluationExclusionReason | None = None
    detail: str | None = None
    reveal: MarketRevealRow | None = None
    if len(reveals) == 1:
        reveal = reveals[0]
    elif len(reveals) > 1:
        explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
        detail = "The run contains multiple forecast market reveals."

    if reveal is not None:
        probability = _market_baseline_probability(reveal)
        reveal_timestamp = _stored_utc(reveal.revealed_at)
        source_id = str(reveal.id)
        integrity_issue = _market_reveal_integrity_issue(
            reveal,
            stage,
            market_ticker=outcome.market_ticker,
        )
        if integrity_issue is not None:
            explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
            detail = integrity_issue
    else:
        probability = None
        reveal_timestamp = None
        source_id = None
    stage_issue = _stage_integrity_issue(stage)
    if explicit_exclusion is None and stage_issue is not None:
        explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
        detail = stage_issue
    source = _EvaluationSource(
        source_type="market_reveal",
        source_id=source_id,
        source_stage_id=stage.id if stage is not None else None,
        derivation={
            "purpose": "forecast",
            "reveals": [_market_reveal_source(row) for row in reveals],
            "stage": _stage_source(stage),
        },
    )
    record = evaluate_target_v2(
        run_id=run.id,
        market_ticker=outcome.market_ticker,
        target_kind=EvaluationTargetKind.MARKET_BASELINE,
        probability=probability,
        target_timestamp=reveal_timestamp,
        outcome=outcome,
        outcome_observation_id=outcome_observation_id,
        evaluated_at=evaluated_at,
        cohort=cohort,
        explicit_exclusion=explicit_exclusion,
        exclusion_detail=detail,
    )
    verified_reveal_timestamp = reveal_timestamp if explicit_exclusion is None else None
    return (record, source), verified_reveal_timestamp


def _market_baseline_probability(reveal: MarketRevealRow) -> float | None:
    if reveal.yes_bid is not None and reveal.yes_ask is not None:
        return (reveal.yes_bid + reveal.yes_ask) / 2.0
    if reveal.yes_ask is not None and reveal.no_ask is not None:
        denominator = reveal.yes_ask + reveal.no_ask
        if denominator > 0:
            return reveal.yes_ask / denominator
    return None


def _market_reveal_integrity_issue(
    reveal: MarketRevealRow,
    stage: RunStageRow | None,
    *,
    market_ticker: str,
) -> str | None:
    try:
        payload = MarketReveal.model_validate(reveal.payload)
    except ValueError:
        return "The persisted market reveal payload is invalid."
    if (
        payload.market_ticker != market_ticker
        or _stored_utc(payload.revealed_at) != _stored_utc(reveal.revealed_at)
        or payload.yes_bid != reveal.yes_bid
        or payload.yes_ask != reveal.yes_ask
        or payload.no_bid != reveal.no_bid
        or payload.no_ask != reveal.no_ask
        or payload.depth != reveal.depth
        or payload.spread != reveal.spread
    ):
        return "Market reveal columns disagree with the immutable payload."
    if stage is None or stage.output_hash is None:
        return "The market reveal has no stage output hash."
    if sha256_json(_json_value(reveal.payload)) != stage.output_hash:
        return "Market reveal stage output hash does not match its payload."
    return None


def _derive_agent_evaluations(
    session: Session,
    run: ForecastRunRow,
    *,
    agent_ids: tuple[str, ...],
    outcome: MarketOutcome,
    outcome_observation_id: str,
    evaluated_at: datetime,
    cohort: EvaluationCohortIdentity,
    stages: Mapping[str, RunStageRow],
    reveal_timestamp: datetime | None,
) -> tuple[tuple[EvaluationRecordV2, _EvaluationSource], ...]:
    agent_runs = {
        row.id: row
        for row in session.scalars(select(AgentRunRow).where(AgentRunRow.run_id == run.id))
    }
    forecasts = tuple(
        session.scalars(
            select(ForecastRow)
            .where(ForecastRow.run_id == run.id)
            .order_by(ForecastRow.phase, ForecastRow.id)
        )
    )
    grouped: dict[tuple[str, ForecastPhase], list[tuple[ForecastRow, AgentRunRow]]] = {}
    for forecast in forecasts:
        agent_run = agent_runs.get(forecast.agent_run_id)
        if agent_run is None:
            raise EvaluationProvenanceError(f"forecast {forecast.id!r} has no agent-run provenance")
        try:
            phase = ForecastPhase(forecast.phase)
        except ValueError as exc:
            raise EvaluationProvenanceError(
                f"forecast {forecast.id!r} has unsupported phase {forecast.phase!r}"
            ) from exc
        if phase not in _EVALUATED_AGENT_PHASES:
            raise EvaluationProvenanceError(
                f"forecast {forecast.id!r} has non-evaluable phase {phase.value!r}"
            )
        if agent_run.agent_id not in agent_ids:
            raise EvaluationProvenanceError(
                f"forecast {forecast.id!r} belongs to unmanifested agent {agent_run.agent_id!r}"
            )
        grouped.setdefault((agent_run.agent_id, phase), []).append((forecast, agent_run))

    records: list[tuple[EvaluationRecordV2, _EvaluationSource]] = []
    for agent_id in agent_ids:
        for phase in _EVALUATED_AGENT_PHASES:
            candidates = grouped.get((agent_id, phase), [])
            stage = stages.get(_FORECAST_STAGE_BY_PHASE[phase])
            timestamp = _completed_stage_timestamp(stage)
            probability: float | None = None
            explicit_exclusion: EvaluationExclusionReason | None = None
            detail: str | None = None
            source_id: str | None = None
            if len(candidates) == 1:
                forecast, agent_run = candidates[0]
                probability = forecast.probability
                source_id = forecast.id
                detail = _forecast_integrity_issue(
                    session,
                    forecast,
                    agent_run,
                    expected_agent_id=agent_id,
                    expected_phase=phase,
                )
                if detail is not None:
                    explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
            elif len(candidates) > 1:
                explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
                detail = "The run contains duplicate forecasts for this manifested target."

            stage_issue = _stage_integrity_issue(stage)
            if explicit_exclusion is None and stage_issue is not None:
                explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
                detail = stage_issue
            seal_issue = _price_seal_issue(
                phase=phase,
                target_timestamp=timestamp,
                reveal_timestamp=reveal_timestamp,
            )
            if explicit_exclusion is None and seal_issue is not None:
                explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
                detail = seal_issue
            source = _EvaluationSource(
                source_type="agent_forecast",
                source_id=source_id,
                source_stage_id=stage.id if stage is not None else None,
                derivation={
                    "agent_id": agent_id,
                    "phase": phase.value,
                    "candidates": [
                        _forecast_source(forecast, agent_run) for forecast, agent_run in candidates
                    ],
                    "stage": _stage_source(stage),
                    "forecast_reveal_timestamp": _utc_iso_or_none(reveal_timestamp),
                },
            )
            record = evaluate_target_v2(
                run_id=run.id,
                market_ticker=outcome.market_ticker,
                target_kind=EvaluationTargetKind.AGENT,
                agent_id=agent_id,
                phase=phase,
                probability=probability,
                target_timestamp=timestamp,
                outcome=outcome,
                outcome_observation_id=outcome_observation_id,
                evaluated_at=evaluated_at,
                cohort=cohort,
                explicit_exclusion=explicit_exclusion,
                exclusion_detail=detail,
            )
            records.append((record, source))
    return tuple(records)


def _forecast_integrity_issue(
    session: Session,
    forecast: ForecastRow,
    agent_run: AgentRunRow,
    *,
    expected_agent_id: str,
    expected_phase: ForecastPhase,
) -> str | None:
    if forecast.phase != agent_run.phase or forecast.phase != expected_phase.value:
        return "Forecast and agent-run phase provenance disagree."
    if agent_run.agent_id != expected_agent_id:
        return "Forecast agent provenance does not match the manifested target."
    if forecast.locked != 1:
        return "The persisted forecast was not locked."
    try:
        payload = ForecastEstimate.model_validate(forecast.payload)
    except ValueError:
        return "The persisted forecast payload is invalid."
    if (
        payload.forecast_id != forecast.id
        or payload.agent_id != expected_agent_id
        or payload.phase is not expected_phase
        or payload.probability != forecast.probability
        or not payload.locked
    ):
        return "Forecast columns disagree with the immutable payload."
    if payload.generation_mode.value != agent_run.generation_mode:
        return "Forecast generation mode disagrees with its agent-run trace."
    if payload.llm_call_sequence != agent_run.llm_call_sequence:
        return "Forecast LLM call identity disagrees with its agent-run trace."
    if sha256_json(_json_value(forecast.payload)) != agent_run.output_hash:
        return "Forecast output hash does not match the persisted payload."
    if payload.generation_mode is GenerationMode.LLM:
        if payload.llm_call_sequence is None:
            return "LLM forecast has no observed LLM call sequence."
        call = session.get(LLMCallRow, (forecast.run_id, payload.llm_call_sequence))
        if (
            call is None
            or call.status != "completed"
            or call.model != agent_run.model
            or call.metadata_json.get("agent_id") != expected_agent_id
            or call.metadata_json.get("phase") != expected_phase.value
        ):
            return "LLM forecast does not match its observed provider call."
    return None


def _derive_aggregate_evaluation(
    session: Session,
    run: ForecastRunRow,
    *,
    phase: ForecastPhase,
    stage_name: str,
    target_kind: EvaluationTargetKind,
    outcome: MarketOutcome,
    outcome_observation_id: str,
    evaluated_at: datetime,
    cohort: EvaluationCohortIdentity,
    stages: Mapping[str, RunStageRow],
    reveal_timestamp: datetime | None,
) -> tuple[EvaluationRecordV2, _EvaluationSource]:
    candidates = tuple(
        session.scalars(
            select(AggregationRow)
            .where(
                AggregationRow.run_id == run.id,
                AggregationRow.phase == phase.value,
            )
            .order_by(AggregationRow.id)
        )
    )
    stage = stages.get(stage_name)
    timestamp = _completed_stage_timestamp(stage)
    probability: float | None = None
    explicit_exclusion: EvaluationExclusionReason | None = None
    detail: str | None = None
    source_id: str | None = None
    if len(candidates) == 1:
        probability = candidates[0].probability
        source_id = str(candidates[0].id)
        integrity_issue = _aggregation_integrity_issue(
            candidates[0],
            stage,
            expected_phase=phase,
        )
        if integrity_issue is not None:
            explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
            detail = integrity_issue
    elif len(candidates) > 1:
        explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
        detail = "The run contains duplicate aggregations for this target."

    stage_issue = _stage_integrity_issue(stage)
    if explicit_exclusion is None and stage_issue is not None:
        explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
        detail = stage_issue
    seal_issue = _price_seal_issue(
        phase=phase,
        target_timestamp=timestamp,
        reveal_timestamp=reveal_timestamp,
    )
    if explicit_exclusion is None and seal_issue is not None:
        explicit_exclusion = EvaluationExclusionReason.UPSTREAM_EXCLUDED
        detail = seal_issue
    source = _EvaluationSource(
        source_type="aggregation",
        source_id=source_id,
        source_stage_id=stage.id if stage is not None else None,
        derivation={
            "phase": phase.value,
            "aggregations": [_aggregation_source(row) for row in candidates],
            "stage": _stage_source(stage),
            "forecast_reveal_timestamp": _utc_iso_or_none(reveal_timestamp),
        },
    )
    record = evaluate_target_v2(
        run_id=run.id,
        market_ticker=outcome.market_ticker,
        target_kind=target_kind,
        probability=probability,
        target_timestamp=timestamp,
        outcome=outcome,
        outcome_observation_id=outcome_observation_id,
        evaluated_at=evaluated_at,
        cohort=cohort,
        explicit_exclusion=explicit_exclusion,
        exclusion_detail=detail,
    )
    return record, source


def _completed_stage_timestamp(stage: RunStageRow | None) -> datetime | None:
    if stage is None or stage.status != StageStatus.COMPLETED.value or stage.completed_at is None:
        return None
    return _stored_utc(stage.completed_at)


def _aggregation_integrity_issue(
    aggregation: AggregationRow,
    stage: RunStageRow | None,
    *,
    expected_phase: ForecastPhase,
) -> str | None:
    if aggregation.payload is None:
        return "The aggregation predates exact immutable payload persistence."
    try:
        payload = AggregationResult.model_validate(aggregation.payload)
    except ValueError:
        return "The persisted aggregation payload is invalid."
    if (
        payload.phase is not expected_phase
        or aggregation.phase != expected_phase.value
        or payload.method != aggregation.method
        or payload.probability != aggregation.probability
        or payload.interval_lower != aggregation.interval_lower
        or payload.interval_upper != aggregation.interval_upper
        or payload.weights != aggregation.weights
        or payload.diagnostics != aggregation.diagnostics
    ):
        return "Aggregation columns disagree with the immutable payload."
    if stage is None or stage.output_hash is None:
        return "The aggregation has no stage output hash."
    if sha256_json(_json_value(aggregation.payload)) != stage.output_hash:
        return "Aggregation stage output hash does not match its payload."
    return None


def _stage_integrity_issue(stage: RunStageRow | None) -> str | None:
    if stage is not None and stage.status != StageStatus.COMPLETED.value:
        return f"Source stage {stage.name!r} ended with status {stage.status!r}."
    return None


def _price_seal_issue(
    *,
    phase: ForecastPhase,
    target_timestamp: datetime | None,
    reveal_timestamp: datetime | None,
) -> str | None:
    if reveal_timestamp is None and phase is ForecastPhase.MARKET_AWARE:
        return "Price-exposed target has no forecast reveal provenance."
    if target_timestamp is None or reveal_timestamp is None:
        return None
    if phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
        if target_timestamp > reveal_timestamp:
            return "Blind target was completed after the forecast price reveal."
    elif phase is ForecastPhase.MARKET_AWARE and target_timestamp < reveal_timestamp:
        return "Price-exposed target was completed before the forecast price reveal."
    return None


def _stage_source(stage: RunStageRow | None) -> JsonValue:
    if stage is None:
        return None
    return {
        "id": stage.id,
        "name": stage.name,
        "status": stage.status,
        "input_hash": stage.input_hash,
        "output_hash": stage.output_hash,
        "retry_count": stage.retry_count,
        "started_at": _utc_iso_or_none(stage.started_at),
        "completed_at": _utc_iso_or_none(stage.completed_at),
        "duration_ms": stage.duration_ms,
        "error_type": stage.error_type,
        "error_message": stage.error_message,
    }


def _forecast_source(
    forecast: ForecastRow,
    agent_run: AgentRunRow,
) -> dict[str, JsonValue]:
    return {
        "forecast_id": forecast.id,
        "phase": forecast.phase,
        "probability": forecast.probability,
        "locked": forecast.locked,
        "payload": _json_value(forecast.payload),
        "agent_run": {
            "id": agent_run.id,
            "agent_id": agent_run.agent_id,
            "phase": agent_run.phase,
            "generation_mode": agent_run.generation_mode,
            "llm_call_sequence": agent_run.llm_call_sequence,
            "agent_spec_hash": agent_run.agent_spec_hash,
            "input_hash": agent_run.input_hash,
            "output_hash": agent_run.output_hash,
            "model": agent_run.model,
            "latency_ms": agent_run.latency_ms,
        },
    }


def _aggregation_source(row: AggregationRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "phase": row.phase,
        "method": row.method,
        "probability": row.probability,
        "interval_lower": row.interval_lower,
        "interval_upper": row.interval_upper,
        "weights": _json_value(row.weights),
        "diagnostics": _json_value(row.diagnostics),
        "payload": _json_value(row.payload),
    }


def _market_reveal_source(row: MarketRevealRow) -> dict[str, JsonValue]:
    return {
        "id": row.id,
        "purpose": row.purpose,
        "revealed_at": _utc_iso_or_none(row.revealed_at),
        "yes_bid": row.yes_bid,
        "yes_ask": row.yes_ask,
        "no_bid": row.no_bid,
        "no_ask": row.no_ask,
        "depth": row.depth,
        "spread": row.spread,
        "payload": _json_value(row.payload),
    }


def _utc_iso_or_none(value: datetime | None) -> str | None:
    return _stored_utc(value).isoformat() if value is not None else None


def _evaluation_derivation(
    record: EvaluationRecordV2,
    source: _EvaluationSource,
) -> _EvaluationDerivation:
    source_payload: dict[str, JsonValue] = {
        "source_type": source.source_type,
        "source_id": source.source_id,
        "source_stage_id": source.source_stage_id,
        "source": source.derivation,
    }
    record_payload = cast(
        dict[str, JsonValue],
        record.model_dump(mode="json"),
    )
    immutable_record_payload = dict(record_payload)
    immutable_record_payload.pop("evaluated_at")
    derivation_payload: dict[str, JsonValue] = {
        "record": immutable_record_payload,
        "source": source_payload,
    }
    return _EvaluationDerivation(
        source_payload=source_payload,
        source_hash=sha256_json(source_payload),
        derivation_payload=derivation_payload,
        derivation_hash=sha256_json(derivation_payload),
    )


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

    def count_market_runs(self, market_ticker: str) -> int:
        count = self._session.scalar(
            select(func.count(ForecastRunRow.id)).where(
                or_(
                    ForecastRunRow.market_ticker == market_ticker,
                    ForecastRunRow.requested_market == market_ticker,
                )
            )
        )
        return int(count or 0)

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
            select(EvaluationRecordRow)
            .where(EvaluationRecordRow.run_id == run_id)
            .order_by(EvaluationRecordRow.target_id, EvaluationRecordRow.id)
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
            "research_tasks": [_research_task_row_payload(task) for task in research_tasks],
            "tool_calls": [_tool_call_row_payload(row) for row in tool_calls],
            "llm_calls": [_llm_call_row_payload(row) for row in llm_calls],
            "policy_decisions": [_policy_decision_row_payload(row) for row in policy_decisions],
            "outcome": _outcome_row_payload(outcome) if outcome is not None else None,
            "evaluations": [_evaluation_record_row_payload(row) for row in evaluations],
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
            select(EvaluationRecordRow)
            .where(EvaluationRecordRow.run_id == run_id)
            .order_by(EvaluationRecordRow.target_id, EvaluationRecordRow.id)
        )
        return tuple(_evaluation_record_row_payload(row) for row in rows)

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
        evaluation_count = self._count(EvaluationRecordRow.run_id == run.id)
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
        triage=result.triage,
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
    if checkpoint.triage is not None:
        outputs["triage"] = checkpoint.triage.model_dump(mode="json")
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
            forecast.model_dump(mode="json") for forecast in checkpoint.market_aware_revisions
        ]
    if checkpoint.final_aggregation is not None:
        outputs["final_aggregation"] = checkpoint.final_aggregation.model_dump(mode="json")
    if checkpoint.recommendation is not None:
        outputs["recommendation"] = checkpoint.recommendation.model_dump(mode="json")
    if checkpoint.decision_market_reveal is not None:
        outputs["recommendation_market_refresh"] = checkpoint.decision_market_reveal.model_dump(
            mode="json"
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
        decided_at=_stored_utc(row.decided_at),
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
        resolved_at=_stored_utc(row.resolved_at),
        decided_at=_stored_utc(row.decided_at),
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


def _operation_projection_snapshot_payload(row: OperationRow) -> dict[str, JsonValue]:
    return {
        "action": _PROJECTION_SNAPSHOT_ACTION,
        "projection": {
            "kind": row.kind,
            "idempotency_key": row.idempotency_key,
            "request_hash": row.request_hash,
            "result_hash": row.result_hash,
            "status": row.status,
            "run_id": row.run_id,
            "current_stage": row.current_stage,
            "created_at": utc_iso_or_none(row.created_at),
            "started_at": utc_iso_or_none(row.started_at),
            "completed_at": utc_iso_or_none(row.completed_at),
            "cancel_requested_at": utc_iso_or_none(row.cancel_requested_at),
            "error_type": row.error_type,
            "error_message": row.error_message,
            "acknowledged_at": utc_iso_or_none(row.acknowledged_at),
            "retry_of_operation_id": row.retry_of_operation_id,
            "retried_by_operation_id": None,
        },
    }


def _derive_operation_projection(
    operation_id: str,
    rows: Sequence[OperationEventRow],
) -> _OperationProjection:
    snapshots = tuple(
        (index, row)
        for index, row in enumerate(rows)
        if isinstance(row.payload, dict)
        and row.payload.get("action") == _PROJECTION_SNAPSHOT_ACTION
    )
    if len(snapshots) != 1:
        raise OperationStateError(
            f"operation {operation_id!r} must have exactly one canonical projection snapshot"
        )
    snapshot_index, snapshot_event = snapshots[0]
    projection = _projection_from_snapshot(operation_id, snapshot_event)
    for event in rows[snapshot_index + 1 :]:
        projection = _apply_projection_event(operation_id, projection, event)
    return projection


def _projection_from_snapshot(
    operation_id: str,
    event: OperationEventRow,
) -> _OperationProjection:
    if event.event_kind != OperationEventKind.STATUS.value:
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot is not a status event"
        )
    raw_projection = event.payload.get("projection")
    if not isinstance(raw_projection, dict):
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot payload is invalid"
        )
    projection = cast(dict[str, object], raw_projection)
    try:
        kind = OperationKind(_projection_string(projection, "kind"))
        status = OperationStatus(_projection_string(projection, "status"))
    except ValueError as exc:
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot identity is invalid"
        ) from exc
    if event.operation_status != status.value:
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot status is inconsistent"
        )
    request_hash = _projection_hash(projection, "request_hash", required=True)
    if request_hash is None:
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot request hash is invalid"
        )
    created_at = _projection_datetime(projection, "created_at", required=True)
    if created_at is None:
        raise OperationStateError(
            f"operation {operation_id!r} projection snapshot creation time is invalid"
        )
    result = _OperationProjection(
        kind=kind,
        idempotency_key=_projection_string(projection, "idempotency_key"),
        request_hash=request_hash,
        result_hash=_projection_hash(projection, "result_hash"),
        status=status,
        run_id=_projection_optional_string(projection, "run_id"),
        current_stage=_projection_optional_string(projection, "current_stage"),
        created_at=created_at,
        started_at=_projection_datetime(projection, "started_at"),
        completed_at=_projection_datetime(projection, "completed_at"),
        cancel_requested_at=_projection_datetime(projection, "cancel_requested_at"),
        error_type=_projection_optional_string(projection, "error_type"),
        error_message=_projection_optional_string(projection, "error_message"),
        acknowledged_at=_projection_datetime(projection, "acknowledged_at"),
        retry_of_operation_id=_projection_optional_string(
            projection,
            "retry_of_operation_id",
        ),
        retried_by_operation_id=_projection_optional_string(
            projection,
            "retried_by_operation_id",
        ),
    )
    _validate_projection_shape(operation_id, result)
    return result


def _apply_projection_event(
    operation_id: str,
    projection: _OperationProjection,
    event: OperationEventRow,
) -> _OperationProjection:
    try:
        event_kind = OperationEventKind(event.event_kind)
        event_status = (
            OperationStatus(event.operation_status) if event.operation_status is not None else None
        )
    except ValueError as exc:
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} projection is invalid"
        ) from exc
    if event_status is None:
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} has no operation status"
        )
    if event_kind is OperationEventKind.STAGE:
        if (
            event_status is not projection.status
            or not event.stage_name
            or event.stage_status is None
        ):
            raise OperationStateError(
                f"operation {operation_id!r} event {event.sequence} stage is inconsistent"
            )
        try:
            StageStatus(event.stage_status)
        except ValueError as exc:
            raise OperationStateError(
                f"operation {operation_id!r} event {event.sequence} stage status is invalid"
            ) from exc
        return replace(projection, current_stage=event.stage_name)

    action = event.payload.get("action")
    if action == _RUN_LINKED_ACTION:
        run_id = event.payload.get("run_id")
        if (
            event_status is not projection.status
            or projection.status not in {OperationStatus.RUNNING, OperationStatus.CANCEL_REQUESTED}
            or not isinstance(run_id, str)
            or not run_id
            or (projection.run_id is not None and projection.run_id != run_id)
        ):
            raise OperationStateError(
                f"operation {operation_id!r} event {event.sequence} run link is invalid"
            )
        return replace(projection, run_id=run_id)
    if action == _ACKNOWLEDGED_ACTION:
        if (
            event_status is not projection.status
            or not projection.status.is_terminal
            or projection.acknowledged_at is not None
        ):
            raise OperationStateError(
                f"operation {operation_id!r} event {event.sequence} acknowledgement is invalid"
            )
        return replace(projection, acknowledged_at=_stored_utc(event.created_at))
    if action == _RETRIED_ACTION:
        retried_by = event.payload.get("retried_by_operation_id")
        if (
            event_status is not projection.status
            or not projection.status.is_terminal
            or not isinstance(retried_by, str)
            or not retried_by
            or projection.retried_by_operation_id is not None
        ):
            raise OperationStateError(
                f"operation {operation_id!r} event {event.sequence} retry marker is invalid"
            )
        return replace(projection, retried_by_operation_id=retried_by)
    if action == _INTEGRITY_QUARANTINE_ACTION:
        return _apply_integrity_quarantine_event(operation_id, projection, event)
    if action is not None:
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} action is unknown"
        )
    return _apply_lifecycle_event(operation_id, projection, event_status, event)


def _apply_lifecycle_event(
    operation_id: str,
    projection: _OperationProjection,
    next_status: OperationStatus,
    event: OperationEventRow,
) -> _OperationProjection:
    allowed = {
        OperationStatus.QUEUED: {
            OperationStatus.RUNNING,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
        OperationStatus.RUNNING: {
            OperationStatus.CANCEL_REQUESTED,
            OperationStatus.SUCCEEDED,
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
        OperationStatus.CANCEL_REQUESTED: {
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        },
    }
    if next_status not in allowed.get(projection.status, set()):
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} lifecycle transition is invalid"
        )
    timestamp = _stored_utc(event.created_at)
    started_at = projection.started_at
    completed_at = projection.completed_at
    cancel_requested_at = projection.cancel_requested_at
    error_type = projection.error_type
    error_message = projection.error_message
    result_hash = projection.result_hash
    if next_status is OperationStatus.RUNNING:
        started_at = timestamp
    if next_status is OperationStatus.CANCEL_REQUESTED:
        cancel_requested_at = timestamp
    if next_status is OperationStatus.CANCELLED and projection.status is OperationStatus.QUEUED:
        cancel_requested_at = timestamp
    if next_status.is_terminal:
        completed_at = timestamp
        error_type = None
        error_message = None
        result_hash = None
    if next_status in {
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.INTERRUPTED,
    }:
        result_hash = _event_result_hash(operation_id, event)
    if next_status in {OperationStatus.FAILED, OperationStatus.INTERRUPTED}:
        error_type, error_message = _event_error(operation_id, event)
    result = replace(
        projection,
        status=next_status,
        result_hash=result_hash,
        started_at=started_at,
        completed_at=completed_at,
        cancel_requested_at=cancel_requested_at,
        error_type=error_type,
        error_message=error_message,
    )
    _validate_projection_shape(operation_id, result)
    return result


def _apply_integrity_quarantine_event(
    operation_id: str,
    projection: _OperationProjection,
    event: OperationEventRow,
) -> _OperationProjection:
    error_type, error_message = _event_error(operation_id, event)
    if (
        event.operation_status != OperationStatus.FAILED.value
        or error_type != _OPERATION_INTEGRITY_ERROR_TYPE
    ):
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} quarantine is invalid"
        )
    return replace(
        projection,
        status=OperationStatus.FAILED,
        completed_at=_stored_utc(event.created_at),
        error_type=error_type,
        error_message=error_message,
    )


def _event_error(operation_id: str, event: OperationEventRow) -> tuple[str, str]:
    error_type = event.payload.get("error_type")
    error_message = event.payload.get("error_message")
    if (
        not isinstance(error_type, str)
        or not error_type
        or not isinstance(error_message, str)
        or not error_message
    ):
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} error payload is invalid"
        )
    return error_type, error_message


def _event_result_hash(operation_id: str, event: OperationEventRow) -> str | None:
    if "result_hash" not in event.payload:
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} has no result hash"
        )
    result_hash = event.payload["result_hash"]
    if result_hash is None:
        return None
    if not isinstance(result_hash, str) or not _is_sha256(result_hash):
        raise OperationStateError(
            f"operation {operation_id!r} event {event.sequence} result hash is invalid"
        )
    return result_hash


def _validate_projection_shape(
    operation_id: str,
    projection: _OperationProjection,
) -> None:
    if projection.status is OperationStatus.QUEUED:
        valid = (
            projection.result_hash is None
            and projection.started_at is None
            and projection.completed_at is None
            and projection.cancel_requested_at is None
            and projection.acknowledged_at is None
            and projection.error_type is None
            and projection.error_message is None
        )
    elif projection.status is OperationStatus.RUNNING:
        valid = (
            projection.result_hash is None
            and projection.started_at is not None
            and projection.completed_at is None
            and projection.cancel_requested_at is None
            and projection.acknowledged_at is None
            and projection.error_type is None
            and projection.error_message is None
        )
    elif projection.status is OperationStatus.CANCEL_REQUESTED:
        valid = (
            projection.result_hash is None
            and projection.started_at is not None
            and projection.completed_at is None
            and projection.cancel_requested_at is not None
            and projection.acknowledged_at is None
            and projection.error_type is None
            and projection.error_message is None
        )
    else:
        has_failure = projection.status in {
            OperationStatus.FAILED,
            OperationStatus.INTERRUPTED,
        }
        valid = (
            projection.completed_at is not None
            and (
                projection.status
                in {
                    OperationStatus.SUCCEEDED,
                    OperationStatus.FAILED,
                    OperationStatus.CANCELLED,
                    OperationStatus.INTERRUPTED,
                }
                or projection.result_hash is None
            )
            and ((projection.error_type is not None) == has_failure)
            and ((projection.error_message is not None) == has_failure)
        )
    if not valid:
        raise OperationStateError(
            f"operation {operation_id!r} canonical projection lifecycle is invalid"
        )


def _projection_string(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ValueError(f"projection {key} must be a nonempty string")
    return value


def _projection_optional_string(
    payload: Mapping[str, object],
    key: str,
) -> str | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise OperationStateError(f"projection {key} must be null or a nonempty string")
    return value


def _projection_hash(
    payload: Mapping[str, object],
    key: str,
    *,
    required: bool = False,
) -> str | None:
    value = payload.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str) or not _is_sha256(value):
        raise OperationStateError(f"projection {key} must be a SHA-256 hash")
    return value


def _is_sha256(value: str) -> bool:
    return len(value) == 64 and all(character in "0123456789abcdef" for character in value)


def _projection_datetime(
    payload: Mapping[str, object],
    key: str,
    *,
    required: bool = False,
) -> datetime | None:
    value = payload.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str):
        raise OperationStateError(f"projection {key} must be an ISO timestamp")
    normalized = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise OperationStateError(f"projection {key} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise OperationStateError(f"projection {key} must include a UTC offset")
    return parsed.astimezone(UTC)


def _operation_projection_issue(
    row: OperationRow,
    projection: _OperationProjection,
) -> str | None:
    try:
        stored = _OperationProjection(
            kind=OperationKind(row.kind),
            idempotency_key=row.idempotency_key,
            request_hash=row.request_hash,
            result_hash=row.result_hash,
            status=OperationStatus(row.status),
            run_id=row.run_id,
            current_stage=row.current_stage,
            created_at=_stored_utc(row.created_at),
            started_at=_optional_stored_utc(row.started_at),
            completed_at=_optional_stored_utc(row.completed_at),
            cancel_requested_at=_optional_stored_utc(row.cancel_requested_at),
            error_type=row.error_type,
            error_message=row.error_message,
            acknowledged_at=_optional_stored_utc(row.acknowledged_at),
            retry_of_operation_id=row.retry_of_operation_id,
            retried_by_operation_id=projection.retried_by_operation_id,
        )
    except ValueError:
        return _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE
    return None if stored == projection else _OPERATION_PROJECTION_INTEGRITY_ERROR_MESSAGE


def _projection_is_integrity_quarantined(projection: _OperationProjection) -> bool:
    return (
        projection.status is OperationStatus.FAILED
        and projection.error_type == _OPERATION_INTEGRITY_ERROR_TYPE
    )


def _restore_operation_projection(
    row: OperationRow,
    projection: _OperationProjection,
) -> None:
    row.kind = projection.kind.value
    row.idempotency_key = projection.idempotency_key
    row.request_hash = projection.request_hash
    row.result_hash = projection.result_hash
    row.status = projection.status.value
    row.run_id = projection.run_id
    row.current_stage = projection.current_stage
    row.created_at = projection.created_at
    row.started_at = projection.started_at
    row.completed_at = projection.completed_at
    row.cancel_requested_at = projection.cancel_requested_at
    row.error_type = projection.error_type
    row.error_message = projection.error_message
    row.acknowledged_at = projection.acknowledged_at
    row.retry_of_operation_id = projection.retry_of_operation_id


def _operation_record(row: OperationRow) -> OperationRecord:
    request_hash_matches = _operation_request_hash_matches(row)
    quarantined = (
        row.status == OperationStatus.FAILED.value
        and row.error_type == _OPERATION_INTEGRITY_ERROR_TYPE
    )
    integrity_issue = _operation_integrity_issue(row)
    if integrity_issue is not None and not quarantined:
        raise OperationStateError(
            f"operation {row.id!r} failed its stored integrity check: {integrity_issue}"
        )
    return OperationRecord(
        operation_id=row.id,
        kind=OperationKind(row.kind),
        status=OperationStatus(row.status),
        idempotency_key=row.idempotency_key,
        request=(_json_diagnostics(row.request_payload) if request_hash_matches else {}),
        result=(
            None
            if quarantined
            else _json_diagnostics(row.result_payload)
            if row.result_payload is not None
            else None
        ),
        run_id=row.run_id,
        current_stage=row.current_stage,
        created_at=normalize_utc(row.created_at),
        started_at=_optional_stored_utc(row.started_at),
        completed_at=_optional_stored_utc(row.completed_at),
        cancel_requested_at=_optional_stored_utc(row.cancel_requested_at),
        error_type=row.error_type,
        error_message=row.error_message,
        acknowledged_at=_optional_stored_utc(row.acknowledged_at),
        retry_of_operation_id=row.retry_of_operation_id,
    )


def _operation_record_from_projection(
    row: OperationRow,
    projection: _OperationProjection,
    *,
    current: OperationRecord,
) -> OperationRecord:
    return OperationRecord(
        operation_id=row.id,
        kind=projection.kind,
        status=projection.status,
        idempotency_key=projection.idempotency_key,
        request=current.request,
        result=current.result if projection.result_hash is not None else None,
        run_id=projection.run_id,
        current_stage=projection.current_stage,
        created_at=projection.created_at,
        started_at=projection.started_at,
        completed_at=projection.completed_at,
        cancel_requested_at=projection.cancel_requested_at,
        error_type=projection.error_type,
        error_message=projection.error_message,
        acknowledged_at=projection.acknowledged_at,
        retry_of_operation_id=projection.retry_of_operation_id,
    )


def _operation_request_hash_matches(row: OperationRow) -> bool:
    raw_payload: object = row.request_payload
    if not isinstance(raw_payload, dict):
        return False
    payload = cast(dict[str, JsonValue], raw_payload)
    return sha256_json(payload) == row.request_hash


def _operation_result_hash_matches(row: OperationRow) -> bool:
    if row.result_payload is None:
        return row.result_hash is None
    raw_payload: object = row.result_payload
    if not isinstance(raw_payload, dict):
        return False
    payload = cast(dict[str, JsonValue], raw_payload)
    return sha256_json(payload) == row.result_hash


def _operation_integrity_issue(row: OperationRow) -> str | None:
    if not _operation_request_hash_matches(row):
        return _OPERATION_INTEGRITY_ERROR_MESSAGE
    if not OperationStatus(row.status).is_terminal and (
        row.result_payload is not None or row.result_hash is not None
    ):
        return _OPERATION_RESULT_INTEGRITY_ERROR_MESSAGE
    if not _operation_result_hash_matches(row):
        return _OPERATION_RESULT_INTEGRITY_ERROR_MESSAGE
    return None


def _verify_operation_event_chain(
    operation_id: str,
    rows: Sequence[OperationEventRow],
) -> None:
    previous_hash: str | None = None
    previous_created_at: datetime | None = None
    expected_sequence = 1
    for row in rows:
        if row.operation_id != operation_id or row.sequence != expected_sequence:
            raise OperationStateError(
                f"operation {operation_id!r} event sequence failed its integrity check"
            )
        if not isinstance(row.payload, dict):
            raise OperationStateError(
                f"operation {operation_id!r} event {row.sequence} payload is invalid"
            )
        payload = cast(dict[str, JsonValue], row.payload)
        expected_hash = build_operation_event_hash(
            operation_id=row.operation_id,
            sequence=row.sequence,
            event_kind=row.event_kind,
            operation_status=row.operation_status,
            stage_name=row.stage_name,
            stage_status=row.stage_status,
            payload=payload,
            created_at=row.created_at,
            previous_hash=previous_hash,
        )
        if row.previous_hash != previous_hash or row.event_hash != expected_hash:
            raise OperationStateError(
                f"operation {operation_id!r} event {row.sequence} failed its integrity check"
            )
        created_at = _stored_utc(row.created_at)
        if previous_created_at is not None and created_at < previous_created_at:
            raise OperationStateError(
                f"operation {operation_id!r} event timestamps failed their integrity check"
            )
        previous_hash = row.event_hash
        previous_created_at = created_at
        expected_sequence += 1


def _operation_event_record(row: OperationEventRow) -> OperationEventRecord:
    return OperationEventRecord(
        operation_id=row.operation_id,
        sequence=row.sequence,
        event_kind=OperationEventKind(row.event_kind),
        operation_status=(
            OperationStatus(row.operation_status) if row.operation_status is not None else None
        ),
        stage_name=row.stage_name,
        stage_status=StageStatus(row.stage_status) if row.stage_status is not None else None,
        payload=_json_diagnostics(row.payload),
        created_at=normalize_utc(row.created_at),
        previous_hash=row.previous_hash,
        event_hash=row.event_hash,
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
        "provider_attempt_id": row.provider_attempt_id,
        "tool_id": row.tool_id,
        "phase": row.phase,
        "input_hash": row.input_hash,
        "output_hash": row.output_hash,
        "cached": row.cached,
        "succeeded": row.succeeded,
        "error": row.error,
        "latency_ms": row.latency_ms,
    }


def _llm_call_row_payload(row: LLMCallRow) -> dict[str, JsonValue]:
    return {
        "sequence": row.sequence,
        "provider_attempt_id": row.provider_attempt_id,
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
        "provider_request_count": row.provider_request_count,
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


def _validated_outcome_observation(
    observation: OutcomeObservationInput,
) -> OutcomeObservationRecord:
    _require_nonempty("observation ID", observation.observation_id)
    _require_nonempty("market ticker", observation.market_ticker)
    if len(observation.observation_id) > 160:
        raise ValueError("observation ID must not exceed 160 characters")
    if len(observation.market_ticker) > 128:
        raise ValueError("market ticker must not exceed 128 characters")
    if observation.payload_ticker is not None and len(observation.payload_ticker) > 128:
        raise ValueError("payload ticker must not exceed 128 characters")
    if observation.operation_id is None:
        raise ValueError("new outcome observations require an operation ID")
    _require_nonempty("operation ID", observation.operation_id)
    if len(observation.operation_id) > 64:
        raise ValueError("operation ID must not exceed 64 characters")
    if observation.provider_status is not None and len(observation.provider_status) > 128:
        raise ValueError("provider status must not exceed 128 characters")

    provider = OutcomeProvider(observation.provider)
    endpoint_tier = OutcomeEndpointTier(observation.endpoint_tier)
    fetch_status = OutcomeFetchStatus(observation.fetch_status)
    disposition = OutcomeDisposition(observation.disposition)
    issue = OutcomeObservationIssue(observation.issue) if observation.issue is not None else None
    attempted_at = _require_aware_utc("attempted_at", observation.attempted_at)
    fetched_at = _optional_aware_utc("fetched_at", observation.fetched_at)
    provider_resolved_at = _optional_aware_utc(
        "provider_resolved_at",
        observation.provider_resolved_at,
    )
    if fetched_at is not None and attempted_at > fetched_at:
        raise ValueError("attempted_at must not follow fetched_at")
    if provider_resolved_at is not None and fetched_at is None:
        raise ValueError("provider_resolved_at requires fetched_at")

    http_status = observation.http_status
    if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
        raise ValueError("http_status must be an integer from 100 through 599")
    artifact_hash = observation.payload_artifact_hash
    if artifact_hash is not None:
        _require_sha256("payload_artifact_hash", artifact_hash)

    if fetch_status is OutcomeFetchStatus.FETCH_ERROR:
        if fetched_at is not None or http_status is not None or artifact_hash is not None:
            raise ValueError("fetch_error observations cannot claim an HTTP response")
    else:
        if fetched_at is None or http_status is None or artifact_hash is None:
            raise ValueError(
                "HTTP outcome observations require fetched_at, http_status, and an artifact"
            )
    if fetch_status is OutcomeFetchStatus.FETCHED and not 200 <= cast(int, http_status) < 300:
        raise ValueError("fetched observations require a successful HTTP status")
    if fetch_status is OutcomeFetchStatus.NOT_FOUND and http_status != 404:
        raise ValueError("not_found observations require HTTP 404")
    if fetch_status is OutcomeFetchStatus.HTTP_ERROR and (
        http_status == 404 or (http_status is not None and 200 <= http_status < 300)
    ):
        raise ValueError("http_error observations require a non-success status other than 404")

    expected_dispositions = {
        OutcomeFetchStatus.FETCHED: {
            OutcomeDisposition.ACCEPTED,
            OutcomeDisposition.REJECTED,
            OutcomeDisposition.UNRESOLVED,
        },
        OutcomeFetchStatus.NOT_FOUND: {OutcomeDisposition.NOT_FOUND},
        OutcomeFetchStatus.HTTP_ERROR: {OutcomeDisposition.FETCH_FAILED},
        OutcomeFetchStatus.FETCH_ERROR: {OutcomeDisposition.FETCH_FAILED},
    }
    if disposition not in expected_dispositions[fetch_status]:
        raise ValueError(
            f"disposition {disposition.value!r} is inconsistent with "
            f"fetch status {fetch_status.value!r}"
        )
    expected_transport_issues = {
        OutcomeFetchStatus.NOT_FOUND: OutcomeObservationIssue.NOT_FOUND,
        OutcomeFetchStatus.HTTP_ERROR: OutcomeObservationIssue.HTTP_ERROR,
        OutcomeFetchStatus.FETCH_ERROR: OutcomeObservationIssue.FETCH_ERROR,
    }
    expected_issue = expected_transport_issues.get(fetch_status)
    if expected_issue is not None and issue is not expected_issue:
        raise ValueError(
            f"fetch status {fetch_status.value!r} requires issue {expected_issue.value!r}"
        )
    if fetch_status is OutcomeFetchStatus.FETCHED:
        fetched_issues: dict[
            OutcomeDisposition,
            set[OutcomeObservationIssue | None],
        ] = {
            OutcomeDisposition.ACCEPTED: {None},
            OutcomeDisposition.UNRESOLVED: {
                OutcomeObservationIssue.NOT_FINALIZED,
            },
            OutcomeDisposition.REJECTED: {
                OutcomeObservationIssue.INVALID_PAYLOAD,
                OutcomeObservationIssue.TICKER_MISMATCH,
                OutcomeObservationIssue.INVALID_RESULT,
                OutcomeObservationIssue.INVALID_SETTLEMENT_TIME,
                OutcomeObservationIssue.SETTLEMENT_AFTER_FETCH,
            },
        }
        if issue not in fetched_issues[disposition]:
            raise ValueError(
                f"disposition {disposition.value!r} is inconsistent with issue "
                f"{(issue.value if issue is not None else None)!r}"
            )

    observed_outcome = observation.observed_outcome
    if observed_outcome is not None and type(observed_outcome) is not bool:
        raise ValueError("observed_outcome must use exact binary boolean semantics")
    if disposition is OutcomeDisposition.ACCEPTED:
        if observation.payload_ticker != observation.market_ticker:
            raise ValueError("accepted observations require an exact payload ticker match")
        if observation.provider_status != "finalized":
            raise ValueError("accepted observations require finalized provider status")
        if (
            observed_outcome is None
            or provider_resolved_at is None
            or fetched_at is None
            or issue is not None
        ):
            raise ValueError(
                "accepted observations require outcome, resolution, fetch time, and no issue"
            )
    elif observed_outcome is not None:
        raise ValueError("non-accepted observations cannot carry an observed outcome")
    if disposition is OutcomeDisposition.UNRESOLVED and observation.provider_status == "finalized":
        raise ValueError("unresolved observations cannot claim finalized provider status")

    ticker_mismatch = observation.payload_ticker not in {
        None,
        observation.market_ticker,
    }
    if ticker_mismatch != (issue is OutcomeObservationIssue.TICKER_MISMATCH):
        raise ValueError("payload ticker mismatches must be retained as rejected observations")
    settlement_after_fetch = (
        provider_resolved_at is not None
        and fetched_at is not None
        and provider_resolved_at > fetched_at
    )
    if issue is OutcomeObservationIssue.SETTLEMENT_AFTER_FETCH and not settlement_after_fetch:
        raise ValueError("settlement_after_fetch issue requires a resolution after the fetch")
    if disposition is OutcomeDisposition.ACCEPTED and settlement_after_fetch:
        raise ValueError("accepted observations cannot resolve after their fetch")

    return OutcomeObservationRecord(
        observation_id=observation.observation_id,
        operation_id=observation.operation_id,
        market_ticker=observation.market_ticker,
        payload_ticker=observation.payload_ticker,
        provider=provider,
        endpoint_tier=endpoint_tier,
        attempted_at=attempted_at,
        fetched_at=fetched_at,
        http_status=http_status,
        fetch_status=fetch_status,
        provider_status=observation.provider_status,
        observed_outcome=observed_outcome,
        provider_resolved_at=provider_resolved_at,
        payload_artifact_hash=artifact_hash,
        disposition=disposition,
        issue=issue,
    )


def _outcome_observation_record(row: OutcomeObservationRow) -> OutcomeObservationRecord:
    return OutcomeObservationRecord(
        observation_id=row.id,
        operation_id=row.operation_id,
        market_ticker=row.market_ticker,
        payload_ticker=row.payload_ticker,
        provider=OutcomeProvider(row.provider) if row.provider is not None else None,
        endpoint_tier=(
            OutcomeEndpointTier(row.endpoint_tier) if row.endpoint_tier is not None else None
        ),
        attempted_at=_stored_utc(row.attempted_at),
        fetched_at=_optional_stored_utc(row.fetched_at),
        http_status=row.http_status,
        fetch_status=(
            OutcomeFetchStatus(row.fetch_status) if row.fetch_status is not None else None
        ),
        provider_status=row.provider_status,
        observed_outcome=_optional_binary(row.observed_outcome),
        provider_resolved_at=_optional_stored_utc(row.provider_resolved_at),
        payload_artifact_hash=row.payload_artifact_hash,
        disposition=OutcomeDisposition(row.disposition),
        issue=(OutcomeObservationIssue(row.issue) if row.issue is not None else None),
    )


def _accepted_outcome_record(row: OutcomeRow) -> AcceptedOutcomeRecord:
    return AcceptedOutcomeRecord(
        market_ticker=row.market_ticker,
        outcome=_binary(row.outcome, label="accepted outcome"),
        resolved_at=_stored_utc(row.resolved_at),
        accepted_at=_stored_utc(row.accepted_at),
        accepted_observation_id=row.accepted_observation_id,
    )


def _same_logical_observation(
    left: OutcomeObservationRecord,
    right: OutcomeObservationRecord,
) -> bool:
    return (
        left.operation_id,
        left.market_ticker,
        left.payload_ticker,
        left.provider,
        left.endpoint_tier,
        left.attempted_at,
        left.fetched_at,
        left.http_status,
        left.fetch_status,
        left.provider_status,
        left.observed_outcome,
        left.provider_resolved_at,
        left.payload_artifact_hash,
        left.disposition,
        left.issue,
    ) == (
        right.operation_id,
        right.market_ticker,
        right.payload_ticker,
        right.provider,
        right.endpoint_tier,
        right.attempted_at,
        right.fetched_at,
        right.http_status,
        right.fetch_status,
        right.provider_status,
        right.observed_outcome,
        right.provider_resolved_at,
        right.payload_artifact_hash,
        right.disposition,
        right.issue,
    )


def _require_aware_utc(label: str, value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")
    return value.astimezone(UTC)


def _optional_aware_utc(label: str, value: datetime | None) -> datetime | None:
    return _require_aware_utc(label, value) if value is not None else None


def _stored_utc(value: datetime) -> datetime:
    return normalize_utc(value)


def _optional_stored_utc(value: datetime | None) -> datetime | None:
    return _stored_utc(value) if value is not None else None


def _binary(value: int, *, label: str) -> bool:
    if value not in {0, 1}:
        raise OutcomeConflictError(f"{label} is not exactly binary: {value!r}")
    return bool(value)


def _optional_binary(value: int | None) -> bool | None:
    return _binary(value, label="observed outcome") if value is not None else None


def _outcome_row_payload(row: OutcomeRow) -> dict[str, JsonValue]:
    accepted = _accepted_outcome_record(row)
    return {
        "market_ticker": accepted.market_ticker,
        "resolved_at": accepted.resolved_at.isoformat(),
        "outcome": accepted.outcome,
        "accepted_at": accepted.accepted_at.isoformat(),
        "accepted_observation_id": accepted.accepted_observation_id,
        "settlement_payload": _json_value(row.settlement_payload),
    }


def _evaluation_record_row_payload(row: EvaluationRecordRow) -> dict[str, JsonValue]:
    return cast(
        dict[str, JsonValue],
        _evaluation_record_from_row(row).model_dump(mode="json"),
    )


def _evaluation_record_row(
    record: EvaluationRecordV2,
    *,
    source: _EvaluationSource,
    source_hash: str,
    derivation_hash: str,
    derivation_payload: dict[str, JsonValue],
) -> EvaluationRecordRow:
    _require_nonempty("evaluation source type", source.source_type)
    if len(source.source_type) > 64:
        raise ValueError("evaluation source type must not exceed 64 characters")
    if source.source_id is not None and len(source.source_id) > 160:
        raise ValueError("evaluation source ID must not exceed 160 characters")
    if isinstance(record, ForecastEvaluationV2):
        brier = record.brier_score
        loss = record.log_loss
        bucket = record.calibration_bucket
        exclusion_reason = None
        exclusion_detail = None
    else:
        brier = None
        loss = None
        bucket = None
        exclusion_reason = record.reason.value
        exclusion_detail = record.detail
    return EvaluationRecordRow(
        id=record.evaluation_id,
        derivation_hash=derivation_hash,
        source_hash=source_hash,
        evaluator_version=record.evaluator_version,
        run_id=record.run_id,
        market_ticker=record.market_ticker,
        target_kind=record.target_kind.value,
        target_id=record.target_id,
        agent_id=record.agent_id,
        phase=record.phase.value if record.phase is not None else None,
        status=record.status,
        probability=record.probability,
        outcome=int(record.outcome) if record.outcome is not None else None,
        target_timestamp=record.target_timestamp,
        resolved_at=record.resolved_at,
        outcome_observation_id=record.outcome_observation_id,
        evaluated_at=record.evaluated_at,
        brier_score=brier,
        log_loss=loss,
        calibration_bucket=bucket,
        exclusion_reason=exclusion_reason,
        exclusion_detail=exclusion_detail,
        cohort_id=evaluation_cohort_id(record.cohort),
        manifest_hash=record.cohort.manifest_hash,
        config_hash=record.cohort.config_hash,
        actual_model_fingerprint=record.cohort.actual_model_fingerprint,
        research_quality_status=record.cohort.research_quality_status.value,
        research_quality_version=record.cohort.research_quality_version,
        execution_mode=record.cohort.execution_mode.value,
        domain=record.cohort.domain,
        source_type=source.source_type,
        source_id=source.source_id,
        source_stage_id=source.source_stage_id,
        derivation_json=_json_object(derivation_payload),
        payload=_json_object(record.model_dump(mode="json")),
    )


def _evaluation_record_from_row(row: EvaluationRecordRow) -> EvaluationRecordV2:
    try:
        if row.status == "scored":
            record: EvaluationRecordV2 = ForecastEvaluationV2.model_validate(row.payload)
        elif row.status == "excluded":
            record = EvaluationExclusionV2.model_validate(row.payload)
        else:
            raise ValueError(f"unknown evaluation status {row.status!r}")
    except ValueError as exc:
        raise EvaluationConflictError(
            f"evaluation record {row.id!r} has an invalid immutable payload"
        ) from exc
    _assert_evaluation_record_row_matches_payload(row, record)
    return record


def _assert_evaluation_record_row_matches_payload(
    row: EvaluationRecordRow,
    record: EvaluationRecordV2,
) -> None:
    if isinstance(record, ForecastEvaluationV2):
        brier = record.brier_score
        loss = record.log_loss
        bucket = record.calibration_bucket
        exclusion_reason = None
        exclusion_detail = None
    else:
        brier = None
        loss = None
        bucket = None
        exclusion_reason = record.reason.value
        exclusion_detail = record.detail
    expected_values: tuple[tuple[str, object, object], ...] = (
        ("ID", row.id, record.evaluation_id),
        ("version", row.evaluator_version, record.evaluator_version),
        ("run", row.run_id, record.run_id),
        ("market", row.market_ticker, record.market_ticker),
        ("target kind", row.target_kind, record.target_kind.value),
        ("target ID", row.target_id, record.target_id),
        ("agent", row.agent_id, record.agent_id),
        ("phase", row.phase, record.phase.value if record.phase is not None else None),
        ("status", row.status, record.status),
        ("probability", row.probability, record.probability),
        ("outcome", row.outcome, int(record.outcome) if record.outcome is not None else None),
        ("observation", row.outcome_observation_id, record.outcome_observation_id),
        ("Brier score", row.brier_score, brier),
        ("log loss", row.log_loss, loss),
        (
            "calibration bucket",
            row.calibration_bucket,
            bucket,
        ),
        (
            "exclusion reason",
            row.exclusion_reason,
            exclusion_reason,
        ),
        ("exclusion detail", row.exclusion_detail, exclusion_detail),
        ("cohort ID", row.cohort_id, evaluation_cohort_id(record.cohort)),
        ("manifest hash", row.manifest_hash, record.cohort.manifest_hash),
        ("config hash", row.config_hash, record.cohort.config_hash),
        (
            "model fingerprint",
            row.actual_model_fingerprint,
            record.cohort.actual_model_fingerprint,
        ),
        (
            "quality status",
            row.research_quality_status,
            record.cohort.research_quality_status.value,
        ),
        (
            "quality version",
            row.research_quality_version,
            record.cohort.research_quality_version,
        ),
        ("execution mode", row.execution_mode, record.cohort.execution_mode.value),
        ("domain", row.domain, record.cohort.domain),
    )
    for label, stored, expected in expected_values:
        if stored != expected:
            raise EvaluationConflictError(
                f"evaluation record {row.id!r} {label} column disagrees with payload"
            )
    datetime_values = (
        ("target timestamp", row.target_timestamp, record.target_timestamp),
        ("resolved timestamp", row.resolved_at, record.resolved_at),
        ("evaluation timestamp", row.evaluated_at, record.evaluated_at),
    )
    for label, stored, expected in datetime_values:
        normalized = _optional_stored_utc(stored)
        expected_normalized = _optional_stored_utc(expected)
        if normalized != expected_normalized:
            raise EvaluationConflictError(
                f"evaluation record {row.id!r} {label} column disagrees with payload"
            )
    derivation = _json_value(row.derivation_json)
    if not isinstance(derivation, dict):
        raise EvaluationConflictError(f"evaluation record {row.id!r} has invalid derivation JSON")
    source = derivation.get("source")
    immutable_payload = cast(
        dict[str, JsonValue],
        record.model_dump(mode="json"),
    )
    immutable_payload = dict(immutable_payload)
    immutable_payload.pop("evaluated_at")
    if derivation.get("record") != immutable_payload:
        raise EvaluationConflictError(
            f"evaluation record {row.id!r} derivation disagrees with payload"
        )
    if sha256_json(derivation) != row.derivation_hash:
        raise EvaluationConflictError(f"evaluation record {row.id!r} derivation hash is invalid")
    if not isinstance(source, dict) or sha256_json(source) != row.source_hash:
        raise EvaluationConflictError(f"evaluation record {row.id!r} source hash is invalid")


def _verify_existing_evaluation_record(
    row: EvaluationRecordRow,
    candidate: EvaluationRecordV2,
    *,
    source: _EvaluationSource,
    source_hash: str,
    derivation_hash: str,
    derivation_payload: dict[str, JsonValue],
) -> EvaluationRecordV2:
    stored = _evaluation_record_from_row(row)
    candidate_payload = cast(
        dict[str, JsonValue],
        candidate.model_dump(mode="json"),
    )
    stored_payload = cast(
        dict[str, JsonValue],
        stored.model_dump(mode="json"),
    )
    candidate_payload = dict(candidate_payload)
    stored_payload = dict(stored_payload)
    candidate_payload.pop("evaluated_at")
    stored_payload.pop("evaluated_at")
    if (
        row.derivation_hash != derivation_hash
        or row.source_hash != source_hash
        or _json_value(row.derivation_json) != derivation_payload
        or row.source_type != source.source_type
        or row.source_id != source.source_id
        or row.source_stage_id != source.source_stage_id
        or stored_payload != candidate_payload
    ):
        raise EvaluationConflictError(
            f"evaluation {candidate.evaluation_id!r} already exists with a "
            "different immutable derivation"
        )
    return stored


def _config_snapshot_row_payload(row: ConfigSnapshotRow) -> dict[str, JsonValue]:
    return {
        "hash": row.hash,
        "payload": _verified_config_snapshot_payload(row),
        "created_at": _iso_or_none(row.created_at),
    }


def _verified_config_snapshot_payload(
    row: ConfigSnapshotRow,
) -> dict[str, JsonValue]:
    if not isinstance(row.payload, dict):
        raise ValueError(f"config snapshot {row.hash!r} failed its stored integrity check")
    payload = cast(dict[str, JsonValue], row.payload)
    if build_config_hash(payload) != row.hash:
        raise ValueError(f"config snapshot {row.hash!r} failed its stored integrity check")
    return payload


def _iso_or_none(value: datetime | None) -> str | None:
    return utc_iso_or_none(value)


def _json_value(value: object) -> JsonValue:
    return cast(JsonValue, value)


def _json_object(value: object) -> dict[str, object]:
    return cast(dict[str, object], value)


def _json_diagnostics(value: object) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], value)


def _require_nonempty(label: str, value: str) -> None:
    if not value.strip():
        raise ValueError(f"{label} must not be empty")


def _require_sha256(label: str, value: str) -> None:
    if (
        len(value) != 64
        or value.casefold() != value
        or any(character not in "0123456789abcdef" for character in value)
    ):
        raise ValueError(f"{label} must be a lowercase SHA-256 digest")


def _validate_outcome_query_limit(limit: int) -> None:
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("limit must be an integer from 1 through 100")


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
        outcome_exists = exists().where(OutcomeRow.market_ticker == ForecastRunRow.market_ticker)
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
        missing_recommendation = ~exists().where(RecommendationRow.run_id == ForecastRunRow.id)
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
