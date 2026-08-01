from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, Field

from oracle.api.trading_schemas import TradingStatusPayload
from oracle.core.types import JsonValue, OracleModel
from oracle.evaluation.backtest import BacktestSummary
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeObservationIssue,
    OutcomeProvider,
)
from oracle.persistence.repositories import (
    AcceptedOutcomeRecord,
    OperationDetailRecord,
    OperationEventRecord,
    OperationRecord,
    OutcomeObservationRecord,
    OutcomeStatusRecord,
)
from oracle.services.preflight import ForecastPreflight
from oracle.services.replay import ReplayCatalogEntry, ReplayPreflight


class ReadinessCheckPayload(OracleModel):
    id: str
    label: str
    status: Literal["ready", "warning", "blocked"]
    detail: str
    action: str | None = None


class SystemPathPayload(OracleModel):
    id: str
    label: str
    path: str
    origin: Literal["workspace", "packaged", "explicit"]


class SystemContextPayload(OracleModel):
    workspace: str
    state_paths: tuple[SystemPathPayload, ...]
    config_sources: tuple[SystemPathPayload, ...]


class ReadinessPayload(OracleModel):
    status: Literal["ready", "degraded", "blocked"]
    version: str
    checked_at: AwareDatetime
    checks: tuple[ReadinessCheckPayload, ...]
    csrf_token: str
    runtime: SystemContextPayload | None = None
    trading: TradingStatusPayload | None = None


class ForecastStartRequest(OracleModel):
    market: str = Field(min_length=1, max_length=512)
    config_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    authorization_fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    preflight_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    idempotency_key: str = Field(min_length=8, max_length=128)
    confirm_live_cost: bool


class ForecastPreflightRequest(OracleModel):
    market: str = Field(min_length=1, max_length=512)


class ForecastPreflightPayload(ForecastPreflight):
    preflight_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class OperationRetryRequest(OracleModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    confirm_live_cost: bool
    config_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    authorization_fingerprint: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )
    preflight_hash: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{64}$",
    )


class OutcomeSyncRequest(OracleModel):
    idempotency_key: str = Field(min_length=8, max_length=128)
    limit: int = Field(default=100, ge=1, le=100, strict=True)


class ReplayPreflightRequest(OracleModel):
    catalog_id: str = Field(min_length=1, max_length=256)


class ReplayStartRequest(OracleModel):
    catalog_id: str = Field(min_length=1, max_length=256)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    idempotency_key: str = Field(min_length=8, max_length=128)


class OperationPayload(OracleModel):
    id: str
    kind: str
    status: str
    current_stage: str | None
    run_id: str | None
    market: str | None
    created_at: AwareDatetime
    started_at: AwareDatetime | None
    completed_at: AwareDatetime | None
    error_type: str | None
    error_message: str | None
    acknowledged_at: AwareDatetime | None
    retry_of_operation_id: str | None

    @classmethod
    def from_record(cls, record: OperationRecord) -> OperationPayload:
        market = record.request.get("market")
        return cls(
            id=record.operation_id,
            kind=record.kind.value,
            status=record.status.value,
            current_stage=record.current_stage,
            run_id=record.run_id,
            market=market if isinstance(market, str) else None,
            created_at=record.created_at,
            started_at=record.started_at,
            completed_at=record.completed_at,
            error_type=record.error_type,
            error_message=record.error_message,
            acknowledged_at=record.acknowledged_at,
            retry_of_operation_id=record.retry_of_operation_id,
        )


class OperationListPayload(OracleModel):
    operations: tuple[OperationPayload, ...]
    total: int = Field(ge=0)
    limit: int = Field(ge=1, le=500)
    offset: int = Field(ge=0)
    snapshot_at: AwareDatetime


class OperationEventPayload(OracleModel):
    sequence: int
    operation_id: str
    kind: str
    status: str | None
    stage: str | None
    stage_status: str | None
    payload: dict[str, JsonValue]
    message: str | None
    created_at: AwareDatetime

    @classmethod
    def from_record(cls, record: OperationEventRecord) -> OperationEventPayload:
        return cls(
            sequence=record.sequence,
            operation_id=record.operation_id,
            kind=f"operation.{record.event_kind.value}",
            status=(record.operation_status.value if record.operation_status is not None else None),
            stage=record.stage_name,
            stage_status=(record.stage_status.value if record.stage_status is not None else None),
            payload=_sanitize_payload(record.payload),
            message=_event_message(record),
            created_at=record.created_at,
        )


class OperationAcknowledgementPayload(OracleModel):
    acknowledged: bool
    acknowledged_at: AwareDatetime | None


class OperationLineagePayload(OracleModel):
    root_operation_id: str
    retry_of_operation_id: str | None
    retried_by_operation_id: str | None
    attempt: int = Field(ge=1)


class OperationDetailPayload(OperationPayload):
    request: dict[str, JsonValue]
    result: dict[str, JsonValue] | None
    events: tuple[OperationEventPayload, ...]
    acknowledgement: OperationAcknowledgementPayload
    lineage: OperationLineagePayload

    @classmethod
    def from_detail(cls, detail: OperationDetailRecord) -> OperationDetailPayload:
        record = detail.operation
        market = record.request.get("market")
        return cls(
            id=record.operation_id,
            kind=record.kind.value,
            status=record.status.value,
            current_stage=record.current_stage,
            run_id=record.run_id,
            market=market if isinstance(market, str) else None,
            created_at=record.created_at,
            started_at=record.started_at,
            completed_at=record.completed_at,
            error_type=record.error_type,
            error_message=record.error_message,
            acknowledged_at=record.acknowledged_at,
            retry_of_operation_id=record.retry_of_operation_id,
            request=_sanitize_payload(record.request),
            result=(_sanitize_payload(record.result) if record.result is not None else None),
            events=tuple(OperationEventPayload.from_record(event) for event in detail.events),
            acknowledgement=OperationAcknowledgementPayload(
                acknowledged=record.acknowledged_at is not None,
                acknowledged_at=record.acknowledged_at,
            ),
            lineage=OperationLineagePayload(
                root_operation_id=detail.lineage.root_operation_id,
                retry_of_operation_id=detail.lineage.retry_of_operation_id,
                retried_by_operation_id=detail.lineage.retried_by_operation_id,
                attempt=detail.lineage.attempt,
            ),
        )


class ForecastStartPayload(OracleModel):
    operation: OperationPayload


class OperationRetryPayload(OracleModel):
    operation: OperationPayload


class OutcomeSyncPayload(OracleModel):
    operation: OperationPayload


class ReplayCatalogPayload(OracleModel):
    datasets: tuple[ReplayCatalogEntry, ...]


class ReplayPreflightPayload(OracleModel):
    preflight: ReplayPreflight


class ReplayStartPayload(OracleModel):
    operation: OperationPayload


class ReplaySummaryPayload(OracleModel):
    operation_id: str = Field(min_length=1, max_length=64)
    summary_artifact_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    summary: BacktestSummary


class AcceptedOutcomePayload(OracleModel):
    market_ticker: str
    outcome: bool
    resolved_at: AwareDatetime
    accepted_at: AwareDatetime
    accepted_observation_id: str

    @classmethod
    def from_record(cls, record: AcceptedOutcomeRecord) -> AcceptedOutcomePayload:
        return cls(
            market_ticker=record.market_ticker,
            outcome=record.outcome,
            resolved_at=record.resolved_at,
            accepted_at=record.accepted_at,
            accepted_observation_id=record.accepted_observation_id,
        )


class OutcomeObservationPayload(OracleModel):
    id: str
    operation_id: str | None
    market_ticker: str
    payload_ticker: str | None
    provider: OutcomeProvider | None
    endpoint_tier: OutcomeEndpointTier | None
    attempted_at: AwareDatetime
    fetched_at: AwareDatetime | None
    http_status: int | None
    fetch_status: OutcomeFetchStatus | None
    provider_status: str | None
    observed_outcome: bool | None
    provider_resolved_at: AwareDatetime | None
    payload_artifact_hash: str | None
    disposition: OutcomeDisposition
    issue: OutcomeObservationIssue | None

    @classmethod
    def from_record(cls, record: OutcomeObservationRecord) -> OutcomeObservationPayload:
        return cls(
            id=record.observation_id,
            operation_id=record.operation_id,
            market_ticker=record.market_ticker,
            payload_ticker=record.payload_ticker,
            provider=record.provider,
            endpoint_tier=record.endpoint_tier,
            attempted_at=record.attempted_at,
            fetched_at=record.fetched_at,
            http_status=record.http_status,
            fetch_status=record.fetch_status,
            provider_status=record.provider_status,
            observed_outcome=record.observed_outcome,
            provider_resolved_at=record.provider_resolved_at,
            payload_artifact_hash=record.payload_artifact_hash,
            disposition=record.disposition,
            issue=record.issue,
        )


class OutcomeMarketStatusPayload(OracleModel):
    market_ticker: str
    accepted: AcceptedOutcomePayload | None
    latest_observation: OutcomeObservationPayload | None
    observation_count: int = Field(ge=0)

    @classmethod
    def from_record(cls, record: OutcomeStatusRecord) -> OutcomeMarketStatusPayload:
        return cls(
            market_ticker=record.market_ticker,
            accepted=(
                AcceptedOutcomePayload.from_record(record.accepted)
                if record.accepted is not None
                else None
            ),
            latest_observation=(
                OutcomeObservationPayload.from_record(record.latest_observation)
                if record.latest_observation is not None
                else None
            ),
            observation_count=record.observation_count,
        )


class OutcomeStatusListPayload(OracleModel):
    markets: tuple[OutcomeMarketStatusPayload, ...]
    limit: int = Field(ge=1, le=100)
    offset: int = Field(ge=0)


class OutcomeHistoryPayload(OracleModel):
    observations: tuple[OutcomeObservationPayload, ...]
    market_ticker: str | None
    operation_id: str | None
    limit: int = Field(ge=1, le=100)
    offset: int = Field(ge=0)


class RunListPayload(OracleModel):
    runs: tuple[dict[str, JsonValue], ...]
    total: int
    limit: int
    offset: int


def _event_message(record: OperationEventRecord) -> str | None:
    if record.event_kind.value == "stage" and record.stage_status is not None:
        return record.stage_status.value
    action = record.payload.get("action")
    if isinstance(action, str):
        return action
    error_message = record.payload.get("error_message")
    return error_message if isinstance(error_message, str) else None


_SENSITIVE_PAYLOAD_KEYS = {
    "api_key",
    "authorization",
    "cookie",
    "credential",
    "password",
    "secret",
    "set_cookie",
    "token",
}
_SENSITIVE_PAYLOAD_SUFFIXES = (
    "_api_key",
    "_credential",
    "_password",
    "_secret",
    "_token",
)


def _sanitize_payload(payload: dict[str, JsonValue]) -> dict[str, JsonValue]:
    return {
        key: "<redacted>" if _is_sensitive_key(key) else _sanitize_value(value)
        for key, value in payload.items()
    }


def _sanitize_value(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        return _sanitize_payload(value)
    if isinstance(value, list):
        return [_sanitize_value(item) for item in value]
    return value


def _is_sensitive_key(key: str) -> bool:
    normalized = key.casefold().replace("-", "_")
    if normalized.endswith(("_env", "_fingerprint")):
        return False
    compact = "".join(character for character in normalized if character.isalnum())
    authorization_like = (
        "authorization" in compact
        or compact in {"auth", "authentication"}
        or normalized.startswith("auth_")
        or normalized.endswith("_auth")
        or (
            compact.startswith("auth")
            and compact.endswith(("credential", "header", "key", "password", "secret", "token"))
        )
    )
    compact_suffixes = (
        "apikey",
        "authtoken",
        "credential",
        "password",
        "secret",
        "token",
    )
    return (
        authorization_like
        or normalized in _SENSITIVE_PAYLOAD_KEYS
        or normalized.endswith(_SENSITIVE_PAYLOAD_SUFFIXES)
        or compact.endswith(compact_suffixes)
    )
