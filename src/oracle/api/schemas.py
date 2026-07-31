from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import Field

from oracle.core.types import JsonValue, OracleModel
from oracle.persistence.repositories import OperationEventRecord, OperationRecord


class ReadinessCheckPayload(OracleModel):
    id: str
    label: str
    status: Literal["ready", "warning", "blocked"]
    detail: str
    action: str | None = None


class ReadinessPayload(OracleModel):
    status: Literal["ready", "degraded", "blocked"]
    version: str
    checked_at: datetime
    checks: tuple[ReadinessCheckPayload, ...]
    csrf_token: str


class ForecastStartRequest(OracleModel):
    market: str = Field(min_length=1, max_length=512)
    idempotency_key: str = Field(min_length=8, max_length=128)
    confirm_live_cost: bool


class ForecastPreflightRequest(OracleModel):
    market: str = Field(min_length=1, max_length=512)


class OperationPayload(OracleModel):
    id: str
    kind: str
    status: str
    current_stage: str | None
    run_id: str | None
    market: str | None
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    error_type: str | None
    error_message: str | None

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
        )


class OperationListPayload(OracleModel):
    operations: tuple[OperationPayload, ...]


class OperationEventPayload(OracleModel):
    sequence: int
    operation_id: str
    kind: str
    status: str | None
    stage: str | None
    message: str | None
    created_at: datetime

    @classmethod
    def from_record(cls, record: OperationEventRecord) -> OperationEventPayload:
        return cls(
            sequence=record.sequence,
            operation_id=record.operation_id,
            kind=f"operation.{record.event_kind.value}",
            status=(
                record.operation_status.value if record.operation_status is not None else None
            ),
            stage=record.stage_name,
            message=_event_message(record),
            created_at=record.created_at,
        )


class ForecastStartPayload(OracleModel):
    operation: OperationPayload


class RunListPayload(OracleModel):
    runs: tuple[dict[str, JsonValue], ...]
    total: int
    limit: int
    offset: int


def _event_message(record: OperationEventRecord) -> str | None:
    if record.event_kind.value == "stage" and record.stage_status is not None:
        return record.stage_status.value
    error_message = record.payload.get("error_message")
    return error_message if isinstance(error_message, str) else None
