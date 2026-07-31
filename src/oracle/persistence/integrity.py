from __future__ import annotations

from datetime import datetime

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_iso
from oracle.core.types import JsonValue


def build_operation_event_hash(
    *,
    operation_id: str,
    sequence: int,
    event_kind: str,
    operation_status: str | None,
    stage_name: str | None,
    stage_status: str | None,
    payload: dict[str, JsonValue],
    created_at: datetime,
    previous_hash: str | None,
) -> str:
    return sha256_json(
        {
            "schema": "oracle.operation-event.v1",
            "operation_id": operation_id,
            "sequence": sequence,
            "event_kind": event_kind,
            "operation_status": operation_status,
            "stage_name": stage_name,
            "stage_status": stage_status,
            "payload": payload,
            "created_at": utc_iso(created_at),
            "previous_hash": previous_hash,
        }
    )
