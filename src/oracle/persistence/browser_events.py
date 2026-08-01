from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import cast

from sqlalchemy import select
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json, sha256_text
from oracle.core.time import utc_iso, utc_now
from oracle.core.types import JsonValue
from oracle.persistence.models import BrowserActionReceiptRow, TradingEventRow


@dataclass(frozen=True, slots=True)
class BrowserActionReceipt:
    action: str
    request_hash: str
    resource_version: int
    status_code: int
    response_payload: dict[str, object]


@dataclass(frozen=True, slots=True)
class TradingEventRecord:
    sequence: int
    topic: str
    resource_type: str
    resource_id: str
    resource_version: int
    payload: dict[str, object]
    created_at: datetime
    event_hash: str


class BrowserActionRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def get(self, *, action: str, idempotency_key: str) -> BrowserActionReceipt | None:
        row = self._session.execute(
            select(BrowserActionReceiptRow).where(
                BrowserActionReceiptRow.action == action,
                BrowserActionReceiptRow.idempotency_key_hash == sha256_text(idempotency_key),
            )
        ).scalar_one_or_none()
        return _action_receipt(row) if row is not None else None

    def append(
        self,
        *,
        action: str,
        idempotency_key: str,
        request_hash: str,
        resource_version: int,
        status_code: int,
        response_payload: dict[str, object],
    ) -> BrowserActionReceipt:
        existing = self.get(action=action, idempotency_key=idempotency_key)
        if existing is not None:
            if existing.request_hash != request_hash:
                raise ValueError("idempotency key was already used with a different request")
            return existing
        key_hash = sha256_text(idempotency_key)
        receipt_id = sha256_json(
            cast(JsonValue, {"action": action, "idempotency_key_hash": key_hash})
        )
        row = BrowserActionReceiptRow(
            id=receipt_id,
            action=action,
            idempotency_key_hash=key_hash,
            request_hash=request_hash,
            resource_version=resource_version,
            status_code=status_code,
            response_payload=response_payload,
            created_at=utc_now(),
        )
        self._session.add(row)
        self._session.flush()
        return _action_receipt(row)


class TradingEventRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def append(
        self,
        *,
        topic: str,
        resource_type: str,
        resource_id: str,
        resource_version: int,
        payload: dict[str, object],
    ) -> TradingEventRecord:
        previous = self._session.execute(
            select(TradingEventRow).order_by(TradingEventRow.sequence.desc()).limit(1)
        ).scalar_one_or_none()
        created_at = utc_now()
        previous_hash = previous.event_hash if previous is not None else None
        event_hash = sha256_json(
            cast(
                JsonValue,
                {
                    "topic": topic,
                    "resource_type": resource_type,
                    "resource_id": resource_id,
                    "resource_version": resource_version,
                    "payload": payload,
                    "created_at": utc_iso(created_at),
                    "previous_hash": previous_hash,
                },
            )
        )
        row = TradingEventRow(
            topic=topic,
            resource_type=resource_type,
            resource_id=resource_id,
            resource_version=resource_version,
            payload=payload,
            created_at=created_at,
            previous_hash=previous_hash,
            event_hash=event_hash,
        )
        self._session.add(row)
        self._session.flush()
        return _event_record(row)

    def list_after(self, *, after_sequence: int, limit: int) -> tuple[TradingEventRecord, ...]:
        rows = self._session.execute(
            select(TradingEventRow)
            .where(TradingEventRow.sequence > after_sequence)
            .order_by(TradingEventRow.sequence)
            .limit(limit)
        ).scalars()
        return tuple(_event_record(row) for row in rows)


def _action_receipt(row: BrowserActionReceiptRow) -> BrowserActionReceipt:
    return BrowserActionReceipt(
        action=row.action,
        request_hash=row.request_hash,
        resource_version=row.resource_version,
        status_code=row.status_code,
        response_payload=row.response_payload,
    )


def _event_record(row: TradingEventRow) -> TradingEventRecord:
    return TradingEventRecord(
        sequence=row.sequence,
        topic=row.topic,
        resource_type=row.resource_type,
        resource_id=row.resource_id,
        resource_version=row.resource_version,
        payload=row.payload,
        created_at=row.created_at,
        event_hash=row.event_hash,
    )
