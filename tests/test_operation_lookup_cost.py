from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, text

from oracle.persistence.models import OperationKind
from oracle.persistence.repositories import OperationRepository, OperationStateError
from oracle.persistence.session import create_schema, create_session_factory, session_scope

_NOW = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)


def test_polling_and_key_lookups_verify_only_candidate_operations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        operations = OperationRepository(session)
        for index in range(5):
            operations.submit(
                operation_id=f"done-{index}",
                kind=OperationKind.FORECAST,
                idempotency_key=f"done-{index}",
                request={"index": index},
                created_at=_NOW + timedelta(seconds=index),
            )
            claimed = operations.claim_next(started_at=_NOW + timedelta(seconds=index))
            assert claimed is not None
            operations.mark_succeeded(
                claimed.operation_id,
                result={"ok": True},
                completed_at=_NOW + timedelta(seconds=index),
            )
        operations.submit(
            operation_id="queued",
            kind=OperationKind.FORECAST,
            idempotency_key="queued",
            request={"index": 99},
            created_at=_NOW + timedelta(minutes=1),
        )

    verified: list[str] = []
    original = OperationRepository._event_rows

    def counting_event_rows(self: OperationRepository, operation_id: str) -> object:
        verified.append(operation_id)
        return original(self, operation_id)

    monkeypatch.setattr(OperationRepository, "_event_rows", counting_event_rows)
    with session_scope(factory) as session:
        operations = OperationRepository(session)
        claimed = operations.claim_next(started_at=_NOW + timedelta(minutes=2))
        found = operations.get_by_idempotency_key("done-3")

    assert claimed is not None and claimed.operation_id == "queued"
    assert found is not None and found.operation_id == "done-3"
    assert set(verified) == {"queued", "done-3"}


def test_key_lookup_still_rejects_a_tampered_candidate() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        OperationRepository(session).submit(
            operation_id="op",
            kind=OperationKind.FORECAST,
            idempotency_key="original",
            request={"index": 1},
            created_at=_NOW,
        )
    with engine.begin() as connection:
        connection.execute(text("UPDATE operations SET idempotency_key = 'forged'"))

    with session_scope(factory) as session, pytest.raises(OperationStateError):
        OperationRepository(session).get_by_idempotency_key("forged")
