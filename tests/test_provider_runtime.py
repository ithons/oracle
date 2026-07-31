from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    ProviderAttemptReceipt,
    ProviderErrorCode,
    ProviderObservedUsage,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    build_firecrawl_zero_dispatch_cancellation_receipt,
    provider_attempt_start_hash,
)
from oracle.persistence.models import OperationKind
from oracle.persistence.provider_receipts import (
    ProviderAttemptReceiptRepository,
    ProviderPaidWorkAuthorizationError,
)
from oracle.persistence.repositories import ForecastRunRepository, OperationRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.providers.runtime import (
    ProviderDispatchDeniedError,
    ProviderExecutionContext,
)

_BASE_TIME = datetime(2026, 1, 1, tzinfo=UTC)
_OPERATION_ID = "provider-runtime-operation"
_RUN_ID = "provider-runtime-run"
_MARKET = "KXORACLE-26DEC31-T1"


def test_execution_context_grants_one_durable_dispatch_authority() -> None:
    factory, scope_hash = _authorized_factory(gemini_call_ceiling=2)
    first = _context(factory, scope_hash=scope_hash)
    restarted = _context(factory, scope_hash=scope_hash)
    request_hash = sha256_json({"request": "one"})

    authority = first.reserve_vertex(logical_request_hash=request_hash)

    with pytest.raises(ProviderDispatchDeniedError, match="already reserved"):
        restarted.reserve_vertex(logical_request_hash=request_hash)

    with session_scope(factory) as session:
        stored = ProviderAttemptReceiptRepository(session).get_start(
            authority.start.identity.attempt_id
        )
    assert stored == authority.start


def test_execution_context_appends_terminal_receipt() -> None:
    factory, scope_hash = _authorized_factory(gemini_call_ceiling=1)
    context = _context(factory, scope_hash=scope_hash)
    start = context.reserve_vertex(
        logical_request_hash=sha256_json({"request": "terminal"})
    ).start
    timestamp = _BASE_TIME + timedelta(seconds=2)
    receipt = ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=scope_hash,
        terminal_status=ProviderTerminalStatus.ERROR,
        usage_status=ProviderUsageStatus.INCOMPLETE,
        observed_usage=ProviderObservedUsage(
            request_count_min=0,
            request_count_max=0,
        ),
        finished_at=timestamp,
        recorded_at=timestamp,
        terminal_error_code=ProviderErrorCode.INTERNAL,
    )

    context.append_terminal(receipt)

    with session_scope(factory) as session:
        stored = ProviderAttemptReceiptRepository(session).get_terminal(
            start.identity.attempt_id
        )
    assert stored == receipt


def test_execution_context_enforces_cumulative_operation_ceiling() -> None:
    factory, scope_hash = _authorized_factory(gemini_call_ceiling=1)
    context = _context(factory, scope_hash=scope_hash)
    context.reserve_vertex(logical_request_hash=sha256_json({"request": "first"}))

    with pytest.raises(
        ProviderPaidWorkAuthorizationError,
        match="logical call ceiling",
    ):
        context.reserve_vertex(logical_request_hash=sha256_json({"request": "second"}))


def test_execution_context_supports_known_zero_dispatch_firecrawl_cancel() -> None:
    factory, scope_hash = _authorized_factory(gemini_call_ceiling=1)
    context = _context(factory, scope_hash=scope_hash)
    start = context.reserve_firecrawl(
        logical_request_hash=sha256_json({"query": "evidence"}),
        operation=ProviderOperation.SEARCH,
    ).start
    receipt = build_firecrawl_zero_dispatch_cancellation_receipt(
        start,
        cancelled_at=_BASE_TIME + timedelta(seconds=2),
    )

    context.append_terminal(receipt)

    with session_scope(factory) as session:
        stored = ProviderAttemptReceiptRepository(session).get_terminal(
            start.identity.attempt_id
        )
    assert stored == receipt


def _authorized_factory(
    *,
    gemini_call_ceiling: int,
) -> tuple[sessionmaker[Session], str]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    scope_hash = sha256_json({"operation": _OPERATION_ID})
    request: dict[str, JsonValue] = {
        "market": _MARKET,
        "authorization_fingerprint": scope_hash,
        "provider": "vertex",
        "model": GEMINI_MODEL,
        "thinking_level": GEMINI_THINKING_LEVEL,
        "max_retries": 2,
        "gemini_call_ceiling": gemini_call_ceiling,
        "gemini_provider_request_ceiling": gemini_call_ceiling * 3,
        "firecrawl_search_request_ceiling": 1,
        "firecrawl_scrape_request_ceiling": 1,
        "firecrawl_credit_ceiling": 3,
        "uses_live_gemini": True,
        "uses_firecrawl": True,
        "uses_network": True,
        "live_cost_confirmed": True,
        "confirmation_generation": 1,
    }
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id=_RUN_ID,
            requested_market=_MARKET,
            config_hash="a" * 64,
            started_at=_BASE_TIME,
        )
        operations = OperationRepository(session)
        operations.submit(
            operation_id=_OPERATION_ID,
            kind=OperationKind.FORECAST,
            idempotency_key="provider-runtime-key",
            request=request,
            run_id=_RUN_ID,
            created_at=_BASE_TIME,
        )
        assert operations.claim_next(started_at=_BASE_TIME) is not None
    return factory, scope_hash


def _context(
    factory: sessionmaker[Session],
    *,
    scope_hash: str,
) -> ProviderExecutionContext:
    return ProviderExecutionContext(
        session_factory=factory,
        owner_operation_id=_OPERATION_ID,
        run_id=_RUN_ID,
        authorization_scope_hash=scope_hash,
        vertex_request_limit=3,
        clock=lambda: _BASE_TIME + timedelta(seconds=1),
    )
