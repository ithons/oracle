from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select

from oracle.core.types import ForecastPhase
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.orchestration.workflow import ForecastRunCheckpoint, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ToolCallRow
from oracle.persistence.repositories import ForecastRunRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.research.gathering import ResearchDocumentGatherer
from oracle.tools.executor import PostReceiptPriceLeakageError, ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload
from tests.test_trace_correlation import _STARTED_AT, _add_firecrawl_attempt, _add_run_and_attempt

_ATTEMPT_ID = f"pat_{'c' * 40}"
_SPEC = ToolSpec(
    tool_id="web_search",
    domain="general",
    aliases=("web",),
    blind_allowed=True,
    market_visible_allowed=True,
    cache_ttl_seconds=0,
)


class _BilledLeakTool:
    spec = _SPEC

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        del request
        return ToolResultPayload(
            provider_attempt_id=_ATTEMPT_ID,
            raw_output={
                "provider": "firecrawl",
                "operation": "search",
                "credits_used": 2,
                "estimated_credits": 2,
                "price_rejected_result_count": 1,
            },
        )


def _request() -> ToolRequest:
    return ToolRequest(
        request_id="leak-search",
        tool_id="web_search",
        phase=ForecastPhase.BLIND,
        query="Find current evidence",
    )


async def test_billed_leak_fails_closed_but_keeps_a_blind_safe_trace() -> None:
    executor = ToolExecutor(registry=ToolRegistry((_SPEC,)), tools=(_BilledLeakTool(),))
    gatherer = ResearchDocumentGatherer(executor, allow_bootstrap_fallback=False)

    with pytest.raises(PriceLeakageError) as raised:
        await gatherer._execute_tool(_request())

    assert isinstance(raised.value, PostReceiptPriceLeakageError)
    (trace,) = gatherer.tool_results
    assert trace.provider_attempt_id == _ATTEMPT_ID
    assert not trace.succeeded
    assert trace.payload.raw_output["credits_used"] == 2
    assert "price_rejected_result_count" not in trace.payload.raw_output
    assert_price_blind(trace.payload)


async def test_failed_run_persists_the_trace_for_the_billed_attempt(tmp_path: Path) -> None:
    executor = ToolExecutor(registry=ToolRegistry((_SPEC,)), tools=(_BilledLeakTool(),))
    gatherer = ResearchDocumentGatherer(executor, allow_bootstrap_fallback=False)
    with pytest.raises(PostReceiptPriceLeakageError):
        await gatherer._execute_tool(_request())
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        _add_run_and_attempt(session, run_id="leak-run", hex_digit="a")
        attempt_id = _add_firecrawl_attempt(
            session,
            run_id="leak-run",
            owner_operation_id="trace-operation-a",
            hex_digit="c",
        )
    assert attempt_id == _ATTEMPT_ID

    with session_scope(factory) as session:
        ForecastRunRepository(session, BlobStore(tmp_path / "blobs")).mark_failed(
            run_id="leak-run",
            failed_at=_STARTED_AT + timedelta(minutes=1),
            error_type="PriceLeakageError",
            error_message="blind quarantine rejected a billed result",
            checkpoint=ForecastRunCheckpoint(
                execution_mode=RunExecutionMode.LIVE,
                tool_results=gatherer.tool_results,
            ),
        )

    with session_scope(factory) as session:
        traces = session.scalars(select(ToolCallRow)).all()
    assert [(trace.provider_attempt_id, trace.succeeded) for trace in traces] == [
        (_ATTEMPT_ID, False)
    ]
