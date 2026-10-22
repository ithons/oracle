from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pytest
from pytest import MonkeyPatch
from sqlalchemy import select

from oracle.config import (
    GEMINI_MODEL,
    GEMINI_THINKING_LEVEL,
    DatabaseSettings,
    ForecastingSettings,
    KalshiSettings,
    LLMSettings,
    Settings,
    StorageSettings,
    ToolSettings,
)
from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, JsonValue, RunStatus, VisibilityPhase
from oracle.experiments.edge_audit import (
    EdgeAuditForecastExecution,
    EdgeAuditMarketSpec,
    EdgeAuditProgress,
)
from oracle.llm.gemini import ADCCredentialBinding
from oracle.llm.provider import LLMCallRecord
from oracle.market.compiler import MarketCompiler
from oracle.market.quarantine import PriceLeakageError
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.observability.telemetry import InMemoryTelemetrySink, StageTelemetryEvent
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import (
    ForecastRunCheckpoint,
    ForecastRunResult,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    ForecastRunRow,
    LLMCallRow,
    OperationKind,
    RunStageRow,
    ToolCallRow,
)
from oracle.persistence.repositories import OperationRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.gathering import ResearchGatheringError
from oracle.research.source_cache import SourceCache
from oracle.runtime_inputs import RuntimeInputs, capture_runtime_inputs
from oracle.services import forecasting as forecasting_service
from oracle.services.experiments import (
    EdgeAuditExperimentService,
    ExperimentAuthorizationChangedError,
    ExperimentBasketUnavailableError,
    ExperimentCatalog,
    ExperimentCatalogError,
    ExperimentConfigChangedError,
    ExperimentIncompleteUsageReceipt,
    ExperimentObservedUsage,
    ExperimentProviderContractError,
    ExperimentRunUsageTrace,
    ForecastServiceMarketRunner,
    _public_market_failure_message,
    _usage_from_persisted_rows,
    experiment_incomplete_usage_receipt,
)
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastResponse,
    ForecastService,
)
from oracle.tools.schemas import (
    ToolCostCeilingError,
    ToolExecutionResult,
    ToolRequest,
    ToolResultPayload,
)

_CREATED_AT = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("cause", "expected"),
    (
        (
            PriceLeakageError("raw provider output contained yes_bid=63"),
            "failed the blind price quarantine",
        ),
        (
            ResearchGatheringError("live research produced no source documents: secret-token"),
            "could not gather sufficient clean evidence",
        ),
    ),
)
def test_public_market_failure_message_classifies_safe_research_failures(
    cause: Exception,
    expected: str,
) -> None:
    wrapped = RuntimeError("internal path /private/provider-output")
    wrapped.__cause__ = cause

    message = _public_market_failure_message(wrapped)

    assert expected in message
    assert "yes_bid" not in message
    assert "secret-token" not in message
    assert "/private" not in message


def test_public_market_failure_message_is_actionable_for_unknown_failures() -> None:
    message = _public_market_failure_message(RuntimeError("credential secret"))

    assert message == (
        "Market execution failed safely (RuntimeError). No recommendation was produced."
    )
    assert "credential secret" not in message


@pytest.fixture(autouse=True)
def _firecrawl_credential(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("FIRECRAWL_API_KEY", "test-firecrawl-key")


class FakeListingClient:
    def __init__(self, open_tickers: set[str]) -> None:
        self.open_tickers = open_tickers
        self.calls = 0
        self.market_calls: list[str] = []
        self.market_payloads = {ticker: _live_market_payload(ticker) for ticker in open_tickers}

    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        tickers: tuple[str, ...] = (),
    ) -> dict[str, JsonValue]:
        self.calls += 1
        listed = sorted(ticker for ticker in self.open_tickers if ticker in tickers)
        return {"markets": [{"ticker": ticker} for ticker in listed]}

    async def get_live_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        self.market_calls.append(ticker)
        return self.market_payloads[ticker]


class FakeMarketRunner:
    provider = "vertex"
    model: str = GEMINI_MODEL
    thinking_level: str = GEMINI_THINKING_LEVEL
    agent_count = 6
    agent_roster_fingerprint = "f" * 64
    runtime_config_fingerprint = "e" * 64
    max_retries = 2
    firecrawl_enabled = True

    def __init__(
        self,
        *,
        call_model: str = GEMINI_MODEL,
        call_thinking_level: str | None = GEMINI_THINKING_LEVEL,
        fail_tickers: set[str] | None = None,
        retry_count: int = 0,
        tool_results: tuple[ToolExecutionResult, ...] = (),
        run_usage: dict[str, ExperimentRunUsageTrace] | None = None,
        fatal_errors: dict[str, Exception] | None = None,
    ) -> None:
        self.call_model = call_model
        self.call_thinking_level = call_thinking_level
        self.fail_tickers = fail_tickers or set()
        self.retry_count = retry_count
        self.tool_results = tool_results
        self.run_usage = dict(run_usage or {})
        self.fatal_errors = fatal_errors or {}
        self.calls: list[str] = []
        self.authorized_contracts: list[str] = []

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
        *,
        authorized_contract_fingerprint: str,
    ) -> EdgeAuditForecastExecution:
        self.calls.append(resolved_ticker)
        self.authorized_contracts.append(authorized_contract_fingerprint)
        fatal_error = self.fatal_errors.get(resolved_ticker)
        if fatal_error is not None:
            raise fatal_error
        if resolved_ticker in self.fail_tickers:
            raise RuntimeError("provider failed with secret-looking internal context")
        result = await _forecast_result(
            resolved_ticker,
            call_model=self.call_model,
            call_thinking_level=self.call_thinking_level,
            retry_count=self.retry_count,
            tool_results=self.tool_results,
        )
        execution = EdgeAuditForecastExecution(
            run_id=f"run_{resolved_ticker}",
            created_at=_CREATED_AT,
            result=result,
        )
        self.run_usage.setdefault(
            resolved_ticker,
            _run_usage_trace(execution.run_id, result.tool_results, result.llm_calls),
        )
        return execution

    def run_id_for(self, market_ticker: str) -> str:
        return f"run_{market_ticker}"

    def load_run_usage(self, market_ticker: str) -> ExperimentRunUsageTrace | None:
        return self.run_usage.get(market_ticker)


class FailingArtifactBlobStore(BlobStore):
    def __init__(self, root: Path, *, failure_stage: str) -> None:
        super().__init__(root)
        self.failure_stage = failure_stage

    def put_json(self, value: JsonValue) -> str:
        if self.failure_stage == "put_json":
            raise OSError("summary artifact write failed")
        return super().put_json(value)

    def byte_count(self, digest: str) -> int:
        if self.failure_stage == "byte_count":
            raise OSError("summary artifact verification failed")
        return super().byte_count(digest)


class RecordingForecastService:
    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.requests: list[ForecastRequest] = []
        self.run_ids: list[str | None] = []

    async def run(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
    ) -> ForecastResponse:
        self.requests.append(request)
        self.run_ids.append(run_id)
        if self.fail:
            raise RuntimeError("forecast execution failed")
        if run_id is None:
            raise AssertionError("experiment forecasts must have a durable run ID")
        result = await _forecast_result(request.market, call_model=GEMINI_MODEL)
        return ForecastResponse(
            market_ticker=request.market,
            result=result,
            run_id=run_id,
        )


class CompletedResultForecastService(ForecastService):
    async def run(
        self,
        request: ForecastRequest,
        *,
        run_id: str | None = None,
    ) -> ForecastResponse:
        prepared = self.prepare(request, run_id=run_id)
        result = await _forecast_result(
            request.market,
            call_model=GEMINI_MODEL,
            tool_results=(_firecrawl_result("web_search", credits=2),),
            blob_store=prepared.blob_store,
        )
        return await self.execute(
            replace(
                prepared,
                workflow=cast(OracleWorkflow, CompletedResultWorkflow(result)),
            )
        )


class CompletedResultWorkflow:
    def __init__(self, result: ForecastRunResult) -> None:
        self._result = result
        self._checkpoint = ForecastRunCheckpoint(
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

    @property
    def stage_events(self) -> tuple[StageTelemetryEvent, ...]:
        return self._result.stage_events

    @property
    def llm_calls(self) -> tuple[LLMCallRecord, ...]:
        return self._result.llm_calls

    @property
    def checkpoint(self) -> ForecastRunCheckpoint:
        return self._checkpoint

    async def run(self, market_ticker: str) -> ForecastRunResult:
        if market_ticker != self._result.question.market_ticker:
            raise AssertionError("completed workflow received a substituted market")
        return self._result


class FailingMarketClient:
    async def get_market(self, ticker: str) -> KalshiMarket:
        raise RuntimeError(f"market ingestion failed for {ticker}")

    async def reveal_market(self, ticker: str) -> None:
        raise AssertionError(f"market reveal must not run after failed ingestion: {ticker}")


async def test_preflight_has_exact_basket_and_provider_ceilings_without_paid_calls(
    tmp_path: Path,
) -> None:
    tickers = ("KXONE-26DEC31-T1", "KXTWO-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)

    entries = service.list_experiments()
    repeated = service.list_experiments()
    local = service.local_preflight(entries[0].catalog_id)

    assert not local.ready
    assert not local.availability_checked
    assert local.gemini_call_ceiling == 0
    assert local.firecrawl_credit_ceiling == 0
    assert listing.calls == 0
    assert runner.calls == []

    preflight = await service.preflight(entries[0].catalog_id)

    assert entries[0].catalog_id == repeated[0].catalog_id
    assert entries[0].catalog_id.startswith("experiment_")
    assert "edge_audit" not in entries[0].catalog_id
    assert preflight.ready
    assert preflight.availability_checked
    assert preflight.verified_market_count == 2
    assert all(market.available for market in preflight.market_availability)
    assert all(market.contract_fingerprint is not None for market in preflight.market_availability)
    assert tuple(market.ticker for market in preflight.markets) == tickers
    assert preflight.model == "gemini-3.8-flash"
    assert preflight.thinking_level == "high"
    assert preflight.authorization_fingerprint is not None
    assert preflight.runtime_config_fingerprint == runner.runtime_config_fingerprint
    assert preflight.gemini_calls_per_market == 26
    assert preflight.gemini_call_ceiling == 52
    assert preflight.gemini_provider_request_ceiling == 156
    assert preflight.firecrawl_search_request_ceiling == 8
    assert preflight.firecrawl_scrape_request_ceiling == 12
    assert preflight.firecrawl_credit_ceiling == 28
    assert "52 Gemini logical generation calls" in preflight.confirmation_text
    assert "156 provider HTTP attempts including retries" in preflight.confirmation_text
    assert listing.calls == 2
    assert listing.market_calls == list(tickers)
    assert runner.calls == []


async def test_preflight_blocks_a_closed_raw_market_without_paid_calls(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    listing.market_payloads[ticker] = _live_market_payload(ticker, status="closed")
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]

    preflight = await service.preflight(entry.catalog_id)

    assert not preflight.ready
    assert preflight.authorization_fingerprint is None
    assert preflight.market_availability[0].contract_fingerprint is None
    assert "current status is closed" in preflight.blockers[0]
    assert runner.calls == []


@pytest.mark.parametrize("drift", ["liveness", "contract"])
async def test_execution_revalidates_the_full_market_contract_before_paid_calls(
    tmp_path: Path,
    drift: str,
) -> None:
    tickers = ("KXONE-26DEC31-T1", "KXTWO-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None
    changed_ticker = tickers[1]
    listing.market_payloads[changed_ticker] = (
        _live_market_payload(changed_ticker, status="closed")
        if drift == "liveness"
        else _live_market_payload(changed_ticker, title="Changed contract title")
    )

    expected_error = (
        ExperimentBasketUnavailableError
        if drift == "liveness"
        else ExperimentAuthorizationChangedError
    )
    with pytest.raises(expected_error):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    assert listing.market_calls == [*tickers, *tickers]
    assert runner.calls == []


async def test_experiment_contract_binding_remains_price_blind(tmp_path: Path) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    service = _service(
        tmp_path,
        listing=listing,
        runner=FakeMarketRunner(),
    )
    entry = service.list_experiments()[0]
    first = await service.preflight(entry.catalog_id)
    listing.market_payloads[ticker] = _live_market_payload(ticker, yes_bid="0.99")

    second = await service.preflight(entry.catalog_id)

    assert second.authorization_fingerprint == first.authorization_fingerprint
    assert (
        second.market_availability[0].contract_fingerprint
        == first.market_availability[0].contract_fingerprint
    )
    assert "0.99" not in second.model_dump_json()


async def test_execution_rechecks_fingerprint_and_stores_only_summary_artifact(
    tmp_path: Path,
) -> None:
    tickers = ("KXONE-26DEC31-T1", "KXTWO-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner()
    blob_store = BlobStore(tmp_path / "data" / "blobs")
    service = _service(
        tmp_path,
        listing=listing,
        runner=runner,
        blob_store=blob_store,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    first = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )
    second = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )

    assert first.receipt.completed_markets == 2
    assert first.receipt.failed_markets == 0
    assert first.receipt.observed_usage.complete
    assert first.receipt.observed_usage.gemini_calls == 52
    assert len(first.completed_runs) == 2
    assert first.receipt.summary_artifact_hash == second.receipt.summary_artifact_hash
    assert first.receipt.summary_artifact_byte_count == blob_store.byte_count(
        first.receipt.summary_artifact_hash
    )
    payload = blob_store.get_json(first.receipt.summary_artifact_hash)
    assert isinstance(payload, dict)
    assert payload["schema_version"] == "oracle.edge_audit.summary.v1"
    records = payload["records"]
    assert isinstance(records, list)
    assert len(records) == 2
    assert isinstance(records[0], dict)
    assert "result" not in records[0]
    assert set(first.receipt.model_dump()) == {
        "catalog_id",
        "experiment_id",
        "config_fingerprint",
        "authorization_fingerprint",
        "requested_markets",
        "completed_markets",
        "failed_markets",
        "cohort_complete",
        "summary_artifact_hash",
        "summary_artifact_byte_count",
        "observed_usage",
    }


async def test_execution_rejects_changed_cost_authorization_before_paid_calls(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None
    runner.agent_count = 7

    with pytest.raises(
        ExperimentAuthorizationChangedError,
        match="cost authorization changed",
    ):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    assert runner.calls == []
    assert listing.calls == 2


async def test_execution_rejects_runtime_config_drift_before_paid_calls(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None
    runner.runtime_config_fingerprint = "d" * 64

    with pytest.raises(
        ExperimentAuthorizationChangedError,
        match="cost authorization changed",
    ):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    assert runner.calls == []
    assert listing.calls == 2


async def test_execution_rejects_a_stale_exact_preflight_before_paid_calls(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(
        ExperimentAuthorizationChangedError,
        match="exact preflight changed",
    ):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
            expected_preflight_hash="0" * 64,
        )

    assert listing.calls == 2
    assert runner.calls == []


async def test_execution_accounts_for_retries_and_firecrawl_requests(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner(
        retry_count=2,
        tool_results=(
            _firecrawl_result("web_search", credits=2),
            _firecrawl_result("web_fetch", credits=1),
        ),
    )
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    result = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )

    usage = result.receipt.observed_usage
    assert usage.complete
    assert usage.gemini_calls == 26
    assert usage.gemini_provider_requests == 78
    assert usage.firecrawl_search_requests == 1
    assert usage.firecrawl_scrape_requests == 1
    assert usage.firecrawl_reported_or_estimated_credits == 3


async def test_execution_counts_failed_firecrawl_spend_as_incomplete(
    tmp_path: Path,
) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner(
        tool_results=(
            _firecrawl_result("web_search", credits=2, succeeded=False),
            _firecrawl_result("web_fetch", credits=1, succeeded=False),
        ),
    )
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    result = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )

    usage = result.receipt.observed_usage
    assert not usage.complete
    assert usage.firecrawl_search_requests == 1
    assert usage.firecrawl_scrape_requests == 1
    assert usage.firecrawl_reported_or_estimated_credits == 3


async def test_execution_refuses_config_change_before_network(tmp_path: Path) -> None:
    ticker = "KXONE-26DEC31-T1"
    config_path = _write_config(tmp_path, tickers=(ticker,))
    listing = FakeListingClient({ticker})
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None
    config_path.write_text(
        config_path.read_text(encoding="utf-8").replace("Market 1", "Changed market"),
        encoding="utf-8",
    )

    with pytest.raises(ExperimentConfigChangedError, match="changed after preflight"):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    assert listing.calls == 1
    assert runner.calls == []


@pytest.mark.parametrize(
    "market_blocks",
    [
        "",
        """
[[markets]]
ticker = "KXONE-26DEC31-T1"

[[markets]]
ticker = "KXONE-26DEC31-T1"
""",
    ],
)
def test_catalog_marks_empty_and_duplicate_baskets_invalid(
    tmp_path: Path,
    market_blocks: str,
) -> None:
    _write_raw_config(tmp_path, market_blocks)
    service = _service(
        tmp_path,
        listing=FakeListingClient(set()),
        runner=FakeMarketRunner(),
    )

    entry = service.list_experiments()[0]
    preflight = service.local_preflight(entry.catalog_id)

    assert not entry.valid
    assert not preflight.ready
    assert preflight.blockers
    assert preflight.gemini_call_ceiling == 0
    assert preflight.firecrawl_credit_ceiling == 0


def test_catalog_rejects_arbitrary_ids_and_symlink_entries(tmp_path: Path) -> None:
    _write_config(tmp_path, tickers=("KXONE-26DEC31-T1",))
    catalog = ExperimentCatalog(tmp_path)

    with pytest.raises(ExperimentCatalogError, match="unknown experiment catalog ID"):
        catalog.inspect("../../config/default.toml")

    outside = tmp_path / "outside.toml"
    outside.write_text("experiment_id = 'outside'", encoding="utf-8")
    (tmp_path / "config" / "experiments" / "escape.toml").symlink_to(outside)
    with pytest.raises(ExperimentCatalogError, match="cannot be symlinks"):
        catalog.list_experiments()


async def test_execution_cancels_between_markets_without_writing_summary(
    tmp_path: Path,
) -> None:
    tickers = ("KXONE-26DEC31-T1", "KXTWO-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner()
    blob_store = BlobStore(tmp_path / "data" / "blobs")
    service = _service(
        tmp_path,
        listing=listing,
        runner=runner,
        blob_store=blob_store,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None
    cancelled = False

    def progress(event: EdgeAuditProgress) -> None:
        nonlocal cancelled
        if event.stage == "completed":
            cancelled = True

    with pytest.raises(asyncio.CancelledError) as raised:
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
            on_progress=progress,
            is_cancelled=lambda: cancelled,
        )

    assert runner.calls == [tickers[0]]
    assert listing.calls == 4
    assert not blob_store.root.exists()
    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert isinstance(receipt, ExperimentIncompleteUsageReceipt)
    assert receipt.catalog_id == entry.catalog_id
    assert receipt.requested_markets == 2
    assert not receipt.observed_usage.complete
    assert receipt.observed_usage.gemini_calls > 0


async def test_availability_preflight_cancels_between_market_checks(
    tmp_path: Path,
) -> None:
    tickers = ("KXONE-26DEC31-T1", "KXTWO-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]

    with pytest.raises(asyncio.CancelledError):
        await service.preflight(
            entry.catalog_id,
            is_cancelled=lambda: listing.calls >= 1,
        )

    assert listing.calls == 1
    assert runner.calls == []


async def test_closed_market_blocks_the_whole_basket_before_paid_calls(
    tmp_path: Path,
) -> None:
    tickers = ("KXCLOSED-26DEC31-T1", "KXOPEN-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers, min_valid_markets=1)
    listing = FakeListingClient({tickers[1]})
    runner = FakeMarketRunner()
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None

    preflight = await service.preflight(entry.catalog_id)

    assert not preflight.ready
    assert preflight.verified_market_count == 1
    assert preflight.gemini_call_ceiling == 0
    assert preflight.firecrawl_credit_ceiling == 0
    assert preflight.market_availability[0].ticker == tickers[0]
    assert not preflight.market_availability[0].available
    blocker = preflight.market_availability[0].blocker
    assert blocker is not None
    assert "configured market is not open" in blocker
    assert runner.calls == []

    with pytest.raises(ExperimentBasketUnavailableError, match="is not available"):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint="0" * 64,
        )
    assert runner.calls == []


async def test_runner_failure_is_truthful_about_observed_usage(tmp_path: Path) -> None:
    tickers = ("KXFAIL-26DEC31-T1", "KXOPEN-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers, min_valid_markets=1)
    listing = FakeListingClient(set(tickers))
    runner = FakeMarketRunner(fail_tickers={tickers[0]})
    service = _service(tmp_path, listing=listing, runner=runner)
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    result = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )

    assert result.receipt.completed_markets == 1
    assert result.receipt.failed_markets == 1
    assert not result.receipt.observed_usage.complete
    assert result.receipt.observed_usage.gemini_calls == 26
    assert result.failures[0].requested_ticker == tickers[0]
    assert "secret-looking" not in result.failures[0].message
    assert runner.calls == list(tickers)


async def test_failed_market_usage_is_aggregated_from_its_persisted_trace(
    tmp_path: Path,
) -> None:
    tickers = ("KXFAIL-26DEC31-T1", "KXOPEN-26DEC31-T1")
    _write_config(tmp_path, tickers=tickers, min_valid_markets=1)
    failed_usage = ExperimentObservedUsage(
        complete=False,
        gemini_calls=3,
        gemini_provider_requests=5,
        firecrawl_search_requests=1,
        firecrawl_scrape_requests=1,
        firecrawl_reported_or_estimated_credits=3,
    )
    runner = FakeMarketRunner(
        fail_tickers={tickers[0]},
        run_usage={
            tickers[0]: ExperimentRunUsageTrace(
                run_id=f"run_{tickers[0]}",
                status=RunStatus.FAILED,
                observed_usage=failed_usage,
            )
        },
    )
    service = _service(
        tmp_path,
        listing=FakeListingClient(set(tickers)),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    result = await service.execute(
        entry.catalog_id,
        expected_config_fingerprint=entry.config_fingerprint,
        expected_authorization_fingerprint=preflight.authorization_fingerprint,
    )

    usage = result.receipt.observed_usage
    assert not usage.complete
    assert usage.gemini_calls == 29
    assert usage.gemini_provider_requests == 31
    assert usage.firecrawl_search_requests == 1
    assert usage.firecrawl_scrape_requests == 1
    assert usage.firecrawl_reported_or_estimated_credits == 3


def test_persisted_usage_omits_unconfirmed_failed_firecrawl_request(
    tmp_path: Path,
) -> None:
    blob_store = BlobStore(tmp_path / "blobs")
    payload = ToolResultPayload(
        raw_output={
            "error": "TimeoutError: tool execution failed",
            "tool_id": "web_search",
        }
    )
    output_hash = blob_store.put_json(payload.model_dump(mode="json"))
    tool = ToolCallRow(
        id="failed-before-provider",
        run_id="failed-run",
        tool_id="web_search",
        phase=ForecastPhase.BLIND.value,
        input_hash="a" * 64,
        output_hash=output_hash,
        cached=False,
        succeeded=False,
        error="TimeoutError: tool execution failed",
        latency_ms=1,
    )
    call = LLMCallRow(
        run_id="failed-run",
        sequence=1,
        prompt_name="research_plan",
        prompt_version="1",
        provider="vertex-gemini",
        model=GEMINI_MODEL,
        input_hash="b" * 64,
        output_hash=None,
        latency_ms=1,
        input_tokens=None,
        output_tokens=None,
        retry_count=0,
        provider_request_count=0,
        status="failed",
        error_type="GeminiClientError",
        error_message="ADC unavailable",
        raw_artifact_hash=None,
        metadata_json={"provider_thinking_level": GEMINI_THINKING_LEVEL},
    )

    usage = _usage_from_persisted_rows(
        status=RunStatus.FAILED,
        calls=(call,),
        tools=(tool,),
        blob_store=blob_store,
    )

    assert not usage.complete
    assert usage.gemini_calls == 1
    assert usage.gemini_provider_requests == 0
    assert usage.firecrawl_search_requests == 0
    assert usage.firecrawl_reported_or_estimated_credits == 0


async def test_fatal_experiment_error_carries_sanitized_persisted_usage(
    tmp_path: Path,
) -> None:
    ticker = "KXFATAL-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    fatal = ToolCostCeilingError(
        "Firecrawl search exceeded its authorized credit ceiling: 99 > 2",
        provider="firecrawl",
        operation="search",
        credits_used=99,
        estimated_credits=2,
    )
    failed_usage = ExperimentObservedUsage(
        complete=False,
        gemini_calls=1,
        gemini_provider_requests=1,
        firecrawl_search_requests=1,
        firecrawl_scrape_requests=0,
        firecrawl_reported_or_estimated_credits=99,
    )
    runner = FakeMarketRunner(
        fatal_errors={ticker: fatal},
        run_usage={
            ticker: ExperimentRunUsageTrace(
                run_id=f"run_{ticker}",
                status=RunStatus.FAILED,
                observed_usage=failed_usage,
            )
        },
    )
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(ToolCostCeilingError, match="99 > 2") as raised:
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    assert raised.value is fatal
    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert isinstance(receipt, ExperimentIncompleteUsageReceipt)
    assert receipt.observed_usage == failed_usage
    assert "test-firecrawl-key" not in receipt.model_dump_json()


async def test_aggregate_usage_rejection_carries_verified_usage_receipt(
    tmp_path: Path,
) -> None:
    ticker = "KXOVERAGE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner(
        tool_results=(_firecrawl_result("web_search", credits=99),),
    )
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(ExperimentProviderContractError, match="confirmed ceiling") as raised:
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert isinstance(receipt, ExperimentIncompleteUsageReceipt)
    assert receipt.observed_usage.firecrawl_reported_or_estimated_credits == 99
    assert not receipt.observed_usage.complete


@pytest.mark.parametrize("failure_stage", ("put_json", "byte_count"))
async def test_post_provider_artifact_failure_carries_verified_usage_receipt(
    tmp_path: Path,
    failure_stage: str,
) -> None:
    ticker = "KXARTIFACT-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner()
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
        blob_store=FailingArtifactBlobStore(
            tmp_path / "blobs",
            failure_stage=failure_stage,
        ),
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(OSError, match="summary artifact") as raised:
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )

    receipt = experiment_incomplete_usage_receipt(raised.value)
    assert receipt is not None
    assert runner.calls == [ticker]
    expected_usage = runner.run_usage[ticker].observed_usage.model_copy(
        update={"complete": False}
    )
    assert receipt.catalog_id == entry.catalog_id
    assert receipt.config_fingerprint == entry.config_fingerprint
    assert receipt.authorization_fingerprint == preflight.authorization_fingerprint
    assert receipt.observed_usage == expected_usage


async def test_execution_rejects_unexpected_model_trace(tmp_path: Path) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner(call_model="gemini-other")
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(ExperimentProviderContractError, match="unsupported Gemini models"):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )


async def test_execution_rejects_unverified_thinking_level(tmp_path: Path) -> None:
    ticker = "KXONE-26DEC31-T1"
    _write_config(tmp_path, tickers=(ticker,))
    runner = FakeMarketRunner(call_thinking_level=None)
    service = _service(
        tmp_path,
        listing=FakeListingClient({ticker}),
        runner=runner,
    )
    entry = service.list_experiments()[0]
    assert entry.config_fingerprint is not None
    preflight = await service.preflight(entry.catalog_id)
    assert preflight.authorization_fingerprint is not None

    with pytest.raises(ExperimentProviderContractError, match="thinking level high"):
        await service.execute(
            entry.catalog_id,
            expected_config_fingerprint=entry.config_fingerprint,
            expected_authorization_fingerprint=preflight.authorization_fingerprint,
        )


def test_service_rejects_runner_with_wrong_runtime_model(tmp_path: Path) -> None:
    _write_config(tmp_path, tickers=("KXONE-26DEC31-T1",))
    runner = FakeMarketRunner()
    runner.model = "gemini-other"

    with pytest.raises(
        ExperimentProviderContractError,
        match=r"must use gemini-3\.8-flash",
    ):
        _service(
            tmp_path,
            listing=FakeListingClient(set()),
            runner=runner,
        )


async def test_forecast_service_runner_persists_experiment_request_and_handoff(
    tmp_path: Path,
) -> None:
    settings = _runner_settings(tmp_path)
    forecast_service = RecordingForecastService()
    telemetry = InMemoryTelemetrySink()
    runner = ForecastServiceMarketRunner(
        settings,
        operation_id="op_experiment_123",
        telemetry_sink=telemetry,
        forecast_service=forecast_service,
        runtime_inputs=_bound_runtime_inputs(settings, tmp_path),
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")
    authorized_question = MarketCompiler().compile_question(
        KalshiMarket(
            ticker=spec.ticker,
            title="Will the event happen?",
            rules_primary="Resolves Yes if the event happens.",
            settlement_sources=("Official source",),
        )
    )
    authorized_contract = sha256_json(authorized_question.model_dump(mode="json"))

    execution = await runner.run_market(
        spec,
        spec.ticker,
        authorized_contract_fingerprint=authorized_contract,
    )

    assert runner.provider == "vertex"
    assert runner.model == "gemini-3.8-flash"
    assert runner.thinking_level == "high"
    assert runner.agent_count == 1
    assert runner.max_retries == 2
    assert runner.firecrawl_enabled
    assert len(runner.agent_roster_fingerprint) == 64
    assert len(runner.runtime_config_fingerprint) == 64
    assert len(execution.run_id) <= 64
    assert execution.run_id == runner.run_id_for(spec.ticker)
    assert execution.result.execution_mode is RunExecutionMode.EXPERIMENT
    request = forecast_service.requests[0]
    assert request.execution_mode is RunExecutionMode.EXPERIMENT
    assert request.telemetry_sink is telemetry
    assert request.expected_config_fingerprint == runner.runtime_config_fingerprint
    assert request.question_validator is None
    assert forecast_service.run_ids == [execution.run_id]


def test_forecast_service_runner_run_ids_are_deterministic_and_operation_scoped(
    tmp_path: Path,
) -> None:
    settings = _runner_settings(tmp_path)
    runtime_inputs = _bound_runtime_inputs(settings, tmp_path)
    first = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-one",
        runtime_inputs=runtime_inputs,
    )
    repeated = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-one",
        runtime_inputs=runtime_inputs,
    )
    different = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-two",
        runtime_inputs=runtime_inputs,
    )
    ticker = "KXONE-26DEC31-T1"

    assert first.run_id_for(ticker) == repeated.run_id_for(ticker)
    assert first.run_id_for(ticker) != different.run_id_for(ticker)
    assert len(first.run_id_for(ticker)) <= 64


async def test_forecast_service_runner_failure_keeps_durable_request_contract(
    tmp_path: Path,
) -> None:
    settings = _runner_settings(tmp_path)
    forecast_service = RecordingForecastService(fail=True)
    runner = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-failure",
        forecast_service=forecast_service,
        runtime_inputs=_bound_runtime_inputs(settings, tmp_path),
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")

    with pytest.raises(RuntimeError, match="forecast execution failed"):
        await runner.run_market(
            spec,
            spec.ticker,
            authorized_contract_fingerprint="c" * 64,
        )

    assert forecast_service.requests[0].execution_mode is RunExecutionMode.EXPERIMENT
    assert forecast_service.run_ids == [runner.run_id_for(spec.ticker)]


async def test_forecast_service_runner_persists_failed_run_immediately(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _runner_settings(tmp_path)

    def fake_market_client(**kwargs: object) -> FailingMarketClient:
        del kwargs
        return FailingMarketClient()

    def fake_llm_client(settings: Settings, **kwargs: object) -> object:
        del settings, kwargs
        return object()

    monkeypatch.setattr(
        forecasting_service,
        "validate_real_forecast_mode",
        lambda **kwargs: None,
    )
    monkeypatch.setattr(forecasting_service, "build_market_client", fake_market_client)
    monkeypatch.setattr(forecasting_service, "build_llm_client", fake_llm_client)
    monkeypatch.setattr(
        forecasting_service,
        "build_research_engine",
        lambda *args, **kwargs: DeterministicResearchEngine(),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_forecasting_engine",
        lambda *args, **kwargs: DeterministicForecastingEngine(),
    )
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    runtime_inputs = _bound_runtime_inputs(settings, tmp_path)
    monkeypatch.setattr(
        forecasting_service,
        "capture_runtime_inputs",
        lambda *args, **kwargs: runtime_inputs,
    )
    runner = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-db-failure",
        session_factory=factory,
        runtime_inputs=runtime_inputs,
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")
    run_id = runner.run_id_for(spec.ticker)
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id="operation-db-failure",
            kind=OperationKind.EXPERIMENT,
            idempotency_key="operation-db-failure-key",
            request=_experiment_operation_request(
                runner,
                ticker=spec.ticker,
                contract_fingerprint="c" * 64,
            ),
        )
        repository.claim_next()

    with pytest.raises(RuntimeError, match="market ingestion failed"):
        await runner.run_market(
            spec,
            spec.ticker,
            authorized_contract_fingerprint="c" * 64,
        )

    with session_scope(factory) as session:
        row = session.get(ForecastRunRow, run_id)
    assert row is not None
    assert row.status == "failed"
    assert row.execution_mode == RunExecutionMode.EXPERIMENT.value
    assert row.error_type == "RuntimeError"
    trace = runner.load_run_usage(spec.ticker)
    assert trace is not None
    assert trace.run_id == run_id
    assert trace.status is RunStatus.FAILED
    assert trace.observed_usage == ExperimentObservedUsage(
        complete=False,
        gemini_calls=0,
        gemini_provider_requests=0,
        firecrawl_search_requests=0,
        firecrawl_scrape_requests=0,
        firecrawl_reported_or_estimated_credits=0,
    )


async def test_forecast_service_runner_persists_trace_when_result_write_fails(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _runner_settings(tmp_path)
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    runtime_inputs = _bound_runtime_inputs(settings, tmp_path)
    monkeypatch.setattr(
        forecasting_service,
        "validate_real_forecast_mode",
        lambda **kwargs: None,
    )
    monkeypatch.setattr(
        forecasting_service,
        "capture_runtime_inputs",
        lambda *args, **kwargs: runtime_inputs,
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_llm_client",
        lambda *args, **kwargs: object(),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_research_engine",
        lambda *args, **kwargs: DeterministicResearchEngine(),
    )
    monkeypatch.setattr(
        forecasting_service,
        "build_forecasting_engine",
        lambda *args, **kwargs: DeterministicForecastingEngine(),
    )

    def fail_result_persistence(**kwargs: object) -> None:
        del kwargs
        raise OSError("experiment result transaction failed")

    monkeypatch.setattr(
        forecasting_service,
        "persist_forecast_result",
        fail_result_persistence,
    )
    operation_id = "operation-result-persistence-failure"
    runner = ForecastServiceMarketRunner(
        settings,
        operation_id=operation_id,
        forecast_service=CompletedResultForecastService(
            settings,
            session_factory=factory,
        ),
        session_factory=factory,
        runtime_inputs=runtime_inputs,
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")
    authorized_result = await _forecast_result(spec.ticker, call_model=GEMINI_MODEL)
    contract_fingerprint = sha256_json(
        authorized_result.question.model_dump(mode="json")
    )
    with session_scope(factory) as session:
        repository = OperationRepository(session)
        repository.submit(
            operation_id=operation_id,
            kind=OperationKind.EXPERIMENT,
            idempotency_key="operation-result-persistence-failure-key",
            request=_experiment_operation_request(
                runner,
                ticker=spec.ticker,
                contract_fingerprint=contract_fingerprint,
            ),
        )
        repository.claim_next()

    with pytest.raises(OSError, match="experiment result transaction failed"):
        await runner.run_market(
            spec,
            spec.ticker,
            authorized_contract_fingerprint=contract_fingerprint,
        )

    run_id = runner.run_id_for(spec.ticker)
    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, run_id)
        stages = tuple(
            session.scalars(
                select(RunStageRow)
                .where(RunStageRow.run_id == run_id)
                .order_by(RunStageRow.id)
            )
        )
        llm_calls = tuple(
            session.scalars(
                select(LLMCallRow)
                .where(LLMCallRow.run_id == run_id)
                .order_by(LLMCallRow.sequence)
            )
        )
        tool_calls = tuple(
            session.scalars(
                select(ToolCallRow).where(ToolCallRow.run_id == run_id)
            )
        )

    assert run is not None
    assert run.status == RunStatus.FAILED.value
    assert run.error_type == "OSError"
    assert stages
    assert stages[-1].name == "recommendation"
    assert len(llm_calls) == 26
    assert all(call.provider == "vertex-gemini" for call in llm_calls)
    assert [(call.tool_id, call.succeeded) for call in tool_calls] == [
        ("web_search", True)
    ]
    trace = runner.load_run_usage(spec.ticker)
    assert trace is not None
    assert trace.status is RunStatus.FAILED
    assert trace.observed_usage == ExperimentObservedUsage(
        complete=False,
        gemini_calls=26,
        gemini_provider_requests=26,
        firecrawl_search_requests=1,
        firecrawl_scrape_requests=0,
        firecrawl_reported_or_estimated_credits=2,
    )


def test_forecast_service_rejects_a_rehashed_but_unauthorized_experiment_contract(
    tmp_path: Path,
) -> None:
    settings = _runner_settings(tmp_path)
    runner = ForecastServiceMarketRunner(
        settings,
        operation_id="operation-authorization-drift",
        forecast_service=RecordingForecastService(),
        runtime_inputs=_bound_runtime_inputs(settings, tmp_path),
    )
    ticker = "KXONE-26DEC31-T1"
    request = _experiment_operation_request(
        runner,
        ticker=ticker,
        contract_fingerprint="c" * 64,
    )
    request["market_contract_fingerprints"] = ["e" * 64]

    with pytest.raises(ForecastRequestError, match="authorization no longer matches"):
        forecasting_service._validate_experiment_operation_authorization(
            operation_kind=OperationKind.EXPERIMENT,
            operation_request=request,
            market_ticker=ticker,
            expected_config_fingerprint=runner.runtime_config_fingerprint,
        )


def _service(
    repository_root: Path,
    *,
    listing: FakeListingClient,
    runner: FakeMarketRunner,
    blob_store: BlobStore | None = None,
) -> EdgeAuditExperimentService:
    return EdgeAuditExperimentService(
        catalog=ExperimentCatalog(repository_root),
        blob_store=blob_store or BlobStore(repository_root / "data" / "blobs"),
        listing_client=listing,
        market_runner=runner,
    )


def _runner_settings(tmp_path: Path) -> Settings:
    agent_path = tmp_path / "agents.toml"
    agent_path.write_text(
        """
[[agents]]
id = "base_rate"
name = "Base-rate forecaster"
role = "base_rate"
weight = 1.0
""".strip(),
        encoding="utf-8",
    )
    return Settings(
        database=DatabaseSettings(url=f"sqlite:///{tmp_path / 'oracle.sqlite3'}"),
        storage=StorageSettings(blob_dir=tmp_path / "blobs"),
        tools=ToolSettings(
            live_api_enabled=True,
            live_web_enabled=True,
        ),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test",
            demo_base_url="https://demo.kalshi.test",
        ),
        llm=LLMSettings(vertex_project="test-project"),
        forecasting=ForecastingSettings(agent_registry_path=agent_path),
    )


def _experiment_operation_request(
    runner: ForecastServiceMarketRunner,
    *,
    ticker: str,
    contract_fingerprint: str,
) -> dict[str, JsonValue]:
    market_count = 1
    gemini_calls_per_market = 2 + 4 * runner.agent_count
    authorization_payload: dict[str, JsonValue] = {
        "catalog_id": "experiment_test",
        "config_fingerprint": "d" * 64,
        "tickers": [ticker],
        "provider": runner.provider,
        "model": runner.model,
        "thinking_level": runner.thinking_level,
        "agent_count": runner.agent_count,
        "agent_roster_fingerprint": runner.agent_roster_fingerprint,
        "runtime_config_fingerprint": runner.runtime_config_fingerprint,
        "market_contract_fingerprints": [contract_fingerprint],
        "max_retries": runner.max_retries,
        "gemini_calls_per_market": gemini_calls_per_market,
        "gemini_call_ceiling": gemini_calls_per_market * market_count,
        "gemini_provider_request_ceiling": (
            gemini_calls_per_market * market_count * (runner.max_retries + 1)
        ),
        "firecrawl_search_request_ceiling": 4 * market_count,
        "firecrawl_scrape_request_ceiling": 6 * market_count,
        "firecrawl_credit_ceiling": 14 * market_count,
    }
    return {
        **authorization_payload,
        "market_count": market_count,
        "authorization_fingerprint": sha256_json(authorization_payload),
        "preflight_hash": "f" * 64,
        "uses_live_gemini": True,
        "uses_firecrawl": True,
        "uses_network": True,
        "live_cost_confirmed": True,
        "confirmation_generation": 1,
    }


def _bound_runtime_inputs(settings: Settings, tmp_path: Path) -> RuntimeInputs:
    inputs = capture_runtime_inputs(settings)
    binding = ADCCredentialBinding(
        gcloud_path=tmp_path / "gcloud",
        gcloud_content_hash="a" * 64,
        adc_locator_kind="environment",
        adc_path=tmp_path / "test-adc-source",
        adc_source_fingerprint="b" * 64,
        routing_environment=(),
        routing_environment_fingerprint="c" * 64,
        principal_fingerprint="d" * 64,
        initial_access_token="test-access-token",
        initial_cache_seconds=3000.0,
    )
    return replace(
        inputs,
        provider_routing=replace(
            inputs.provider_routing,
            vertex_adc_binding=binding,
            vertex_adc_error=None,
        ),
    )


def _write_config(
    repository_root: Path,
    *,
    tickers: tuple[str, ...],
    min_valid_markets: int | None = None,
) -> Path:
    minimum = min_valid_markets if min_valid_markets is not None else len(tickers)
    market_blocks = "\n".join(
        (
            "[[markets]]\n"
            f'ticker = "{ticker}"\n'
            f'label = "Market {index}"\n'
            'domain = "test"\n'
            f'series_ticker = "KX{index}"\n'
        )
        for index, ticker in enumerate(tickers, start=1)
    )
    return _write_raw_config(
        repository_root,
        market_blocks,
        min_valid_markets=minimum,
    )


def _live_market_payload(
    ticker: str,
    *,
    status: str = "active",
    title: str = "Will the event happen?",
    yes_bid: str = "0.40",
) -> dict[str, JsonValue]:
    return {
        "market": {
            "ticker": ticker,
            "event_ticker": ticker.split("-", maxsplit=1)[0],
            "title": title,
            "rules_primary": "Resolves Yes if the event happens.",
            "settlement_sources": "Official source",
            "status": status,
            "yes_bid_dollars": yes_bid,
            "yes_ask_dollars": "0.44",
            "no_bid_dollars": "0.55",
            "no_ask_dollars": "0.60",
        }
    }


def _write_raw_config(
    repository_root: Path,
    market_blocks: str,
    *,
    min_valid_markets: int = 1,
) -> Path:
    config_root = repository_root / "config" / "experiments"
    config_root.mkdir(parents=True, exist_ok=True)
    path = config_root / "edge_audit.toml"
    path.write_text(
        (
            'experiment_id = "edge_audit_test"\n'
            'output_dir = "data/experiments/test"\n'
            f"min_valid_markets = {min_valid_markets}\n\n"
            f"{market_blocks}"
        ),
        encoding="utf-8",
    )
    return path


async def _forecast_result(
    ticker: str,
    *,
    call_model: str,
    call_thinking_level: str | None = GEMINI_THINKING_LEVEL,
    retry_count: int = 0,
    tool_results: tuple[ToolExecutionResult, ...] = (),
    blob_store: BlobStore | None = None,
) -> ForecastRunResult:
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker=ticker,
                event_ticker=ticker.split("-", maxsplit=1)[0],
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(
                    yes_bid=0.4,
                    yes_ask=0.44,
                    no_bid=0.55,
                    no_ask=0.6,
                    liquidity=100.0,
                ),
            )
        ),
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store) if blob_store is not None else None
        ),
        forecasting_engine=DeterministicForecastingEngine(),
        execution_mode=RunExecutionMode.SMOKE,
    ).run(ticker)
    calls = tuple(
        LLMCallRecord(
            sequence=index,
            prompt_name="test",
            prompt_version="v1",
            provider="vertex-gemini",
            model=call_model,
            input_hash="a" * 64,
            output_hash="b" * 64,
            latency_ms=1,
            retry_count=retry_count,
            provider_request_count=retry_count + 1,
            status="completed",
            metadata=(
                {"provider_thinking_level": call_thinking_level}
                if call_thinking_level is not None
                else {}
            ),
        )
        for index in range(1, 27)
    )
    return result.model_copy(
        update={
            "execution_mode": RunExecutionMode.EXPERIMENT,
            "llm_calls": calls,
            "tool_results": tool_results,
        }
    )


def _firecrawl_result(
    tool_id: str,
    *,
    credits: int,
    succeeded: bool = True,
) -> ToolExecutionResult:
    credit_key = "credits_used" if tool_id == "web_search" or not succeeded else "estimated_credits"
    return ToolExecutionResult(
        request=ToolRequest(
            request_id=f"request-{tool_id}",
            tool_id=tool_id,
            phase=ForecastPhase.BLIND,
            query="test query",
        ),
        visibility=VisibilityPhase.BLIND,
        cache_key=f"cache-{tool_id}",
        cached=False,
        succeeded=succeeded,
        error=None if succeeded else "FirecrawlResponseError: provider response rejected",
        latency_ms=1,
        artifact_hash=None,
        payload=ToolResultPayload(
            raw_output={
                "provider": "firecrawl",
                "operation": "search" if tool_id == "web_search" else "scrape",
                credit_key: credits,
            }
        ),
    )


def _run_usage_trace(
    run_id: str,
    tool_results: tuple[ToolExecutionResult, ...],
    calls: tuple[LLMCallRecord, ...],
    *,
    status: RunStatus = RunStatus.COMPLETED,
) -> ExperimentRunUsageTrace:
    search_requests = 0
    scrape_requests = 0
    credits = 0
    complete = status is RunStatus.COMPLETED and all(
        call.status == "completed" and call.provider_request_count is not None for call in calls
    )
    for result in tool_results:
        if result.cached or result.request.tool_id not in {"web_search", "web_fetch"}:
            continue
        if not result.succeeded:
            complete = False
        if result.request.tool_id == "web_search":
            search_requests += 1
        else:
            scrape_requests += 1
        credit = result.payload.raw_output.get("credits_used")
        if credit is None:
            credit = result.payload.raw_output.get("estimated_credits")
        if type(credit) is int and credit >= 0:
            credits += credit
        else:
            complete = False
    return ExperimentRunUsageTrace(
        run_id=run_id,
        status=status,
        observed_usage=ExperimentObservedUsage(
            complete=complete,
            gemini_calls=len(calls),
            gemini_provider_requests=sum(call.provider_request_count or 0 for call in calls),
            firecrawl_search_requests=search_requests,
            firecrawl_scrape_requests=scrape_requests,
            firecrawl_reported_or_estimated_credits=credits,
        ),
    )
