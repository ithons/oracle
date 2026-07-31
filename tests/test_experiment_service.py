from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pytest import MonkeyPatch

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
from oracle.core.types import ForecastPhase, JsonValue, VisibilityPhase
from oracle.experiments.edge_audit import (
    EdgeAuditForecastExecution,
    EdgeAuditMarketSpec,
    EdgeAuditProgress,
)
from oracle.llm.provider import LLMCallRecord
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.observability.telemetry import InMemoryTelemetrySink
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import ForecastRunResult, OracleWorkflow, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ForecastRunRow
from oracle.persistence.session import create_db_engine, create_session_factory, session_scope
from oracle.services import forecasting as forecasting_service
from oracle.services.experiments import (
    EdgeAuditExperimentService,
    ExperimentAuthorizationChangedError,
    ExperimentBasketUnavailableError,
    ExperimentCatalog,
    ExperimentCatalogError,
    ExperimentConfigChangedError,
    ExperimentProviderContractError,
    ForecastServiceMarketRunner,
)
from oracle.services.forecasting import ForecastRequest, ForecastResponse
from oracle.tools.schemas import ToolExecutionResult, ToolRequest, ToolResultPayload

_CREATED_AT = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


class FakeListingClient:
    def __init__(self, open_tickers: set[str]) -> None:
        self.open_tickers = open_tickers
        self.calls = 0

    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        self.calls += 1
        return {
            "markets": [
                {"ticker": ticker}
                for ticker in sorted(self.open_tickers)
            ]
        }


class FakeMarketRunner:
    provider = "vertex"
    model = GEMINI_MODEL
    thinking_level = GEMINI_THINKING_LEVEL
    agent_count = 6
    agent_roster_fingerprint = "f" * 64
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
    ) -> None:
        self.call_model = call_model
        self.call_thinking_level = call_thinking_level
        self.fail_tickers = fail_tickers or set()
        self.retry_count = retry_count
        self.tool_results = tool_results
        self.calls: list[str] = []

    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
    ) -> EdgeAuditForecastExecution:
        self.calls.append(resolved_ticker)
        if resolved_ticker in self.fail_tickers:
            raise RuntimeError("provider failed with secret-looking internal context")
        result = await _forecast_result(
            resolved_ticker,
            call_model=self.call_model,
            call_thinking_level=self.call_thinking_level,
            retry_count=self.retry_count,
            tool_results=self.tool_results,
        )
        return EdgeAuditForecastExecution(
            run_id=f"run_{resolved_ticker}",
            created_at=_CREATED_AT,
            result=result,
        )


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
    assert tuple(market.ticker for market in preflight.markets) == tickers
    assert preflight.model == "gemini-3.6-flash"
    assert preflight.thinking_level == "high"
    assert preflight.authorization_fingerprint is not None
    assert preflight.gemini_calls_per_market == 26
    assert preflight.gemini_call_ceiling == 52
    assert preflight.gemini_provider_request_ceiling == 156
    assert preflight.firecrawl_search_request_ceiling == 8
    assert preflight.firecrawl_scrape_request_ceiling == 12
    assert preflight.firecrawl_credit_ceiling == 28
    assert "52 Gemini generation calls" in preflight.confirmation_text
    assert listing.calls == 2
    assert runner.calls == []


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

    with pytest.raises(asyncio.CancelledError):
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
        match=r"must use gemini-3\.6-flash",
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
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")

    execution = await runner.run_market(spec, spec.ticker)

    assert runner.provider == "vertex"
    assert runner.model == "gemini-3.6-flash"
    assert runner.thinking_level == "high"
    assert runner.agent_count == 1
    assert runner.max_retries == 2
    assert runner.firecrawl_enabled
    assert len(runner.agent_roster_fingerprint) == 64
    assert len(execution.run_id) <= 64
    assert execution.run_id == runner.run_id_for(spec.ticker)
    assert execution.result.execution_mode is RunExecutionMode.EXPERIMENT
    request = forecast_service.requests[0]
    assert request.persist
    assert request.execution_mode is RunExecutionMode.EXPERIMENT
    assert request.telemetry_sink is telemetry
    assert forecast_service.run_ids == [execution.run_id]


def test_forecast_service_runner_run_ids_are_deterministic_and_operation_scoped(
    tmp_path: Path,
) -> None:
    settings = _runner_settings(tmp_path)
    first = ForecastServiceMarketRunner(settings, operation_id="operation-one")
    repeated = ForecastServiceMarketRunner(settings, operation_id="operation-one")
    different = ForecastServiceMarketRunner(settings, operation_id="operation-two")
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
    )
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")

    with pytest.raises(RuntimeError, match="forecast execution failed"):
        await runner.run_market(spec, spec.ticker)

    assert forecast_service.requests[0].persist
    assert (
        forecast_service.requests[0].execution_mode
        is RunExecutionMode.EXPERIMENT
    )
    assert forecast_service.run_ids == [runner.run_id_for(spec.ticker)]


async def test_forecast_service_runner_persists_failed_run_immediately(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    settings = _runner_settings(tmp_path)

    def fake_market_client(**kwargs: object) -> FailingMarketClient:
        del kwargs
        return FailingMarketClient()

    def fake_llm_client(settings: Settings) -> object:
        del settings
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
    runner = ForecastServiceMarketRunner(settings, operation_id="operation-db-failure")
    spec = EdgeAuditMarketSpec(ticker="KXONE-26DEC31-T1")
    run_id = runner.run_id_for(spec.ticker)

    with pytest.raises(RuntimeError, match="market ingestion failed"):
        await runner.run_market(spec, spec.ticker)

    engine = create_db_engine(settings.database.url)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        row = session.get(ForecastRunRow, run_id)
    assert row is not None
    assert row.status == "failed"
    assert row.execution_mode == RunExecutionMode.EXPERIMENT.value
    assert row.error_type == "RuntimeError"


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
            bootstrap_enabled=False,
            live_web_enabled=True,
        ),
        kalshi=KalshiSettings(
            base_url="https://kalshi.test",
            demo_base_url="https://demo.kalshi.test",
        ),
        llm=LLMSettings(vertex_project="test-project"),
        forecasting=ForecastingSettings(agent_registry_path=agent_path),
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
        research_engine=DeterministicResearchEngine(),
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


def _firecrawl_result(tool_id: str, *, credits: int) -> ToolExecutionResult:
    credit_key = "credits_used" if tool_id == "web_search" else "estimated_credits"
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
