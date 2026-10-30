from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.trading_routes import trading_system_payload
from oracle.core.types import JsonValue
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    CampaignSupervisorStateRow,
    ContractVersionRow,
    ForecastJobRow,
    ForecastRunRow,
    MarketRow,
    OperationKind,
    PortfolioEquityMarkRow,
    ResearchQualityReportRow,
    TradingAlertRow,
    ValuationRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import (
    PortfolioRiskHaltRepository,
    TradingRuntimeRepository,
)
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_errors import (
    CampaignDispatchBlockedError,
    CampaignJobRejectedError,
    CampaignMandatePinError,
)
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_supervisor import (
    MAX_JOB_ATTEMPTS,
    MAX_TRADE_ATTEMPTS,
    CampaignSupervisor,
    job_idempotency_key,
    maximum_forecast_envelope,
)
from oracle.services.campaign_usage import CampaignRunCost, CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.execution import OperationBusyError
from oracle.services.preflight import forecast_gemini_call_ceiling
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    AccountEnvironment,
    CampaignMandate,
    ForecastMode,
    OperatingModes,
    ResearchQualityFloor,
    StrategyId,
    StrategyRules,
    TradingMode,
)
from tests.test_campaign_universe import _NOW, FakeUniverseClient, _mandate, _market
from tests.test_cli_builders import _settings
from tests.test_trading_api import _seed_trading_reads

_ENVELOPE = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500)


class _RecordingUniverseEngine:
    def __init__(self) -> None:
        self.mandates: list[str] = []

    async def scan(
        self,
        mandate: CampaignMandate,
        *,
        now: datetime,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> None:
        del now, is_cancelled
        self.mandates.append(mandate.id)


@dataclass
class _CountingPoller:
    polls: int = 0
    error: Exception | None = None

    async def poll(self) -> int:
        self.polls += 1
        if self.error is not None:
            raise self.error
        return 0


@dataclass
class _FakeDispatcher:
    factory: sessionmaker[Session]
    errors: dict[str, list[Exception]] = field(default_factory=dict)
    submitted: list[str] = field(default_factory=list)

    async def submit_campaign_forecast(
        self,
        *,
        job_id: str,
        market: str,
        expected_config_fingerprint: str,
        idempotency_key: str,
        profile: object = None,
    ) -> object:
        del expected_config_fingerprint, job_id, profile
        pending = self.errors.get(market)
        if pending:
            raise pending.pop(0)
        with self.factory.begin() as session:
            record = OperationRepository(session).submit(
                operation_id=f"op-{len(self.submitted)}-{market}",
                kind=OperationKind.FORECAST,
                idempotency_key=idempotency_key,
                request={"market": market},
                created_at=_NOW,
            )
        self.submitted.append(market)
        return record


@dataclass
class _FakeMaterializer:
    floors: list[ResearchQualityFloor] = field(default_factory=list)

    def materialize(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        min_research_quality: ResearchQualityFloor = ResearchQualityFloor.PASS,
        strategies: tuple[StrategyId, ...] = (),
        rules: StrategyRules | None = None,
    ) -> tuple[str, ...]:
        del idempotency_key, strategies, rules
        self.floors.append(min_research_quality)
        return (f"signal-a-{job_id}", f"signal-b-{job_id}")


@dataclass
class _FakeDecisions:
    failures: int = 0
    decided: list[str] = field(default_factory=list)

    async def decide(self, *, mandate: CampaignMandate, signal_id: str) -> None:
        del mandate
        if self.failures and signal_id.startswith("signal-a"):
            self.failures -= 1
            raise RuntimeError("order book unavailable")
        self.decided.append(signal_id)


@dataclass
class _CountingFinalizer:
    inner: CampaignUsageFinalizer
    calls: int = 0

    def finalize(self, *, job_id: str, run_id: str | None, now: datetime) -> CampaignRunCost:
        self.calls += 1
        return self.inner.finalize(job_id=job_id, run_id=None, now=now)

    def release(self, *, job_id: str, now: datetime) -> None:
        self.inner.release(job_id=job_id, now=now)


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _paper(factory: sessionmaker[Session]) -> None:
    with factory.begin() as session:
        repository = TradingRuntimeRepository(session)
        runtime = repository.get_or_create()
        repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.PAPER,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=runtime.version,
        )


async def _campaign(
    factory: sessionmaker[Session],
    tickers: tuple[str, ...],
) -> tuple[CampaignMandate, tuple[str, ...]]:
    mandate = _mandate(max_daily_forecasts=len(tickers), max_forecasts=len(tickers))
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            tuple(
                _market(ticker, category=f"Category{index}", volume=500 - index)
                for index, ticker in enumerate(tickers)
            )
        ),
        per_forecast_budget=_ENVELOPE,
    ).scan(mandate, now=_NOW)
    return mandate, scan.scheduled_job_ids


def _supervisor(
    factory: sessionmaker[Session],
    *,
    clock: Callable[[], datetime] = lambda: _NOW,
    settlement: _CountingPoller | None = None,
    valuation: _CountingPoller | None = None,
    decisions: _FakeDecisions | None = None,
    materializer: _FakeMaterializer | None = None,
    finalizer: _CountingFinalizer | None = None,
) -> tuple[CampaignSupervisor, _RecordingUniverseEngine]:
    universe = _RecordingUniverseEngine()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, universe),
        clock=clock,
        settlement_service=cast(CampaignSettlementService, settlement or _CountingPoller()),
        valuation_service=cast(CampaignValuationService, valuation or _CountingPoller()),
        decision_service=cast(CampaignDecisionService, decisions or _FakeDecisions()),
        signal_materializer=cast(CampaignSignalMaterializer, materializer or _FakeMaterializer()),
        usage_finalizer=cast(
            CampaignUsageFinalizer,
            finalizer or _CountingFinalizer(CampaignUsageFinalizer(factory)),
        ),
    )
    return supervisor, universe


def _finish(
    factory: sessionmaker[Session],
    job_id: str,
    *,
    succeeded: bool,
    quality: str = "PASS",
    generation: int = 0,
) -> None:
    key = job_idempotency_key(job_id, generation)
    with factory.begin() as session:
        repository = OperationRepository(session)
        operation = repository.get_by_idempotency_key(key)
        assert operation is not None
        repository.claim_next(started_at=_NOW)
        if not succeeded:
            repository.mark_failed(
                operation.operation_id, error_type="ProviderError", error_message="boom"
            )
            return
        run_id = f"run-{job_id}"
        if session.get(MarketRow, "KX-RUN") is None:
            session.add(MarketRow(ticker="KX-RUN", title="Run market"))
        config_hash = ConfigSnapshotRepository(session).save({"run": job_id})
        run = ForecastRunRow(
            id=run_id,
            requested_market="KX-RUN",
            market_ticker="KX-RUN",
            status="running",
            execution_mode="live",
            config_hash=config_hash,
            created_at=_NOW,
            completed_at=None,
            error_type=None,
            error_message=None,
        )
        session.add(run)
        session.flush()
        session.add(
            ResearchQualityReportRow(
                run_id=run_id,
                version=1,
                status=quality,
                issues_json=[],
                metrics_json={},
                generated_at=_NOW,
            )
        )
        session.flush()
        repository.link_run(operation.operation_id, run_id, linked_at=_NOW)
        run.status = "completed"
        run.completed_at = _NOW
        session.flush()
        repository.mark_succeeded(operation.operation_id, result={"run_id": run_id})


def _jobs(factory: sessionmaker[Session]) -> dict[str, ForecastJobRow]:
    with factory() as session:
        return {job.id: job for job in session.scalars(select(ForecastJobRow))}


def _alert_codes(factory: sessionmaker[Session]) -> list[str]:
    with factory() as session:
        return sorted(alert.code for alert in session.scalars(select(TradingAlertRow)))


def _released(factory: sessionmaker[Session], job_id: str) -> bool:
    with factory() as session:
        job = session.get(ForecastJobRow, job_id)
        assert job is not None
        repository = CampaignProviderBudgetRepository(session)
        finalization = repository.finalization(job.provider_reservation_id)
        return finalization is not None and finalization.consumed.forecast_count == 0


async def test_campaign_supervisor_polls_positions_without_an_active_mandate() -> None:
    factory = _factory()
    settlement, valuation = _CountingPoller(), _CountingPoller()
    supervisor, universe = _supervisor(factory, settlement=settlement, valuation=valuation)

    failures = await supervisor.run_once()

    assert failures == 0
    assert universe.mandates == []
    assert (settlement.polls, valuation.polls) == (1, 1)


@pytest.mark.parametrize("state", ["disabled", "stopped", "expired"])
async def test_settlement_and_valuation_outlive_trading_authority(state: str) -> None:
    factory = _factory()
    await _campaign(factory, ("KX-A",))
    with factory.begin() as session:
        repository = TradingRuntimeRepository(session)
        runtime = repository.get_or_create()
        if state == "disabled":
            repository.set_modes(
                OperatingModes(
                    forecast_mode=ForecastMode.PROVIDER_BACKED,
                    trading_mode=TradingMode.DISABLED,
                    account_environment=AccountEnvironment.NONE,
                ),
                expected_version=runtime.version,
            )
        elif state == "stopped":
            repository.emergency_stop(expected_version=runtime.version)
    clock = (lambda: _NOW + timedelta(weeks=9)) if state == "expired" else (lambda: _NOW)
    settlement, valuation = _CountingPoller(), _CountingPoller()
    supervisor, universe = _supervisor(
        factory, clock=clock, settlement=settlement, valuation=valuation
    )
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert (settlement.polls, valuation.polls) == (1, 1)
    assert universe.mandates == []
    assert dispatcher.submitted == []


async def test_a_portfolio_halt_never_stops_scans_dispatch_or_its_sibling() -> None:
    factory = _factory()
    mandate, _job_ids = await _campaign(factory, ("KX-A",))
    with factory.begin() as session:
        PortfolioRiskHaltRepository(session).halt(
            portfolio_id=campaign_portfolio_id(mandate.id, "blind_aggregate"),
            mandate_id=mandate.id,
            strategy="blind_aggregate",
            halted_at=_NOW,
            risk_decision_id=None,
            detail="test halt",
        )
        # A latch left by an older build must not wedge the campaign either.
        repository = TradingRuntimeRepository(session)
        repository.latch_risk_halt(
            expected_version=repository.get_or_create().version,
            alert_id="alert-legacy-halt",
            code="drawdown_halt",
            detail="legacy global latch",
        )
    supervisor, universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert universe.mandates == [mandate.id]
    assert dispatcher.submitted == ["KX-A"]


async def test_a_failing_step_never_blocks_the_rest_of_the_tick() -> None:
    factory = _factory()
    mandate, _jobs_ids = await _campaign(factory, ("KX-A",))
    settlement = _CountingPoller(error=RuntimeError("exchange down"))
    valuation = _CountingPoller()
    supervisor, universe = _supervisor(factory, settlement=settlement, valuation=valuation)
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    failures = await supervisor.run_once()
    again = await supervisor.run_once()

    assert (failures, again) == (1, 1)
    assert valuation.polls == 2
    assert universe.mandates == [mandate.id, mandate.id]
    assert dispatcher.submitted == ["KX-A"]
    # Alerts are deduplicated per step, day and error type.
    assert _alert_codes(factory) == ["supervisor_settlement_failed"]
    with factory() as session:
        state = session.get(CampaignSupervisorStateRow, 1)
        assert state is not None
        assert state.last_tick_errors == 1


async def test_a_rejected_job_never_blocks_the_queue_and_is_eventually_released() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-BAD", "KX-GOOD"))
    tickers = _ticker_by_job(factory)
    bad = next(job for job in job_ids if tickers[job] == "KX-BAD")
    supervisor, _universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(
        factory,
        errors={"KX-BAD": [CampaignJobRejectedError("market closed")] * MAX_JOB_ATTEMPTS},
    )
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert dispatcher.submitted == ["KX-GOOD"]
    assert _jobs(factory)[bad].attempts == 1
    for job_id, ticker in tickers.items():
        if ticker == "KX-GOOD":
            _finish(factory, job_id, succeeded=False)
    await supervisor.run_once()
    await supervisor.run_once()

    jobs = _jobs(factory)
    assert jobs[bad].status == "cancelled"
    assert jobs[bad].attempts == MAX_JOB_ATTEMPTS
    assert _released(factory, bad)
    assert "campaign_job_abandoned" in _alert_codes(factory)


async def test_a_pin_mismatch_blocks_dispatch_and_surfaces_a_blocking_alert() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A", "KX-B"))
    supervisor, _universe = _supervisor(factory)
    mismatch = CampaignMandatePinError(expected="a" * 64, observed="b" * 64)
    dispatcher = _FakeDispatcher(factory, errors={"KX-A": [mismatch] * 4})
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()
    await supervisor.run_once()

    assert dispatcher.submitted == []
    assert all(job.status == "scheduled" and job.attempts == 0 for job in _jobs(factory).values())
    assert _alert_codes(factory) == ["mandate_pin_mismatch"]
    with factory.begin() as session:
        system = trading_system_payload(session, now=_NOW)
    assert system.mandate_pin is not None
    assert system.mandate_pin.status == "mismatch"
    assert system.mandate_pin.blocking is True
    assert len(job_ids) == 2


async def test_a_blocked_dispatch_keeps_every_job_scheduled() -> None:
    factory = _factory()
    await _campaign(factory, ("KX-A", "KX-B"))
    supervisor, _universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(
        factory, errors={"KX-A": [CampaignDispatchBlockedError("ADC missing")] * 2}
    )
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert dispatcher.submitted == []
    assert {job.status for job in _jobs(factory).values()} == {"scheduled"}
    assert _alert_codes(factory) == ["campaign_dispatch_blocked"]
    with factory() as session:
        system = trading_system_payload(session, now=_NOW)
    # Readiness calls any non-match BLOCKED; the banner flag must agree.
    assert system.mandate_pin is not None
    assert (system.mandate_pin.status, system.mandate_pin.blocking) == ("error", True)


async def test_reconcile_retries_a_failed_trade_without_refinalizing_usage() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions(failures=1)
    finalizer = _CountingFinalizer(CampaignUsageFinalizer(factory))
    materializer = _FakeMaterializer()
    clock_value = [_NOW]
    supervisor, _universe = _supervisor(
        factory,
        decisions=decisions,
        finalizer=finalizer,
        materializer=materializer,
        clock=lambda: clock_value[0],
    )
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True, quality="DEGRADED")

    await supervisor.run_once()
    job = _jobs(factory)[job_ids[0]]
    assert (job.status, job.attempts) == ("running", 1)
    assert job.retry_after == _NOW + timedelta(minutes=15)

    # The retry waits out its backoff instead of hammering a degraded exchange.
    await supervisor.run_once()
    assert len(decisions.decided) == 1
    clock_value[0] = _NOW + timedelta(minutes=16)
    await supervisor.run_once()
    job = _jobs(factory)[job_ids[0]]

    assert job.status == "completed"
    assert job.research_quality == "degraded"
    assert finalizer.calls == 2
    assert materializer.floors == [ResearchQualityFloor.PASS, ResearchQualityFloor.PASS]
    assert sorted(decisions.decided) == sorted(
        [f"signal-b-{job.id}", f"signal-a-{job.id}", f"signal-b-{job.id}"]
    )


async def test_a_job_running_at_expiry_is_reconciled_without_trading() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions()
    clock_value = [_NOW]
    supervisor, _universe = _supervisor(factory, decisions=decisions, clock=lambda: clock_value[0])
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True)
    clock_value[0] = _NOW + timedelta(weeks=9)

    await supervisor.run_once()

    job = _jobs(factory)[job_ids[0]]
    assert job.status == "completed"
    assert job.research_quality == "pass"
    assert decisions.decided == []
    with factory() as session:
        assert (
            CampaignProviderBudgetRepository(session).finalization(job.provider_reservation_id)
            is not None
        )


async def test_scheduled_jobs_expire_before_their_market_closes() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    with factory() as session:
        job = session.get(ForecastJobRow, job_ids[0])
        assert job is not None
        contract = session.get(ContractVersionRow, job.contract_version_id)
        assert contract is not None
        close_time = contract.close_time
    supervisor, _universe = _supervisor(factory, clock=lambda: close_time - timedelta(minutes=30))
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert dispatcher.submitted == []
    assert _jobs(factory)[job_ids[0]].status == "cancelled"
    assert _released(factory, job_ids[0])


async def test_a_game_job_expires_before_tip_off_though_its_market_stays_open() -> None:
    factory = _factory()
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    game = {
        **_market("KX-GAME", category="Sports", volume=500),
        "close_time": (_NOW + timedelta(days=2)).isoformat(),
        "occurrence_datetime": (_NOW + timedelta(hours=6)).isoformat(),
        "expected_expiration_time": (_NOW + timedelta(hours=6)).isoformat(),
    }
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((game,)),
        per_forecast_budget=_ENVELOPE,
    ).scan(mandate, now=_NOW)
    (job_id,) = scan.scheduled_job_ids
    assert _jobs(factory)[job_id].trade_cutoff_at == _NOW + timedelta(hours=3)
    # Thirty minutes before tip-off: inside the dispatch lead, days before close.
    supervisor, _universe = _supervisor(
        factory, clock=lambda: _NOW + timedelta(hours=2, minutes=30)
    )
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert dispatcher.submitted == []
    assert _jobs(factory)[job_id].status == "cancelled"
    assert _released(factory, job_id)


async def test_a_job_displaced_past_a_day_keeps_its_slot_while_its_window_is_open() -> None:
    factory = _factory()
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    later = {
        **_market("KX-LATER", category="Economics", volume=500),
        "close_time": (_NOW + timedelta(days=4)).isoformat(),
    }
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((later,)),
        per_forecast_budget=_ENVELOPE,
    ).scan(mandate, now=_NOW)
    (job_id,) = scan.scheduled_job_ids
    assert _jobs(factory)[job_id].trade_cutoff_at is not None
    # Older than the 24h age rule, but days before its cutoff.
    supervisor, _universe = _supervisor(factory, clock=lambda: _NOW + timedelta(hours=25))
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert _jobs(factory)[job_id].status != "cancelled"
    assert len(dispatcher.submitted) == 1


async def test_ending_a_campaign_cancels_scheduled_work_and_releases_it() -> None:
    factory = _factory()
    mandate, job_ids = await _campaign(factory, ("KX-A",))
    with factory.begin() as session:
        CampaignMandateRepository(session).end(mandate.id, at=_NOW, reason="test")
    supervisor, universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert universe.mandates == []
    assert dispatcher.submitted == []
    assert _jobs(factory)[job_ids[0]].status == "cancelled"
    assert _released(factory, job_ids[0])


async def test_open_reservations_of_ended_jobs_are_swept_every_tick() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A", "KX-B"))
    tickers = _ticker_by_job(factory)
    dispatched = next(job for job in job_ids if tickers[job] == "KX-A")
    undispatched = next(job for job in job_ids if tickers[job] == "KX-B")
    supervisor, _universe = _supervisor(factory)
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    _finish(factory, dispatched, succeeded=False)
    # Simulate crashes between a status change and its reservation release.
    with factory.begin() as session:
        for job_id, status in ((dispatched, "failed"), (undispatched, "cancelled")):
            job = session.get(ForecastJobRow, job_id)
            assert job is not None
            job.status = status

    await supervisor.run_once()

    assert _released(factory, undispatched)
    with factory() as session:
        job = session.get(ForecastJobRow, dispatched)
        assert job is not None
        finalization = CampaignProviderBudgetRepository(session).finalization(
            job.provider_reservation_id
        )
    assert finalization is not None
    assert finalization.consumed.forecast_count == 1


async def test_idle_supervisor_queues_no_operations() -> None:
    # Outcome sync used to take the single operation slot that campaign forecasts need.
    factory = _factory()
    clock_value = [_NOW]
    supervisor, _universe = _supervisor(factory, clock=lambda: clock_value[0])
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    assert await supervisor.run_once() == 0
    clock_value[0] = _NOW + timedelta(hours=7)
    assert await supervisor.run_once() == 0

    with factory() as session:
        assert OperationRepository(session).list_operations() == ()
    assert dispatcher.submitted == []


async def test_a_busy_worker_defers_dispatch_without_counting_an_attempt() -> None:
    factory = _factory()
    await _campaign(factory, ("KX-A",))
    supervisor, _universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(factory, errors={"KX-A": [OperationBusyError("busy")] * 2})
    supervisor.set_dispatcher(dispatcher)

    await supervisor.run_once()

    assert [job.attempts for job in _jobs(factory).values()] == [0]


async def test_valuation_polls_record_time_and_skip_unchanged_marks() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    book = cast(
        dict[str, JsonValue],
        {"orderbook_fp": {"yes_dollars": [["0.4500", "1.00"]], "no_dollars": []}},
    )

    class _Books:
        async def get_orderbook_payload(
            self, ticker: str, *, depth: int | None = None
        ) -> dict[str, JsonValue]:
            del ticker, depth
            return book

        async def get_event_metadata(self, event_ticker: str) -> dict[str, JsonValue]:
            return {"event_ticker": event_ticker, "series_ticker": ""}

        async def get_series_metadata(self, series_ticker: str) -> dict[str, JsonValue]:
            raise AssertionError(f"no series lookup expected for {series_ticker}")

    clock_value = [_NOW]
    service = CampaignValuationService(
        session_factory=factory, market_client=_Books(), clock=lambda: clock_value[0]
    )

    first = await service.poll()
    clock_value[0] = _NOW + timedelta(minutes=15)
    unchanged = await service.poll()
    book = cast(
        dict[str, JsonValue],
        {"orderbook_fp": {"yes_dollars": [["0.4800", "1.00"]], "no_dollars": []}},
    )
    clock_value[0] = _NOW + timedelta(minutes=30)
    changed = await service.poll()

    assert (first, unchanged, changed) == (1, 0, 1)
    with factory() as session:
        times = sorted(row.valued_at for row in session.scalars(select(ValuationRow)))
        marks = tuple(session.scalars(select(PortfolioEquityMarkRow)))
    assert times[-1] == _NOW + timedelta(minutes=30)
    # The unchanged poll records no equity mark; the changed one does.
    assert [mark.marked_at for mark in marks] == [_NOW, _NOW + timedelta(minutes=30)]
    assert _alert_codes(factory) == []


async def test_campaign_supervisor_stops_while_waiting() -> None:
    factory = _factory()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _RecordingUniverseEngine()),
        scan_interval=timedelta(hours=1),
    )

    await supervisor.start()
    await asyncio.sleep(0)
    await supervisor.stop()


async def test_a_restart_before_paid_work_redispatches_under_a_new_generation() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    supervisor, _universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)
    await supervisor.run_once()
    with factory.begin() as session:
        # A worker restart marks the still-queued operation interrupted.
        OperationRepository(session).reconcile_interrupted(interrupted_at=_NOW)

    await supervisor.run_once()

    job = _jobs(factory)[job_ids[0]]
    assert dispatcher.submitted == ["KX-A", "KX-A"]
    assert (job.status, job.dispatch_generation, job.attempts) == ("running", 1, 1)
    assert "interrupted before paid work" in (job.last_error or "")
    assert "campaign_job_interrupted" in _alert_codes(factory)
    with factory() as session:
        operations = OperationRepository(session)
        first = operations.get_by_idempotency_key(job_idempotency_key(job.id))
        second = operations.get_by_idempotency_key(job_idempotency_key(job.id, 1))
        assert first is not None and first.status.value == "interrupted"
        assert second is not None and second.status.value == "queued"
        # The reservation carries over unspent instead of burning the forecast slot.
        assert (
            CampaignProviderBudgetRepository(session).finalization(job.provider_reservation_id)
            is None
        )

    _finish(factory, job.id, succeeded=True, generation=1)
    await supervisor.run_once()
    assert _jobs(factory)[job.id].status == "completed"


async def test_a_restart_after_paid_work_fails_the_job_with_an_alert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    supervisor, _universe = _supervisor(factory)
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)
    await supervisor.run_once()
    with factory.begin() as session:
        OperationRepository(session).reconcile_interrupted(interrupted_at=_NOW)
    monkeypatch.setattr(CampaignSupervisor, "_paid_work_started", lambda _self, _job: True)

    await supervisor.run_once()

    job = _jobs(factory)[job_ids[0]]
    assert dispatcher.submitted == ["KX-A"]
    assert (job.status, job.attempts) == ("failed", 1)
    assert "after paid work started" in (job.last_error or "")
    assert "campaign_job_interrupted" in _alert_codes(factory)
    with factory() as session:
        assert (
            CampaignProviderBudgetRepository(session).finalization(job.provider_reservation_id)
            is not None
        )


async def test_a_backlog_from_yesterday_never_doubles_todays_dispatches() -> None:
    factory = _factory()
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=4)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    tickers = ("KX-A", "KX-B", "KX-C", "KX-D")
    engine = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            tuple(
                _market(ticker, category=f"Category{index}", volume=500 - index)
                for index, ticker in enumerate(tickers)
            )
        ),
        per_forecast_budget=_ENVELOPE,
    )
    midnight = datetime(_NOW.year, _NOW.month, _NOW.day, tzinfo=_NOW.tzinfo) + timedelta(days=1)
    late = await engine.scan(mandate, now=midnight - timedelta(minutes=10))
    early = await engine.scan(mandate, now=midnight + timedelta(minutes=5))
    assert len(late.scheduled_job_ids) == len(early.scheduled_job_ids) == 2
    clock_value = [midnight + timedelta(minutes=10)]
    supervisor, _universe = _supervisor(factory, clock=lambda: clock_value[0])
    dispatcher = _FakeDispatcher(factory)
    supervisor.set_dispatcher(dispatcher)

    for _ in range(4):
        await supervisor.run_once()
        for job in _jobs(factory).values():
            if job.status == "running":
                _finish(factory, job.id, succeeded=False)

    assert len(dispatcher.submitted) == 2
    assert sorted(job.status for job in _jobs(factory).values()) == [
        "failed",
        "failed",
        "scheduled",
        "scheduled",
    ]
    clock_value[0] = midnight + timedelta(days=1, minutes=1)
    await supervisor.run_once()
    assert len(dispatcher.submitted) == 3


@dataclass
class _BrokenFinalizer:
    inner: CampaignUsageFinalizer

    def finalize(self, *, job_id: str, run_id: str | None, now: datetime) -> CampaignRunCost:
        del job_id, run_id, now
        raise ValueError("rate cards unavailable")

    def release(self, *, job_id: str, now: datetime) -> None:
        self.inner.release(job_id=job_id, now=now)


async def test_a_pricing_failure_never_blocks_trading_a_finished_forecast() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _RecordingUniverseEngine()),
        clock=lambda: _NOW,
        decision_service=cast(CampaignDecisionService, decisions),
        signal_materializer=cast(CampaignSignalMaterializer, _FakeMaterializer()),
        usage_finalizer=cast(
            CampaignUsageFinalizer, _BrokenFinalizer(CampaignUsageFinalizer(factory))
        ),
    )
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True)

    await supervisor.run_once()

    job = _jobs(factory)[job_ids[0]]
    assert job.status == "completed"
    assert (job.attempts, len(decisions.decided)) == (0, 2)
    assert "campaign_finalize_failed" in _alert_codes(factory)


async def test_trading_a_paid_forecast_gives_up_as_completed_after_backoff() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions(failures=MAX_TRADE_ATTEMPTS)
    clock_value = [_NOW]
    supervisor, _universe = _supervisor(factory, decisions=decisions, clock=lambda: clock_value[0])
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    with factory.begin() as session:
        job = session.get(ForecastJobRow, job_ids[0])
        assert job is not None
        job.trade_cutoff_at = _NOW + timedelta(days=1, hours=12)
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True)

    for _ in range(MAX_TRADE_ATTEMPTS):
        await supervisor.run_once()
        retry_after = _jobs(factory)[job_ids[0]].retry_after
        if retry_after is not None:
            clock_value[0] = retry_after

    job = _jobs(factory)[job_ids[0]]
    assert (job.status, job.attempts) == ("completed", MAX_TRADE_ATTEMPTS)
    assert "campaign_trade_abandoned" in _alert_codes(factory)


def test_maximum_forecast_envelope_follows_the_roster_and_re_asks(tmp_path: Path) -> None:
    settings = _settings(tmp_path=tmp_path, registry_path=tmp_path / "tools.toml")

    envelope = maximum_forecast_envelope(settings)

    # The default profile: 2 research calls, triage and its re-ask, then per agent 4 calls
    # and 3 possible forecast re-asks for each of 3 agents.
    assert forecast_gemini_call_ceiling(ForecastProfile()) == 2 + 2 + 7 * 3 == 25
    assert envelope.gemini_calls == 25
    assert envelope.provider_attempts == 25 * (settings.llm.max_retries + 1)
    assert envelope.firecrawl_credits == 14
    assert envelope.input_tokens == 25 * settings.llm.max_input_bytes
    assert envelope.output_tokens == 25 * settings.llm.max_output_tokens
    assert envelope.cost_microdollars == 13_644_000
    lean = maximum_forecast_envelope(settings, ForecastProfile.preset(ForecastStagePreset.LEAN))
    assert lean.gemini_calls == 2 + 2 + 2 * 3 == 10
    assert lean.cost_microdollars == 5_457_600


def _ticker_by_job(factory: sessionmaker[Session]) -> dict[str, str]:
    with factory() as session:
        return {
            str(job_id): str(ticker)
            for job_id, ticker in session.execute(
                select(ForecastJobRow.id, ContractVersionRow.ticker).join(
                    ContractVersionRow,
                    ContractVersionRow.id == ForecastJobRow.contract_version_id,
                )
            ).all()
        }


async def test_a_forecast_finishing_after_its_trade_cutoff_is_priced_but_never_traded() -> None:
    factory = _factory()
    _mandate_row, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions()
    materializer = _FakeMaterializer()
    clock_value = [_NOW]
    supervisor, _universe = _supervisor(
        factory, decisions=decisions, materializer=materializer, clock=lambda: clock_value[0]
    )
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    with factory.begin() as session:
        job = session.get(ForecastJobRow, job_ids[0])
        assert job is not None
        job.trade_cutoff_at = _NOW + timedelta(hours=2)
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True)
    clock_value[0] = _NOW + timedelta(hours=2, minutes=30)
    alerts_before = _alert_codes(factory)

    await supervisor.run_once()

    job = _jobs(factory)[job_ids[0]]
    assert (job.status, job.attempts, job.last_error) == ("completed", 0, None)
    assert materializer.floors == []
    assert decisions.decided == []
    assert _alert_codes(factory) == alerts_before
    with factory() as session:
        assert (
            CampaignProviderBudgetRepository(session).finalization(job.provider_reservation_id)
            is not None
        )
