from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.forecasting.roster import parse_agent_roster
from oracle.market.kalshi_client import KalshiClient
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    CampaignSupervisorStateRow,
    ContractVersionRow,
    ForecastJobRow,
    ResearchQualityReportRow,
)
from oracle.persistence.repositories import OperationRepository
from oracle.persistence.trading_repositories import (
    TradingRuntimeRepository,
    TradingRuntimeState,
    record_trading_alert,
)
from oracle.providers.rate_cards import gemini_flash_list_cost_microdollars
from oracle.research.gathering import MAX_SCRAPE_REQUESTS_PER_RUN, MAX_SEARCH_REQUESTS_PER_RUN
from oracle.runtime_assets import resolve_runtime_path
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_errors import (
    CampaignDispatchBlockedError,
    CampaignJobRejectedError,
    CampaignMandatePinError,
)
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.execution import OperationBusyError
from oracle.services.preflight import (
    FIRECRAWL_CREDIT_CEILING,
    forecast_gemini_call_ceiling,
)
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import (
    AlertSeverity,
    CampaignMandate,
    ForecastMode,
    TradingMode,
)
from oracle.trading.universe import trading_window_closed

logger = logging.getLogger(__name__)

MAX_JOB_ATTEMPTS = 3
# A forecast takes minutes; a market this close to closing is no longer worth one.
MIN_DISPATCH_LEAD = timedelta(hours=1)
STALE_SCHEDULED_JOB_AGE = timedelta(hours=24)
OUTCOME_SYNC_INTERVAL = timedelta(hours=6)
OUTCOME_SYNC_LIMIT = 100


class CampaignForecastDispatcher(Protocol):
    async def submit_campaign_forecast(
        self,
        *,
        job_id: str,
        market: str,
        expected_config_fingerprint: str,
    ) -> object:
        raise NotImplementedError

    def submit_outcome_sync(self, *, idempotency_key: str, limit: int = 100) -> object:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class _TerminalJob:
    job_id: str
    mandate_id: str
    run_id: str | None
    succeeded: bool


class CampaignSupervisor:
    """Runs campaign work in isolated steps so one failure never wedges the rest.

    Settlement, valuation and usage reconciliation run on every tick regardless
    of trading mode, halts, expiry or an operator end, until every position
    settles. Only new scans, dispatches and trades depend on trading authority.
    """

    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        universe_engine: UniverseEngine,
        clock: Callable[[], datetime] = utc_now,
        scan_interval: timedelta = timedelta(minutes=15),
        signal_materializer: CampaignSignalMaterializer | None = None,
        decision_service: CampaignDecisionService | None = None,
        paper_executor: CampaignPaperExecutor | None = None,
        usage_finalizer: CampaignUsageFinalizer | None = None,
        settlement_service: CampaignSettlementService | None = None,
        valuation_service: CampaignValuationService | None = None,
    ) -> None:
        if scan_interval.total_seconds() <= 0:
            raise ValueError("campaign scan interval must be positive")
        self._session_factory = session_factory
        self._universe_engine = universe_engine
        self._clock = clock
        self._scan_interval = scan_interval
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._dispatcher: CampaignForecastDispatcher | None = None
        self._signal_materializer = signal_materializer or CampaignSignalMaterializer(
            session_factory
        )
        self._decision_service = decision_service
        self._paper_executor = paper_executor
        self._usage_finalizer = usage_finalizer or CampaignUsageFinalizer(session_factory)
        self._settlement_service = settlement_service
        self._valuation_service = valuation_service
        self._step_failures = 0

    def set_dispatcher(self, dispatcher: CampaignForecastDispatcher) -> None:
        if self._dispatcher is not None and self._dispatcher is not dispatcher:
            raise ValueError("campaign forecast dispatcher is already attached")
        self._dispatcher = dispatcher

    async def start(self) -> None:
        if self._task is not None:
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="oracle-campaign-supervisor")

    async def stop(self) -> None:
        task = self._task
        if task is None:
            return
        self._stop.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        self._task = None

    async def run_once(self) -> int:
        """Run one tick and return how many steps failed."""
        now = self._clock()
        self._step_failures = 0
        if self._settlement_service is not None:
            await self._step("settlement", self._settlement_service.poll)
        if self._valuation_service is not None:
            await self._step("valuation", self._valuation_service.poll)
        await self._step("reconcile", lambda: self._reconcile_all(now))
        authorized: list[CampaignMandate] = []
        await self._step("authority", lambda: self._load_authority(now, authorized))
        if authorized:
            await self._advance_campaign(authorized[0], now)
        await self._step("outcome_sync", lambda: self._schedule_outcome_sync(now))
        self._record_tick(now)
        return self._step_failures

    async def _advance_campaign(self, mandate: CampaignMandate, now: datetime) -> None:
        await self._step("expire", lambda: self._expire_stale_jobs(mandate, now))
        await self._step("dispatch", lambda: self._dispatch(mandate))
        if not self._stop.is_set():
            await self._step("scan", lambda: self._scan(mandate, now))
        await self._step("dispatch", lambda: self._dispatch(mandate))

    async def _step(self, name: str, work: Callable[[], Awaitable[object]]) -> None:
        if self._stop.is_set():
            return
        try:
            await work()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._step_failures += 1
            logger.exception("campaign supervisor step %s failed", name)
            now = self._clock()
            self._alert(
                code=f"supervisor_{name}_failed",
                severity=AlertSeverity.WARNING,
                detail=f"{type(exc).__name__}: {exc}",
                related_type="supervisor_step",
                related_id=name,
                dedupe_key=f"{now.date().isoformat()}:{type(exc).__name__}",
            )

    async def _scan(self, mandate: CampaignMandate, now: datetime) -> None:
        await self._universe_engine.scan(mandate, now=now, is_cancelled=self._stop.is_set)

    async def _load_authority(self, now: datetime, into: list[CampaignMandate]) -> None:
        mandate = self._authorized_mandate(now)
        if mandate is not None:
            into.append(mandate)

    def _authorized_mandate(self, now: datetime) -> CampaignMandate | None:
        """The mandate allowed to start new paid work and trades at ``now``."""
        with self._session_factory() as session:
            runtime = TradingRuntimeRepository(session).get_or_create()
            if not _trading_enabled(runtime):
                return None
            return CampaignMandateRepository(session).active(at=now)

    async def _reconcile_all(self, now: datetime) -> None:
        for job in self._terminal_jobs():
            await self._reconcile_job(job, now)
        self._settle_orphaned_jobs(now)
        self._finalize_unpriced_jobs(now)

    def _finalize_unpriced_jobs(self, now: datetime) -> None:
        """Price or release every ended job whose reservation is still open.

        Status changes and reservation releases commit separately, so a crash or a
        failed release between them must not leave a reservation outstanding forever.
        """
        with self._session_factory() as session:
            budgets = CampaignProviderBudgetRepository(session)
            operations = OperationRepository(session)
            pending = tuple(
                (job.id, operation)
                for job in session.scalars(
                    select(ForecastJobRow).where(
                        ForecastJobRow.status.in_(("cancelled", "failed", "completed"))
                    )
                )
                if budgets.finalization(job.provider_reservation_id) is None
                for operation in (
                    operations.get_by_idempotency_key(job_idempotency_key(job.id)),
                )
            )
        for job_id, operation in pending:
            try:
                if operation is None:
                    self._usage_finalizer.release(job_id=job_id, now=now)
                elif operation.status.is_terminal:
                    self._usage_finalizer.finalize(
                        job_id=job_id, run_id=operation.run_id, now=now
                    )
            except Exception as exc:
                logger.exception("campaign job %s reservation is still open", job_id)
                self._alert(
                    code="campaign_reservation_open",
                    severity=AlertSeverity.WARNING,
                    detail=f"job {job_id}: {type(exc).__name__}: {exc}",
                    related_type="forecast_job",
                    related_id=job_id,
                    dedupe_key=now.date().isoformat(),
                )

    def _terminal_jobs(self) -> tuple[_TerminalJob, ...]:
        with self._session_factory() as session:
            operations = OperationRepository(session)
            jobs: list[_TerminalJob] = []
            for job in session.scalars(
                select(ForecastJobRow)
                .where(ForecastJobRow.status == "running")
                .order_by(ForecastJobRow.scheduled_at, ForecastJobRow.id)
            ):
                operation = operations.get_by_idempotency_key(job_idempotency_key(job.id))
                if operation is None or not operation.status.is_terminal:
                    continue
                jobs.append(
                    _TerminalJob(
                        job_id=job.id,
                        mandate_id=job.mandate_id,
                        run_id=operation.run_id,
                        succeeded=operation.status.value == "succeeded",
                    )
                )
        return tuple(jobs)

    async def _reconcile_job(self, job: _TerminalJob, now: datetime) -> None:
        try:
            # Finalization is idempotent, so a retry after a later failure is safe.
            self._usage_finalizer.finalize(job_id=job.job_id, run_id=job.run_id, now=now)
            if job.succeeded:
                await self._trade_completed_job(job, now)
            self._set_job_status(job.job_id, "completed" if job.succeeded else "failed")
        except Exception as exc:
            logger.exception("campaign job %s reconciliation failed", job.job_id)
            self._record_job_failure(job.job_id, exc, abandon_status="failed")

    async def _trade_completed_job(self, job: _TerminalJob, now: datetime) -> None:
        if job.run_id is None:
            raise ValueError("succeeded campaign job has no linked forecast run")
        with self._session_factory.begin() as session:
            row = session.get(ForecastJobRow, job.job_id)
            report = session.get(ResearchQualityReportRow, job.run_id)
            if row is not None and report is not None:
                row.research_quality = report.status.casefold()
            mandate = CampaignMandateRepository(session).get(job.mandate_id)
            if mandate is None:
                raise ValueError(f"campaign job {job.job_id} has no mandate")
            runtime = TradingRuntimeRepository(session).get_or_create()
            may_trade = _trading_enabled(runtime) and CampaignMandateRepository(
                session
            ).is_active(mandate, at=now)
        if not may_trade:
            logger.info("campaign job %s finished without trading authority", job.job_id)
            return
        signal_ids = self._signal_materializer.materialize(
            job_id=job.job_id,
            idempotency_key=job_idempotency_key(job.job_id),
            min_research_quality=mandate.min_research_quality,
        )
        if self._decision_service is None:
            return
        failures: list[Exception] = []
        for signal_id in signal_ids:
            try:
                decision = await self._decision_service.decide(
                    mandate=mandate, signal_id=signal_id
                )
                if decision is not None and self._paper_executor is not None:
                    await self._paper_executor.execute(decision)
            except Exception as exc:
                logger.exception("campaign signal %s failed", signal_id)
                failures.append(exc)
        if failures:
            # Decisions skip signals that already ordered, so a retry is safe.
            raise failures[0]

    def _settle_orphaned_jobs(self, now: datetime) -> None:
        """Handle jobs whose operation vanished or whose mandate lost authority."""
        with self._session_factory.begin() as session:
            mandates = CampaignMandateRepository(session)
            operations = OperationRepository(session)
            release: list[str] = []
            for job in session.scalars(
                select(ForecastJobRow).where(ForecastJobRow.status.in_(("scheduled", "running")))
            ):
                mandate = mandates.get(job.mandate_id)
                active = mandate is not None and mandates.is_active(mandate, at=now)
                operation = operations.get_by_idempotency_key(job_idempotency_key(job.id))
                if job.status == "running" and operation is None:
                    job.status = "scheduled" if active else "cancelled"
                elif job.status == "scheduled" and operation is not None:
                    # A dispatch that crashed before marking the job keeps its operation.
                    job.status = "running"
                elif job.status == "scheduled" and not active:
                    job.status = "cancelled"
                if job.status == "cancelled":
                    release.append(job.id)
        for job_id in release:
            self._usage_finalizer.release(job_id=job_id, now=now)

    async def _expire_stale_jobs(self, mandate: CampaignMandate, now: datetime) -> None:
        with self._session_factory.begin() as session:
            stale = tuple(
                job
                for job, close_time in session.execute(
                    select(ForecastJobRow, ContractVersionRow.close_time)
                    .join(
                        ContractVersionRow,
                        ContractVersionRow.id == ForecastJobRow.contract_version_id,
                    )
                    .where(
                        ForecastJobRow.mandate_id == mandate.id,
                        ForecastJobRow.status == "scheduled",
                    )
                ).all()
                if trading_window_closed(
                    cutoff=job.trade_cutoff_at,
                    close_time=close_time,
                    now=now,
                    lead=MIN_DISPATCH_LEAD,
                )
                or job.scheduled_at <= now - STALE_SCHEDULED_JOB_AGE
            )
            for job in stale:
                job.status = "cancelled"
                job.last_error = "expired before dispatch"
        for job in stale:
            self._usage_finalizer.release(job_id=job.id, now=now)

    async def _dispatch(self, mandate: CampaignMandate) -> None:
        """Submit the first dispatchable job; a rejected job never blocks the queue."""
        dispatcher = self._dispatcher
        if dispatcher is None or self._stop.is_set() or self._operation_active():
            return
        for job_id, ticker in self._scheduled_jobs(mandate.id):
            try:
                await dispatcher.submit_campaign_forecast(
                    job_id=job_id,
                    market=ticker,
                    expected_config_fingerprint=mandate.forecast_config_hash,
                )
            except OperationBusyError:
                return
            except CampaignMandatePinError as exc:
                self._record_pin(mandate.id, "mismatch", str(exc))
                self._alert(
                    code="mandate_pin_mismatch",
                    severity=AlertSeverity.CRITICAL,
                    detail=str(exc),
                    related_type="campaign_mandate",
                    related_id=mandate.id,
                    dedupe_key=exc.observed,
                )
                return
            except CampaignDispatchBlockedError as exc:
                self._record_pin(mandate.id, "error", str(exc))
                self._alert(
                    code="campaign_dispatch_blocked",
                    severity=AlertSeverity.CRITICAL,
                    detail=str(exc),
                    related_type="campaign_mandate",
                    related_id=mandate.id,
                    dedupe_key=sha256_json(str(exc)),
                )
                return
            except Exception as exc:
                abandon = "cancelled" if isinstance(exc, CampaignJobRejectedError) else "failed"
                if self._record_job_failure(job_id, exc, abandon_status=abandon):
                    self._usage_finalizer.release(job_id=job_id, now=self._clock())
                continue
            self._record_pin(mandate.id, "match", None)
            self._set_job_status(job_id, "running", expected="scheduled")
            return

    def _scheduled_jobs(self, mandate_id: str) -> tuple[tuple[str, str], ...]:
        # Expiry ran earlier in the tick; a slow forecast can carry a job past its cutoff since.
        now = self._clock()
        with self._session_factory() as session:
            rows = session.execute(
                select(
                    ForecastJobRow.id,
                    ContractVersionRow.ticker,
                    ForecastJobRow.trade_cutoff_at,
                    ContractVersionRow.close_time,
                )
                .join(
                    ContractVersionRow,
                    ContractVersionRow.id == ForecastJobRow.contract_version_id,
                )
                .where(
                    ForecastJobRow.mandate_id == mandate_id,
                    ForecastJobRow.status == "scheduled",
                )
                .order_by(ForecastJobRow.scheduled_at, ForecastJobRow.rank, ForecastJobRow.id)
            ).all()
        return tuple(
            (str(job_id), str(ticker))
            for job_id, ticker, cutoff, close_time in rows
            if not trading_window_closed(
                cutoff=cutoff, close_time=close_time, now=now, lead=MIN_DISPATCH_LEAD
            )
        )

    def _operation_active(self) -> bool:
        with self._session_factory() as session:
            return bool(OperationRepository(session).list_active_operations(limit=1))

    async def _schedule_outcome_sync(self, now: datetime) -> None:
        """Keep outcomes flowing so calibration evidence accumulates unattended."""
        dispatcher = self._dispatcher
        if dispatcher is None or self._operation_active():
            return
        with self._session_factory() as session:
            state = session.get(CampaignSupervisorStateRow, 1)
            last = state.last_outcome_sync_at if state is not None else None
        if last is not None and now - last < OUTCOME_SYNC_INTERVAL:
            return
        bucket = int(now.timestamp() // OUTCOME_SYNC_INTERVAL.total_seconds())
        try:
            dispatcher.submit_outcome_sync(
                idempotency_key=f"campaign-outcome-sync-{bucket}",
                limit=OUTCOME_SYNC_LIMIT,
            )
        except OperationBusyError:
            return
        self._update_state(now, last_outcome_sync_at=now)

    def _set_job_status(self, job_id: str, status: str, *, expected: str = "running") -> None:
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is not None and job.status == expected:
                job.status = status

    def _record_job_failure(self, job_id: str, exc: Exception, *, abandon_status: str) -> bool:
        """Count a failed attempt; return True when the job is abandoned."""
        detail = f"{type(exc).__name__}: {exc}"
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                return False
            job.attempts += 1
            job.last_error = detail[:2_000]
            abandoned = job.attempts >= MAX_JOB_ATTEMPTS
            if abandoned:
                job.status = abandon_status
            attempts = job.attempts
            mandate_id = job.mandate_id
        self._alert(
            code="campaign_job_abandoned" if abandoned else "campaign_job_attempt_failed",
            severity=AlertSeverity.CRITICAL if abandoned else AlertSeverity.WARNING,
            detail=f"job {job_id} (mandate {mandate_id}) attempt {attempts}: {detail}",
            related_type="forecast_job",
            related_id=job_id,
            dedupe_key=str(attempts),
        )
        return abandoned

    def _record_pin(self, mandate_id: str, status: str, detail: str | None) -> None:
        now = self._clock()
        self._update_state(
            now,
            mandate_id=mandate_id,
            pin_status=status,
            pin_checked_at=now,
            pin_detail=detail,
        )

    def _record_tick(self, now: datetime) -> None:
        try:
            self._update_state(now, last_tick_at=now, last_tick_errors=self._step_failures)
        except Exception:
            logger.exception("could not record the campaign supervisor tick")

    def _update_state(self, now: datetime, **values: object) -> None:
        with self._session_factory.begin() as session:
            state = session.get(CampaignSupervisorStateRow, 1)
            if state is None:
                state = CampaignSupervisorStateRow(
                    id=1, updated_at=now, pin_status="unchecked", last_tick_errors=0
                )
                session.add(state)
            for key, value in values.items():
                setattr(state, key, value)
            state.updated_at = now

    def _alert(
        self,
        *,
        code: str,
        severity: AlertSeverity,
        detail: str,
        related_type: str,
        related_id: str,
        dedupe_key: str,
    ) -> None:
        try:
            with self._session_factory.begin() as session:
                record_trading_alert(
                    session,
                    code=code,
                    severity=severity,
                    detail=detail[:2_000],
                    related_type=related_type,
                    related_id=related_id,
                    dedupe_key=dedupe_key,
                    now=self._clock(),
                )
        except Exception:
            logger.exception("could not record campaign alert %s", code)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stop.is_set():
            started = loop.time()
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Oracle campaign tick failed; the next interval remains scheduled."
                )
            # Ticks start on a fixed cadence; a long scan shortens the wait, not the rate.
            remaining = self._scan_interval.total_seconds() - (loop.time() - started)
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=max(1.0, remaining))


def _trading_enabled(runtime: TradingRuntimeState) -> bool:
    return (
        runtime.modes.forecast_mode is ForecastMode.PROVIDER_BACKED
        and runtime.modes.trading_mode is TradingMode.PAPER
        and not runtime.risk_halted
        and not runtime.emergency_stopped
    )


def build_campaign_supervisor(
    *, settings: Settings, session_factory: sessionmaker[Session]
) -> CampaignSupervisor:
    envelope = maximum_forecast_envelope(settings)
    market_client = KalshiClient(
        settings.kalshi.base_url,
        timeout_seconds=settings.kalshi.timeout_seconds,
    )
    universe = UniverseEngine(
        session_factory=session_factory,
        market_client=market_client,
        per_forecast_budget=envelope,
    )
    decisions = CampaignDecisionService(
        session_factory=session_factory,
        market_client=market_client,
    )
    paper = CampaignPaperExecutor(
        session_factory=session_factory,
        market_client=market_client,
    )
    settlements = CampaignSettlementService(
        session_factory=session_factory,
        market_client=market_client,
    )
    valuations = CampaignValuationService(
        session_factory=session_factory,
        market_client=market_client,
    )
    return CampaignSupervisor(
        session_factory=session_factory,
        universe_engine=universe,
        decision_service=decisions,
        paper_executor=paper,
        settlement_service=settlements,
        valuation_service=valuations,
    )


def maximum_forecast_envelope(settings: Settings) -> ProviderBudgetEnvelope:
    roster_path = resolve_runtime_path(settings.forecasting.agent_registry_path)
    agents = parse_agent_roster(roster_path.read_bytes(), source=roster_path)
    if not agents:
        raise ValueError("a forecast needs at least one agent")
    calls = forecast_gemini_call_ceiling(len(agents))
    # Input is capped in UTF-8 bytes, and a token is never smaller than a byte.
    input_tokens = calls * settings.llm.max_input_bytes
    output_tokens = calls * settings.llm.max_output_tokens
    return ProviderBudgetEnvelope(
        forecast_count=1,
        gemini_calls=calls,
        provider_attempts=calls * (settings.llm.max_retries + 1),
        firecrawl_searches=MAX_SEARCH_REQUESTS_PER_RUN,
        firecrawl_scrapes=MAX_SCRAPE_REQUESTS_PER_RUN,
        firecrawl_credits=FIRECRAWL_CREDIT_CEILING,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cost_microdollars=gemini_flash_list_cost_microdollars(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        ),
    )


def job_idempotency_key(job_id: str) -> str:
    return f"campaign-forecast-{sha256_json(job_id)[:32]}"
