from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.forecasting.profile import ForecastProfile
from oracle.forecasting.roster import active_agents, parse_agent_roster, parse_forecast_profile
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
    campaign_job_idempotency_key,
    mandate_forecast_envelope,
)
from oracle.persistence.manifest import (
    credential_free_mandate_fingerprint,
    current_mandate_fingerprint,
)
from oracle.persistence.models import (
    CampaignSupervisorStateRow,
    ContractVersionRow,
    ForecastJobRow,
    ForecastJobRuleRiskRow,
    ForecastTriageRow,
    OperationStatus,
    OrderEventRow,
    OrderIntentRow,
    ProviderAttemptRow,
    ProviderBudgetFinalizationRow,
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
from oracle.services.campaign_decisions import (
    CampaignDecision,
    CampaignDecisionService,
    record_position_rule_risk,
)
from oracle.services.campaign_errors import (
    CampaignDispatchBlockedError,
    CampaignJobRejectedError,
    CampaignMandatePinError,
)
from oracle.services.campaign_markouts import CampaignMarkoutService
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.execution import OperationBusyError
from oracle.services.favorite_scan import FavoriteScanTrader
from oracle.services.mentions_maker import MentionsMakerService
from oracle.services.paper_execution import reject_interrupted_intent
from oracle.services.preflight import (
    FIRECRAWL_CREDIT_CEILING,
    REASKS_PER_FORECAST_OUTPUT,
    TRIAGE_GEMINI_CALLS_PER_FORECAST,
    forecast_gemini_call_ceiling,
)
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine, UniverseScanResult
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    DEFAULT_TRIAGES_PER_FORECAST,
    AlertSeverity,
    CampaignMandate,
    ForecastMode,
    OrderEventKind,
    StrategyId,
    TradingMode,
)
from oracle.trading.universe import trading_window_closed
from oracle.venue.kalshi.budget import shared_request_budget
from oracle.venue.kalshi.rest import KalshiClient

logger = logging.getLogger(__name__)

MAX_JOB_ATTEMPTS = 3
# A paid forecast is worth more than a dispatch slot: trading it survives an
# exchange outage of about a day before the run is left untraded.
MAX_TRADE_ATTEMPTS = 8
TRADE_RETRY_BASE = timedelta(minutes=15)
TRADE_RETRY_CAP = timedelta(hours=6)
# Paper dispatch waits seconds; an intent still unresolved after this died mid-dispatch.
INTERRUPTED_INTENT_AGE = timedelta(minutes=10)
# A forecast takes minutes; a market this close to closing is no longer worth one.
MIN_DISPATCH_LEAD = timedelta(hours=1)
STALE_SCHEDULED_JOB_AGE = timedelta(hours=24)


class MakerLoop(Protocol):
    async def run_once(self, *, stand_down: str | None = None) -> object: ...


# Blocking: returns the pin the current build gives ``mandate``; raises when it cannot.
TradingPinVerifier = Callable[[CampaignMandate], str]


class FavoriteScanLoop(Protocol):
    async def trade(self, mandate: CampaignMandate, scan: UniverseScanResult) -> object: ...


class CampaignForecastDispatcher(Protocol):
    async def submit_campaign_forecast(
        self,
        *,
        job_id: str,
        market: str,
        expected_config_fingerprint: str,
        idempotency_key: str,
        profile: ForecastProfile | None = None,
    ) -> object:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class _TerminalJob:
    job_id: str
    mandate_id: str
    run_id: str | None
    status: OperationStatus
    generation: int

    @property
    def succeeded(self) -> bool:
        return self.status is OperationStatus.SUCCEEDED

    @property
    def idempotency_key(self) -> str:
        return job_idempotency_key(self.job_id, self.generation)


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
        markout_service: CampaignMarkoutService | None = None,
        maker_service: MakerLoop | None = None,
        maker_interval: timedelta = timedelta(seconds=60),
        favorite_service: FavoriteScanLoop | None = None,
        pin_verifier: TradingPinVerifier | None = None,
    ) -> None:
        if scan_interval.total_seconds() <= 0:
            raise ValueError("campaign scan interval must be positive")
        if maker_interval.total_seconds() <= 0:
            raise ValueError("maker loop interval must be positive")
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
        self._markout_service = markout_service
        self._maker_service = maker_service
        self._favorite_service = favorite_service
        self._pin_verifier = pin_verifier
        self._maker_interval = maker_interval
        self._maker_task: asyncio.Task[None] | None = None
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
        if self._maker_service is not None:
            # The maker quotes on its own minute cadence, never waiting on the 15-minute scan.
            self._maker_task = asyncio.create_task(self._run_maker(), name="oracle-mentions-maker")

    async def stop(self) -> None:
        tasks = tuple(task for task in (self._task, self._maker_task) if task is not None)
        if not tasks:
            return
        self._stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._task = None
        self._maker_task = None

    async def run_maker_once(self) -> bool:
        """Run one maker tick; False when it failed, which is alerted and never raised."""
        service = self._maker_service
        if service is None or self._stop.is_set():
            return True
        try:
            mandate = self._authorized_mandate(self._clock())
            problem = (
                await self._trading_pin_problem(mandate)
                if mandate is not None and StrategyId.MENTIONS_MAKER in mandate.strategies
                else None
            )
            if problem is not None:
                # Fills of quotes already resting still book; every quote is then cancelled.
                await service.run_once(stand_down=problem)
                return False
            await service.run_once()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception("mentions maker tick failed")
            now = self._clock()
            self._alert(
                code="supervisor_maker_failed",
                severity=AlertSeverity.WARNING,
                detail=f"{type(exc).__name__}: {exc}",
                related_type="supervisor_step",
                related_id="maker",
                dedupe_key=f"{now.date().isoformat()}:{type(exc).__name__}",
            )
            return False
        return True

    async def run_once(self) -> int:
        """Run one tick and return how many steps failed."""
        now = self._clock()
        self._step_failures = 0
        if self._settlement_service is not None:
            await self._step("settlement", self._settlement_service.poll)
        if self._valuation_service is not None:
            await self._step("valuation", self._valuation_service.poll)
        if self._markout_service is not None:
            await self._step("markouts", self._markout_service.poll)
        await self._step("reconcile", lambda: self._reconcile_all(now))
        authorized: list[CampaignMandate] = []
        await self._step("authority", lambda: self._load_authority(now, authorized))
        if authorized:
            await self._advance_campaign(authorized[0], now)
        self._record_tick(now)
        return self._step_failures

    async def _advance_campaign(self, mandate: CampaignMandate, now: datetime) -> None:
        if not mandate.forecast_strategies:
            # A maker-only campaign reads books; it never scans for or pays for a forecast.
            return
        # Only an LLM strategy reads a forecast; a favorite-only campaign scans but never pays.
        paid = mandate.calls_providers
        if paid:
            await self._step("expire", lambda: self._expire_stale_jobs(mandate, now))
            await self._step("dispatch", lambda: self._dispatch(mandate))
        scans: list[UniverseScanResult] = []
        if not self._stop.is_set():
            await self._step("scan", lambda: self._scan(mandate, now, scans))
        if paid:
            await self._step("dispatch", lambda: self._dispatch(mandate))
        favorites = self._favorite_service
        if favorites is not None and scans:
            # Its own candidates: no forecast slot, reservation or provider call.
            await self._step("favorites", lambda: self._trade_favorites(favorites, mandate, scans))

    async def _trade_favorites(
        self,
        favorites: FavoriteScanLoop,
        mandate: CampaignMandate,
        scans: list[UniverseScanResult],
    ) -> None:
        if await self._trading_pin_holds(mandate):
            await favorites.trade(mandate, scans[0])

    async def _trading_pin_holds(self, mandate: CampaignMandate) -> bool:
        return await self._trading_pin_problem(mandate) is None

    async def _trading_pin_problem(self, mandate: CampaignMandate) -> str | None:
        """Compare the build with the mandate's pin before any new buy or post.

        Dispatch refuses a forecast on a pin mismatch; every trading path refuses the same
        way, so an edited build never trades. Settlement and valuation never check it.
        Returns None when trading may go on, else why it may not.
        """
        verifier = self._pin_verifier
        if verifier is None:
            return None
        expected, _ = mandate.trading_pin
        try:
            observed = await asyncio.to_thread(verifier, mandate)
        except (OSError, ValueError) as exc:
            detail = f"campaign trading pin unavailable: {exc}"
            self._record_pin(mandate.id, "error", detail)
            self._alert(
                code="campaign_trading_blocked",
                severity=AlertSeverity.CRITICAL,
                detail=detail,
                related_type="campaign_mandate",
                related_id=mandate.id,
                dedupe_key=sha256_json(detail),
            )
            return "pin_unavailable"
        if observed != expected:
            detail = (
                f"campaign mandate pin mismatch: the build gives {observed}, the mandate pins "
                f"{expected}; no strategy trades until the campaign is ended and a new one "
                "approved"
            )
            self._record_pin(mandate.id, "mismatch", detail)
            self._alert(
                code="mandate_pin_mismatch",
                severity=AlertSeverity.CRITICAL,
                detail=detail,
                related_type="campaign_mandate",
                related_id=mandate.id,
                dedupe_key=f"trading:{observed}",
            )
            return "pin_mismatch"
        if not mandate.calls_providers:
            # A paid mandate's status belongs to dispatch, which also checks credentials.
            self._record_pin(mandate.id, "match", None)
        return None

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

    async def _scan(
        self, mandate: CampaignMandate, now: datetime, into: list[UniverseScanResult]
    ) -> None:
        into.append(
            await self._universe_engine.scan(mandate, now=now, is_cancelled=self._stop.is_set)
        )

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
        self._release_interrupted_intents(now)
        for job in self._terminal_jobs(now):
            await self._reconcile_job(job, now)
        self._settle_orphaned_jobs(now)
        self._finalize_unpriced_jobs(now)

    def _release_interrupted_intents(self, now: datetime) -> None:
        """Release cash reserved by a paper dispatch that died, whatever the mandate's state.

        Re-deciding the signal also recovers such an intent, but only while the
        mandate may trade; after expiry, an end or an emergency stop nothing else would.
        """
        latest = (
            select(
                OrderEventRow.order_intent_id,
                func.max(OrderEventRow.sequence).label("sequence"),
            )
            .group_by(OrderEventRow.order_intent_id)
            .subquery()
        )
        with self._session_factory() as session:
            stranded = tuple(
                session.execute(
                    select(OrderIntentRow.id, OrderIntentRow.mandate_id, OrderIntentRow.strategy)
                    .join(latest, latest.c.order_intent_id == OrderIntentRow.id)
                    .join(
                        OrderEventRow,
                        (OrderEventRow.order_intent_id == latest.c.order_intent_id)
                        & (OrderEventRow.sequence == latest.c.sequence),
                    )
                    .where(
                        OrderEventRow.kind == OrderEventKind.CREATED.value,
                        OrderEventRow.occurred_at <= now - INTERRUPTED_INTENT_AGE,
                    )
                ).all()
            )
        for intent_id, mandate_id, strategy in stranded:
            try:
                with self._session_factory.begin() as session:
                    reject_interrupted_intent(
                        session,
                        order_intent_id=intent_id,
                        portfolio_id=campaign_portfolio_id(mandate_id, strategy),
                        now=now,
                    )
            except Exception as exc:
                logger.exception("could not release interrupted paper intent %s", intent_id)
                self._alert(
                    code="paper_intent_release_failed",
                    severity=AlertSeverity.CRITICAL,
                    detail=f"intent {intent_id}: {type(exc).__name__}: {exc}",
                    related_type="order_intent",
                    related_id=intent_id,
                    dedupe_key=now.date().isoformat(),
                )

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
                    operations.get_by_idempotency_key(
                        job_idempotency_key(job.id, job.dispatch_generation)
                    ),
                )
            )
        for job_id, operation in pending:
            try:
                if operation is None:
                    self._usage_finalizer.release(job_id=job_id, now=now)
                elif operation.status.is_terminal:
                    self._usage_finalizer.finalize(job_id=job_id, run_id=operation.run_id, now=now)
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

    def _terminal_jobs(self, now: datetime) -> tuple[_TerminalJob, ...]:
        with self._session_factory() as session:
            operations = OperationRepository(session)
            jobs: list[_TerminalJob] = []
            for job in session.scalars(
                select(ForecastJobRow)
                .where(ForecastJobRow.status == "running")
                .order_by(ForecastJobRow.scheduled_at, ForecastJobRow.id)
            ):
                if job.retry_after is not None and job.retry_after > now:
                    continue
                operation = operations.get_by_idempotency_key(
                    job_idempotency_key(job.id, job.dispatch_generation)
                )
                if operation is None or not operation.status.is_terminal:
                    continue
                jobs.append(
                    _TerminalJob(
                        job_id=job.id,
                        mandate_id=job.mandate_id,
                        run_id=operation.run_id,
                        status=operation.status,
                        generation=job.dispatch_generation,
                    )
                )
        return tuple(jobs)

    async def _reconcile_job(self, job: _TerminalJob, now: datetime) -> None:
        if job.status is OperationStatus.INTERRUPTED and not self._paid_work_started(job):
            self._requeue_interrupted(job, now)
            return
        self._finalize_for_reconcile(job, now)
        if job.status is OperationStatus.INTERRUPTED:
            self._fail_interrupted(job)
            return
        verdict = self._record_triage(job, now)
        if verdict is not None and not verdict.worth_forecasting:
            # A triage skip is the cheap path working, not a failure: no retry, no alert.
            self._set_job_status(job.job_id, "cancelled")
            reason = verdict.payload.get("reason")
            self._label_job(job.job_id, f"triage skipped the market: {reason}")
            return
        if job.succeeded:
            try:
                await self._trade_completed_job(job, now)
            except Exception as exc:
                logger.exception("campaign job %s trading failed", job.job_id)
                self._record_trade_failure(job.job_id, exc, now)
                return
        self._set_job_status(job.job_id, "completed" if job.succeeded else "failed")

    def _finalize_for_reconcile(self, job: _TerminalJob, now: datetime) -> None:
        """Price the run, but never let pricing block trading a finished forecast.

        A failure here leaves the reservation open; the unpriced-job sweep retries it.
        """
        try:
            self._usage_finalizer.finalize(job_id=job.job_id, run_id=job.run_id, now=now)
        except Exception as exc:
            logger.exception("campaign job %s could not be priced yet", job.job_id)
            self._alert(
                code="campaign_finalize_failed",
                severity=AlertSeverity.WARNING,
                detail=f"job {job.job_id}: {type(exc).__name__}: {exc}",
                related_type="forecast_job",
                related_id=job.job_id,
                dedupe_key=now.date().isoformat(),
            )

    def _record_triage(self, job: _TerminalJob, now: datetime) -> ForecastTriageRow | None:
        if job.run_id is None:
            return None
        with self._session_factory.begin() as session:
            verdict = session.get(ForecastTriageRow, job.run_id)
            if verdict is None:
                return None
            if session.get(ForecastJobRuleRiskRow, job.job_id) is None:
                session.add(
                    ForecastJobRuleRiskRow(
                        job_id=job.job_id,
                        run_id=job.run_id,
                        worth_forecasting=verdict.worth_forecasting,
                        rule_risk_flags=list(verdict.rule_risk_flags),
                        recorded_at=now,
                    )
                )
            session.expunge(verdict)
        return verdict

    def _label_job(self, job_id: str, detail: str) -> None:
        with self._session_factory.begin() as session:
            row = session.get(ForecastJobRow, job_id)
            if row is not None:
                row.last_error = detail[:2_000]

    def _paid_work_started(self, job: _TerminalJob) -> bool:
        if job.run_id is None:
            return False
        with self._session_factory() as session:
            attempt = session.scalar(
                select(ProviderAttemptRow.attempt_id)
                .where(ProviderAttemptRow.run_id == job.run_id)
                .limit(1)
            )
        return attempt is not None

    def _requeue_interrupted(self, job: _TerminalJob, now: datetime) -> None:
        """Re-dispatch a job a restart interrupted before any provider was called.

        The next generation has its own operation key, so the interrupted operation
        is never resubmitted, and the open reservation carries over unspent.
        """
        detail = "forecast operation was interrupted before paid work started"
        with self._session_factory.begin() as session:
            row = session.get(ForecastJobRow, job.job_id)
            if row is None or row.status != "running":
                return
            if row.dispatch_generation != job.generation:
                return
            row.attempts += 1
            row.last_error = detail
            abandoned = row.attempts >= MAX_JOB_ATTEMPTS
            row.status = "cancelled" if abandoned else "scheduled"
            row.dispatch_generation += 1
            row.dispatched_at = None
            attempts = row.attempts
        if abandoned:
            self._usage_finalizer.release(job_id=job.job_id, now=now)
        self._alert(
            code="campaign_job_abandoned" if abandoned else "campaign_job_interrupted",
            severity=AlertSeverity.CRITICAL if abandoned else AlertSeverity.WARNING,
            detail=f"job {job.job_id} (mandate {job.mandate_id}) attempt {attempts}: {detail}",
            related_type="forecast_job",
            related_id=job.job_id,
            dedupe_key=f"interrupted:{job.generation}",
        )

    def _fail_interrupted(self, job: _TerminalJob) -> None:
        # Its provider calls were spent and the run cannot resume, so the forecast is lost.
        detail = "forecast operation was interrupted after paid work started"
        with self._session_factory.begin() as session:
            row = session.get(ForecastJobRow, job.job_id)
            if row is None or row.status != "running":
                return
            row.attempts += 1
            row.last_error = detail
            row.status = "failed"
        self._alert(
            code="campaign_job_interrupted",
            severity=AlertSeverity.CRITICAL,
            detail=f"job {job.job_id} (mandate {job.mandate_id}): {detail}",
            related_type="forecast_job",
            related_id=job.job_id,
            dedupe_key=f"interrupted:{job.generation}",
        )

    def _record_trade_failure(self, job_id: str, exc: Exception, now: datetime) -> None:
        """Back off and retry trading a paid forecast; give up as completed, not failed."""
        detail = f"{type(exc).__name__}: {exc}"
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                return
            job.attempts += 1
            job.last_error = detail[:2_000]
            abandoned = job.attempts >= MAX_TRADE_ATTEMPTS
            if abandoned:
                job.status = "completed"
                job.retry_after = None
            else:
                job.retry_after = now + _trade_backoff(job.attempts)
            attempts = job.attempts
            mandate_id = job.mandate_id
        self._alert(
            code="campaign_trade_abandoned" if abandoned else "campaign_trade_attempt_failed",
            severity=AlertSeverity.CRITICAL if abandoned else AlertSeverity.WARNING,
            detail=f"job {job_id} (mandate {mandate_id}) trade attempt {attempts}: {detail}",
            related_type="forecast_job",
            related_id=job_id,
            dedupe_key=f"trade:{attempts}",
        )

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
            may_trade = _trading_enabled(runtime) and CampaignMandateRepository(session).is_active(
                mandate, at=now
            )
            past_cutoff = row is not None and _past_trade_cutoff(session, row, now)
        if not may_trade:
            logger.info("campaign job %s finished without trading authority", job.job_id)
            return
        if past_cutoff:
            # The paper broker would refuse it anyway; a late forecast is evidence, not a trade.
            logger.info("campaign job %s finished after its trade cutoff", job.job_id)
            return
        if not await self._trading_pin_holds(mandate):
            self._label_job(job.job_id, "not traded: the build no longer matches the mandate pin")
            return
        signal_ids = self._signal_materializer.materialize(
            job_id=job.job_id,
            idempotency_key=job.idempotency_key,
            min_research_quality=mandate.min_research_quality,
            strategies=mandate.forecast_strategies,
            rules=mandate.strategy_rules,
        )
        if self._decision_service is None:
            return
        failures: list[Exception] = []
        for signal_id in signal_ids:
            try:
                decision = await self._decision_service.decide(mandate=mandate, signal_id=signal_id)
                if decision is not None and self._paper_executor is not None:
                    await self._paper_executor.execute(decision)
                    self._record_position_rule_risk(decision)
            except Exception as exc:
                logger.exception("campaign signal %s failed", signal_id)
                failures.append(exc)
        if failures:
            # Decisions skip signals that already ordered, so a retry is safe.
            raise failures[0]

    def _record_position_rule_risk(self, decision: CampaignDecision) -> None:
        if decision.intent is None or not decision.rule_risk_flags:
            return
        with self._session_factory.begin() as session:
            if session.get(OrderIntentRow, decision.intent.id) is None:
                return
            record_position_rule_risk(session, decision, now=self._clock())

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
                operation = operations.get_by_idempotency_key(
                    job_idempotency_key(job.id, job.dispatch_generation)
                )
                if job.status == "running" and operation is None:
                    job.status = "scheduled" if active else "cancelled"
                    job.dispatched_at = None
                elif job.status == "scheduled" and operation is not None:
                    # A dispatch that crashed before marking the job keeps its operation.
                    job.status = "running"
                    job.dispatched_at = operation.created_at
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
                # The age rule only bounds jobs with no known cutoff; a job displaced past
                # midnight by the daily cap keeps its slot while its window is open.
                or (
                    job.trade_cutoff_at is None
                    and job.scheduled_at <= now - STALE_SCHEDULED_JOB_AGE
                )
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
        if self._daily_dispatches_spent(mandate):
            return
        for job_id, ticker, generation in self._scheduled_jobs(mandate.id):
            try:
                await dispatcher.submit_campaign_forecast(
                    job_id=job_id,
                    market=ticker,
                    expected_config_fingerprint=mandate.forecast_config_hash,
                    idempotency_key=job_idempotency_key(job_id, generation),
                    profile=(
                        mandate.forecast_policy.profile
                        if mandate.forecast_policy is not None
                        else None
                    ),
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
            self._mark_dispatched(job_id)
            return

    def _daily_dispatches_spent(self, mandate: CampaignMandate) -> bool:
        """Whether today's UTC dispatches reached the daily forecast or triage cap.

        Reservations carry the UTC day they were scheduled on, so a backlog queued
        late one day would otherwise run beside the next day's full quota. A job
        triage rejected is not a forecast: it counts only against the triage cap.
        """
        now = self._clock().astimezone(UTC)
        day_start = datetime(now.year, now.month, now.day, tzinfo=UTC)
        limit = min(
            mandate.universe_rules.max_daily_forecasts,
            mandate.provider_limits.max_daily_forecasts,
        )
        triage_cap = (
            mandate.forecast_policy.daily_triage_cap(limit)
            if mandate.forecast_policy is not None
            else DEFAULT_TRIAGES_PER_FORECAST * limit
        )
        with self._session_factory() as session:
            dispatched, rejected = session.execute(
                select(
                    func.count(ForecastJobRow.id),
                    func.count(ForecastJobRuleRiskRow.job_id),
                )
                .select_from(ForecastJobRow)
                .outerjoin(
                    ForecastJobRuleRiskRow,
                    (ForecastJobRuleRiskRow.job_id == ForecastJobRow.id)
                    & ForecastJobRuleRiskRow.worth_forecasting.is_(False),
                )
                .where(
                    ForecastJobRow.mandate_id == mandate.id,
                    ForecastJobRow.dispatched_at >= day_start,
                )
            ).one()
        forecasts = int(dispatched) - int(rejected)
        if forecasts >= limit:
            logger.info("campaign %s reached %d forecasts for this UTC day", mandate.id, limit)
            return True
        if int(dispatched) >= triage_cap:
            logger.info("campaign %s reached %d triages for this UTC day", mandate.id, triage_cap)
            return True
        return self._triage_spend_reached(mandate, day_start, triage_cap)

    def _triage_spend_reached(
        self, mandate: CampaignMandate, day_start: datetime, triage_cap: int
    ) -> bool:
        """Whether one more reject could carry today's triage spend past the printed ceiling.

        The report prints this ceiling, so it holds even when a reject is charged more than
        the per-reject bound; one dispatch runs at a time, so the next is the only one open.
        """
        per_reject = triage_cost_ceiling_microdollars(mandate_forecast_envelope(mandate))
        ceiling = per_reject * triage_cap
        with self._session_factory() as session:
            spent = int(
                session.scalar(
                    select(
                        func.coalesce(func.sum(ProviderBudgetFinalizationRow.cost_microdollars), 0)
                    )
                    .select_from(ForecastJobRow)
                    .join(
                        ProviderBudgetFinalizationRow,
                        ProviderBudgetFinalizationRow.reservation_id
                        == ForecastJobRow.provider_reservation_id,
                    )
                    .where(
                        ForecastJobRow.mandate_id == mandate.id,
                        ForecastJobRow.dispatched_at >= day_start,
                        ProviderBudgetFinalizationRow.forecast_count == 0,
                    )
                )
                or 0
            )
        if spent + per_reject <= ceiling:
            return False
        self._alert(
            code="campaign_triage_spend_ceiling",
            severity=AlertSeverity.CRITICAL,
            detail=(
                f"triage rejects spent {spent} microdollars today; one more could pass the "
                f"{ceiling} microdollar daily triage ceiling, so dispatch waits for the next day"
            ),
            related_type="campaign_mandate",
            related_id=mandate.id,
            dedupe_key=day_start.date().isoformat(),
        )
        return True

    def _mark_dispatched(self, job_id: str) -> None:
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is not None and job.status == "scheduled":
                job.status = "running"
                job.dispatched_at = self._clock()

    def _scheduled_jobs(self, mandate_id: str) -> tuple[tuple[str, str, int], ...]:
        # Expiry ran earlier in the tick; a slow forecast can carry a job past its cutoff since.
        now = self._clock()
        with self._session_factory() as session:
            rows = session.execute(
                select(
                    ForecastJobRow.id,
                    ContractVersionRow.ticker,
                    ForecastJobRow.trade_cutoff_at,
                    ContractVersionRow.close_time,
                    ForecastJobRow.dispatch_generation,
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
            (str(job_id), str(ticker), int(generation))
            for job_id, ticker, cutoff, close_time, generation in rows
            if not trading_window_closed(
                cutoff=cutoff, close_time=close_time, now=now, lead=MIN_DISPATCH_LEAD
            )
        )

    def _operation_active(self) -> bool:
        with self._session_factory() as session:
            return bool(OperationRepository(session).list_active_operations(limit=1))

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

    async def _run_maker(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stop.is_set():
            started = loop.time()
            await self.run_maker_once()
            remaining = self._maker_interval.total_seconds() - (loop.time() - started)
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=max(1.0, remaining))


def _trading_enabled(runtime: TradingRuntimeState) -> bool:
    # A drawdown halt is per portfolio and enforced by risk; only an emergency stop is global.
    return (
        runtime.modes.forecast_mode is ForecastMode.PROVIDER_BACKED
        and runtime.modes.trading_mode is TradingMode.PAPER
        and not runtime.emergency_stopped
    )


def _past_trade_cutoff(session: Session, job: ForecastJobRow, now: datetime) -> bool:
    contract = session.get(ContractVersionRow, job.contract_version_id)
    return trading_window_closed(
        cutoff=job.trade_cutoff_at,
        close_time=contract.close_time if contract is not None else None,
        now=now,
    )


def _trade_backoff(attempts: int) -> timedelta:

    exponent: int = max(0, attempts - 1)
    return min(TRADE_RETRY_CAP, TRADE_RETRY_BASE * (1 << exponent))


def build_campaign_supervisor(
    *, settings: Settings, session_factory: sessionmaker[Session]
) -> CampaignSupervisor:
    envelope = maximum_forecast_envelope(settings)
    market_client = KalshiClient(
        settings.kalshi.base_url,
        timeout_seconds=settings.kalshi.timeout_seconds,
        request_budget=shared_request_budget(settings.kalshi.requests_per_second),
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
    markouts = CampaignMarkoutService(
        session_factory=session_factory,
        market_client=market_client,
    )
    maker = MentionsMakerService(session_factory=session_factory, market_client=market_client)
    favorites = FavoriteScanTrader(
        session_factory=session_factory,
        market_client=market_client,
        decision_service=decisions,
        paper_executor=paper,
    )
    return CampaignSupervisor(
        session_factory=session_factory,
        universe_engine=universe,
        decision_service=decisions,
        paper_executor=paper,
        settlement_service=settlements,
        valuation_service=valuations,
        markout_service=markouts,
        maker_service=maker,
        favorite_service=favorites,
        pin_verifier=lambda mandate: observed_trading_pin(settings, mandate),
    )


def observed_trading_pin(settings: Settings, mandate: CampaignMandate) -> str:
    """The pin the current build gives ``mandate``, computed the way it was approved."""
    _, with_credentials = mandate.trading_pin
    if with_credentials:
        return current_mandate_fingerprint(settings)
    return credential_free_mandate_fingerprint(settings)


def maximum_forecast_envelope(
    settings: Settings, profile: ForecastProfile | None = None
) -> ProviderBudgetEnvelope:
    """Worst-case spend of one forecast under ``profile`` (default: the roster file's)."""
    roster_path = resolve_runtime_path(settings.forecasting.agent_registry_path)
    content = roster_path.read_bytes()
    agents = parse_agent_roster(content, source=roster_path)
    resolved = profile or parse_forecast_profile(content, source=roster_path)
    active_agents(agents, resolved)
    calls = forecast_gemini_call_ceiling(resolved)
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


def triage_cost_ceiling_microdollars(envelope: ProviderBudgetEnvelope) -> int:
    """Worst-case charge of a rejected run: triage and its re-ask, each HTTP retry billed.

    Usage finalization charges every dispatched request of an unanswered or uncounted call
    at the per-call maximum, so the bound counts requests (calls x attempts per call).
    """
    if envelope.gemini_calls == 0:
        return 0
    calls = TRIAGE_GEMINI_CALLS_PER_FORECAST * (1 + REASKS_PER_FORECAST_OUTPUT)
    requests = calls * (envelope.provider_attempts // envelope.gemini_calls)
    return gemini_flash_list_cost_microdollars(
        input_tokens=requests * (envelope.input_tokens // envelope.gemini_calls),
        output_tokens=requests * (envelope.output_tokens // envelope.gemini_calls),
    )


def daily_triage_spend_ceiling_microdollars(envelope: ProviderBudgetEnvelope, cap: int) -> int:
    """The most rejected markets may cost in one UTC day; dispatch enforces it."""
    return triage_cost_ceiling_microdollars(envelope) * cap


def job_idempotency_key(job_id: str, generation: int = 0) -> str:
    return campaign_job_idempotency_key(job_id, generation)
