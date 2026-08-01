from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime, timedelta
from typing import Protocol

from sqlalchemy import select, update
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.market.kalshi_client import KalshiClient
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import ContractVersionRow, ForecastJobRow
from oracle.persistence.repositories import OperationRepository
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.providers.rate_cards import gemini_36_flash_standard_cost_microdollars
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_paper import CampaignPaperExecutor
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine

logger = logging.getLogger(__name__)

_GEMINI_CALLS_PER_FORECAST = 26
_FIRECRAWL_SEARCHES_PER_FORECAST = 4
_FIRECRAWL_SCRAPES_PER_FORECAST = 6
_FIRECRAWL_CREDITS_PER_FORECAST = 14


class CampaignForecastDispatcher(Protocol):
    async def submit_campaign_forecast(
        self,
        *,
        job_id: str,
        market: str,
        expected_config_fingerprint: str,
    ) -> object:
        raise NotImplementedError


class CampaignSupervisor:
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

    async def run_once(self) -> None:
        now = self._clock()
        with self._session_factory() as session:
            runtime = TradingRuntimeRepository(session).get_or_create()
            enabled = not (
                runtime.modes.forecast_mode.value != "provider_backed"
                or runtime.modes.trading_mode.value != "paper"
                or runtime.risk_halted
                or runtime.emergency_stopped
            )
        if not enabled:
            return
        if self._settlement_service is not None:
            await self._settlement_service.poll()
        if self._valuation_service is not None:
            await self._valuation_service.poll()
        with self._session_factory() as session:
            mandate = CampaignMandateRepository(session).active(at=now)
        if mandate is None:
            return
        await self._reconcile_and_dispatch(mandate.id, mandate.forecast_config_hash)
        await self._universe_engine.scan(
            mandate,
            now=now,
            is_cancelled=self._stop.is_set,
        )
        await self._reconcile_and_dispatch(mandate.id, mandate.forecast_config_hash)

    async def _reconcile_and_dispatch(self, mandate_id: str, config_hash: str) -> None:
        dispatcher = self._dispatcher
        if dispatcher is None or self._stop.is_set():
            return
        with self._session_factory() as session:
            mandate = CampaignMandateRepository(session).get(mandate_id)
            terminal = tuple(
                (running_job.id, operation.run_id, operation.status.value)
                for running_job in session.execute(
                    select(ForecastJobRow).where(
                        ForecastJobRow.mandate_id == mandate_id,
                        ForecastJobRow.status == "running",
                    )
                ).scalars()
                if (operation := OperationRepository(session).get_by_idempotency_key(
                        _job_idempotency_key(running_job.id)
                    )) is not None
                and operation.status.is_terminal
            )
        for job_id, run_id, _status in terminal:
            self._usage_finalizer.finalize(job_id=job_id, run_id=run_id, now=self._clock())
        succeeded = tuple(
            job_id for job_id, _run_id, status in terminal if status == "succeeded"
        )
        if succeeded and mandate is None:
            raise ValueError("completed campaign jobs have no active mandate")
        for job_id in succeeded:
            signal_ids = self._signal_materializer.materialize(
                job_id=job_id,
                idempotency_key=_job_idempotency_key(job_id),
            )
            if self._decision_service is not None and mandate is not None:
                for signal_id in signal_ids:
                    decision = await self._decision_service.decide(
                        mandate=mandate,
                        signal_id=signal_id,
                    )
                    if decision is not None and self._paper_executor is not None:
                        await self._paper_executor.execute(decision)
            with self._session_factory.begin() as session:
                session.execute(
                    update(ForecastJobRow)
                    .where(ForecastJobRow.id == job_id, ForecastJobRow.status == "running")
                    .values(status="completed")
                )
        with self._session_factory.begin() as session:
            running = tuple(
                session.execute(
                    select(ForecastJobRow).where(
                        ForecastJobRow.mandate_id == mandate_id,
                        ForecastJobRow.status == "running",
                    )
                ).scalars()
            )
            for running_job in running:
                operation = OperationRepository(session).get_by_idempotency_key(
                    _job_idempotency_key(running_job.id)
                )
                if operation is None:
                    running_job.status = "scheduled"
                elif operation.status.is_terminal and operation.status.value != "succeeded":
                    running_job.status = "failed"
            active = OperationRepository(session).list_active_operations(limit=1)
            if active:
                return
            selected = session.execute(
                select(ForecastJobRow, ContractVersionRow.ticker)
                .join(
                    ContractVersionRow,
                    ContractVersionRow.id == ForecastJobRow.contract_version_id,
                )
                .where(
                    ForecastJobRow.mandate_id == mandate_id,
                    ForecastJobRow.status == "scheduled",
                )
                .order_by(ForecastJobRow.scheduled_at, ForecastJobRow.rank, ForecastJobRow.id)
                .limit(1)
            ).one_or_none()
            if selected is None:
                return
            job_row = selected[0]
            job_id = job_row.id
            ticker = selected[1]
        await dispatcher.submit_campaign_forecast(
            job_id=job_id,
            market=ticker,
            expected_config_fingerprint=config_hash,
        )
        with self._session_factory.begin() as session:
            session.execute(
                update(ForecastJobRow)
                .where(ForecastJobRow.id == job_id, ForecastJobRow.status == "scheduled")
                .values(status="running")
            )

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Oracle campaign scan failed; the next interval remains scheduled."
                )
            with suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=self._scan_interval.total_seconds(),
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
    input_tokens = _GEMINI_CALLS_PER_FORECAST * settings.llm.max_input_bytes
    output_tokens = _GEMINI_CALLS_PER_FORECAST * settings.llm.max_output_tokens
    return ProviderBudgetEnvelope(
        forecast_count=1,
        gemini_calls=_GEMINI_CALLS_PER_FORECAST,
        provider_attempts=_GEMINI_CALLS_PER_FORECAST * (settings.llm.max_retries + 1),
        firecrawl_searches=_FIRECRAWL_SEARCHES_PER_FORECAST,
        firecrawl_scrapes=_FIRECRAWL_SCRAPES_PER_FORECAST,
        firecrawl_credits=_FIRECRAWL_CREDITS_PER_FORECAST,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cost_microdollars=gemini_36_flash_standard_cost_microdollars(
            input_tokens=input_tokens,
            output_tokens=output_tokens,
        ),
    )


def _job_idempotency_key(job_id: str) -> str:
    return f"campaign-forecast-{sha256_json(job_id)[:32]}"
