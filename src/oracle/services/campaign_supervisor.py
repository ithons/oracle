from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime, timedelta

from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.time import utc_now
from oracle.market.kalshi_client import KalshiClient
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.providers.rate_cards import gemini_36_flash_standard_cost_microdollars
from oracle.services.universe import UniverseEngine

logger = logging.getLogger(__name__)

_GEMINI_CALLS_PER_FORECAST = 26
_FIRECRAWL_SEARCHES_PER_FORECAST = 4
_FIRECRAWL_SCRAPES_PER_FORECAST = 6
_FIRECRAWL_CREDITS_PER_FORECAST = 14


class CampaignSupervisor:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        universe_engine: UniverseEngine,
        clock: Callable[[], datetime] = utc_now,
        scan_interval: timedelta = timedelta(minutes=15),
    ) -> None:
        if scan_interval.total_seconds() <= 0:
            raise ValueError("campaign scan interval must be positive")
        self._session_factory = session_factory
        self._universe_engine = universe_engine
        self._clock = clock
        self._scan_interval = scan_interval
        self._stop = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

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
            mandate = CampaignMandateRepository(session).active(at=now)
        if mandate is None:
            return
        await self._universe_engine.scan(
            mandate,
            now=now,
            is_cancelled=self._stop.is_set,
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
    universe = UniverseEngine(
        session_factory=session_factory,
        market_client=KalshiClient(
            settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        ),
        per_forecast_budget=envelope,
    )
    return CampaignSupervisor(session_factory=session_factory, universe_engine=universe)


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
