from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import cast

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.session import create_schema
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.services.campaign_supervisor import CampaignSupervisor, maximum_forecast_envelope
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import (
    AccountEnvironment,
    CampaignMandate,
    ForecastMode,
    OperatingModes,
    TradingMode,
)
from tests.test_campaign_universe import _NOW, _mandate
from tests.test_cli_builders import _settings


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


def _factory() -> sessionmaker[Session]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    return sessionmaker(engine, expire_on_commit=False)


async def test_campaign_supervisor_is_idle_without_an_active_mandate() -> None:
    factory = _factory()
    universe = _RecordingUniverseEngine()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, universe),
    )

    await supervisor.run_once()

    assert universe.mandates == []


async def test_campaign_supervisor_scans_active_mandate_once() -> None:
    factory = _factory()
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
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
    universe = _RecordingUniverseEngine()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, universe),
        clock=lambda: _NOW,
    )

    await supervisor.run_once()

    assert universe.mandates == [mandate.id]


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


def test_maximum_forecast_envelope_is_finite_and_conservative(tmp_path: Path) -> None:
    settings = _settings(tmp_path=tmp_path, registry_path=tmp_path / "tools.toml")

    envelope = maximum_forecast_envelope(settings)

    assert envelope.gemini_calls == 26
    assert envelope.provider_attempts == 78
    assert envelope.firecrawl_credits == 14
    assert envelope.input_tokens == 5_200_000
    assert envelope.output_tokens == 851_968
    assert envelope.cost_microdollars == 14_189_760
