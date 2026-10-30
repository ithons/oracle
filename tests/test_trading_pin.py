"""Every trading path compares the build with the mandate pin before it buys or posts."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import cast

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.oms.resting import open_orders
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.models import OrderEventRow, TradingAlertRow
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_supervisor import CampaignSupervisor
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine, UniverseScanResult
from oracle.trading.schemas import CampaignMandate, StrategyId, StrategyRules, hash_model
from tests.support.maker_campaign import Clock, maker_mandate, recorded_client, start, store
from tests.support.maker_service import maker_service
from tests.support.mention_fixtures import RecordedMentions
from tests.test_campaign_supervisor import (
    _campaign,
    _CountingPoller,
    _factory,
    _FakeDecisions,
    _FakeDispatcher,
    _FakeMaterializer,
    _finish,
    _jobs,
    _paper,
)
from tests.test_campaign_universe import _NOW
from tests.test_campaign_universe import _mandate as _forecast_mandate
from tests.test_mentions_maker_strategy import POST_AT

_EDITED = "e" * 64


@dataclass
class _Pin:
    """The pin the build gives; ``edited`` simulates a code change mid-campaign."""

    edited: bool = False
    checks: list[str] = field(default_factory=list)

    def __call__(self, mandate: CampaignMandate) -> str:
        self.checks.append(mandate.id)
        return _EDITED if self.edited else mandate.trading_pin[0]


def _alerts(factory: sessionmaker[Session], code: str) -> list[TradingAlertRow]:
    with factory() as session:
        return list(
            session.scalars(select(TradingAlertRow).where(TradingAlertRow.code == code)).all()
        )


@pytest.mark.asyncio
async def test_an_edited_build_stands_the_maker_down_and_keeps_settling() -> None:
    clock = Clock(POST_AT)
    factory = store()
    mandate = maker_mandate(POST_AT)
    start(factory, mandate)
    pin = _Pin()
    settlement, valuation = _CountingPoller(), _CountingPoller()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, object()),
        clock=clock,
        settlement_service=cast(CampaignSettlementService, settlement),
        valuation_service=cast(CampaignValuationService, valuation),
        maker_service=maker_service(factory, recorded_client(RecordedMentions(clock)), clock),
        pin_verifier=pin,
    )

    # A maker-only mandate's pin is compared too, and a matching build quotes.
    assert await supervisor.run_maker_once()
    with factory() as session:
        assert len(open_orders(session, strategy="mentions_maker")) == 4
    assert pin.checks == [mandate.id]

    pin.edited = True
    clock.now = POST_AT + timedelta(seconds=30)
    assert not await supervisor.run_maker_once()
    clock.now = POST_AT + timedelta(seconds=60)
    assert not await supervisor.run_maker_once()

    with factory() as session:
        assert open_orders(session, strategy="mentions_maker") == ()
        reasons = set(
            session.scalars(select(OrderEventRow.detail).where(OrderEventRow.kind == "cancelled"))
        )
    assert reasons == {"pin_mismatch"}
    (alert,) = _alerts(factory, "mandate_pin_mismatch")
    assert alert.severity == "critical" and _EDITED in alert.detail
    await supervisor.run_once()
    assert (settlement.polls, valuation.polls) == (1, 1)


@dataclass
class _RecordingFavorites:
    traded: list[str] = field(default_factory=list)

    async def trade(self, mandate: CampaignMandate, scan: UniverseScanResult) -> object:
        del scan
        self.traded.append(mandate.id)
        return ()


class _OneScan:
    async def scan(self, mandate: CampaignMandate, *, now: datetime, **_: object) -> object:
        del mandate, now
        return object()


@pytest.mark.asyncio
async def test_an_edited_build_never_buys_favorite_scan_candidates() -> None:
    factory = _factory()
    draft = _forecast_mandate(max_daily_forecasts=2, max_forecasts=2).model_copy(
        update={
            "strategies": (StrategyId.FAVORITE_BASELINE,),
            "strategy_rules": StrategyRules.current(),
            "trading_config_pin": "c" * 64,
        }
    )
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    pin = _Pin()
    favorites = _RecordingFavorites()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _OneScan()),
        clock=lambda: _NOW,
        favorite_service=favorites,
        pin_verifier=pin,
    )

    await supervisor.run_once()
    pin.edited = True
    await supervisor.run_once()

    assert favorites.traded == [mandate.id]
    assert len(_alerts(factory, "mandate_pin_mismatch")) == 1


@pytest.mark.asyncio
async def test_an_edited_build_never_trades_a_finished_forecast() -> None:
    factory = _factory()
    mandate, job_ids = await _campaign(factory, ("KX-A",))
    decisions = _FakeDecisions()
    pin = _Pin()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _OneScan()),
        clock=lambda: _NOW,
        settlement_service=cast(CampaignSettlementService, _CountingPoller()),
        valuation_service=cast(CampaignValuationService, _CountingPoller()),
        decision_service=cast(CampaignDecisionService, decisions),
        signal_materializer=cast(CampaignSignalMaterializer, _FakeMaterializer()),
        usage_finalizer=CampaignUsageFinalizer(factory),
        pin_verifier=pin,
    )
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    _finish(factory, job_ids[0], succeeded=True)
    pin.edited = True

    await supervisor.run_once()

    assert decisions.decided == []
    job = _jobs(factory)[job_ids[0]]
    assert job.status == "completed"
    assert "mandate pin" in (job.last_error or "")
    # A paid mandate approved before the trading pin is compared with credentials, like dispatch.
    assert mandate.trading_pin == (mandate.forecast_config_hash, True)
    assert len(_alerts(factory, "mandate_pin_mismatch")) == 1


@pytest.mark.asyncio
async def test_an_unverifiable_build_stands_the_maker_down_as_unavailable() -> None:
    clock = Clock(POST_AT)
    factory = store()
    start(factory, maker_mandate(POST_AT))
    verifiable = [True]

    def pin(mandate: CampaignMandate) -> str:
        if not verifiable[0]:
            raise OSError("prompts directory is unreadable")
        return mandate.trading_pin[0]

    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, object()),
        clock=clock,
        maker_service=maker_service(factory, recorded_client(RecordedMentions(clock)), clock),
        pin_verifier=pin,
    )
    assert await supervisor.run_maker_once()
    verifiable[0] = False
    clock.now = POST_AT + timedelta(seconds=30)

    assert not await supervisor.run_maker_once()

    with factory() as session:
        assert open_orders(session, strategy="mentions_maker") == ()
        reasons = set(
            session.scalars(select(OrderEventRow.detail).where(OrderEventRow.kind == "cancelled"))
        )
    assert reasons == {"pin_unavailable"}
    assert len(_alerts(factory, "campaign_trading_blocked")) == 1
