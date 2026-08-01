from __future__ import annotations

from pathlib import Path

from pytest import MonkeyPatch
from sqlalchemy import create_engine, func, select

from oracle.core.time import utc_now
from oracle.persistence.models import CampaignMandateRow, ProviderRateCardRow
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.services.pilot_campaign import (
    PILOT_MAX_FORECASTS,
    build_pilot_proposal,
    end_pilot,
    start_pilot,
)
from oracle.trading.schemas import TradingMode
from tests.test_cli_builders import _settings


def test_pilot_requires_fresh_report_token_and_persists_exact_mandate(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    registry = tmp_path / "tools.toml"
    registry.write_text("tools = []\n", encoding="utf-8")
    settings = _settings(tmp_path=tmp_path, registry_path=registry)
    proposal = build_pilot_proposal(settings)
    monkeypatch.setattr(
        "oracle.services.pilot_campaign.ReadinessService.paid_forecast_blockers",
        lambda _self: (),
    )
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    now = utc_now()

    mandate = start_pilot(
        settings=settings,
        session_factory=factory,
        approval_token=proposal.approval_token,
        now=now,
    )

    assert mandate.provider_limits.max_forecasts == PILOT_MAX_FORECASTS
    assert mandate.provider_limits.max_firecrawl_credits == 28
    assert mandate.expires_at - mandate.starts_at == mandate.expires_at - now
    assert "Results do not count toward the eight-week promotion cohort" in proposal.report
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(CampaignMandateRow)) == 1
        assert session.scalar(select(func.count()).select_from(ProviderRateCardRow)) == 2
        assert TradingRuntimeRepository(session).get_or_create().modes.trading_mode is (
            TradingMode.PAPER
        )

    end_pilot(session_factory=factory)

    with factory() as session:
        assert TradingRuntimeRepository(session).get_or_create().modes.trading_mode is (
            TradingMode.DISABLED
        )
