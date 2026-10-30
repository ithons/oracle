"""The maker as a campaign portfolio: token binding, mandate hash, CLI flags, supervisor loop."""

from __future__ import annotations

import asyncio
import shlex
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from pytest import MonkeyPatch
from sqlalchemy import select
from typer.testing import CliRunner

from oracle.cli import main as cli_main
from oracle.persistence.models import TradingAlertRow
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.services.campaign_mandates import (
    CampaignTerms,
    build_campaign_proposal,
    start_campaign,
    start_command,
)
from oracle.services.campaign_reporting import mandate_for_reporting
from oracle.services.campaign_supervisor import CampaignSupervisor
from oracle.services.universe import UniverseEngine
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    CampaignMandate,
    ForecastPolicy,
    LedgerAccount,
    MakerRules,
    StrategyId,
    StrategyRules,
    hash_model,
)
from tests.support.maker_campaign import maker_mandate, start, store
from tests.test_campaign_mandates import _campaign_settings, _memory_factory, _ready
from tests.test_campaign_supervisor import _RecordingUniverseEngine

_NOW = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
_MAKER_TERMS = CampaignTerms(strategies=(*ALL_STRATEGIES, StrategyId.MENTIONS_MAKER))


def test_the_maker_is_opt_in_and_earlier_campaign_terms_are_unchanged() -> None:
    assert StrategyId.MENTIONS_MAKER not in ALL_STRATEGIES
    assert not StrategyId.MENTIONS_MAKER.uses_llm
    assert "maker_rules" not in CampaignTerms().as_json(ForecastPolicy())
    assert _MAKER_TERMS.as_json(ForecastPolicy())["maker_rules"] == MakerRules().model_dump(
        mode="json"
    )


def test_approval_token_binds_the_maker_and_its_rules(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    tokens = {
        build_campaign_proposal(settings, terms, now=_NOW).approval_token
        for terms in (
            CampaignTerms(),
            _MAKER_TERMS,
            replace(_MAKER_TERMS, maker_rules=MakerRules(fair_shrink_units=500)),
            replace(_MAKER_TERMS, maker_rules=MakerRules(cancel_lead_minutes=15)),
            replace(_MAKER_TERMS, maker_rules=MakerRules(kill_min_events=40)),
        )
    }
    assert len(tokens) == 5
    # Maker rules a campaign does not trade never reach its token.
    plain = build_campaign_proposal(
        settings, replace(CampaignTerms(), maker_rules=MakerRules(min_edge_units=300)), now=_NOW
    )
    assert (
        plain.approval_token
        == build_campaign_proposal(settings, CampaignTerms(), now=_NOW).approval_token
    )
    report = build_campaign_proposal(settings, _MAKER_TERMS, now=_NOW).report
    assert "Mentions maker: no LLM input" in report
    assert "cancelled 10 minutes before the event starts" in report


def test_start_binds_maker_rules_into_the_mandate_hash_and_funds_the_portfolio(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    _ready(monkeypatch)
    terms = replace(_MAKER_TERMS, maker_rules=MakerRules(min_edge_units=200))
    proposal = build_campaign_proposal(settings, terms, now=_NOW)
    mandate = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=terms,
        approval_token=proposal.approval_token,
        now=_NOW,
    )
    assert mandate.maker_rules == MakerRules(min_edge_units=200)
    assert mandate.forecast_strategies == ALL_STRATEGIES
    tampered = mandate.model_dump()
    tampered["maker_rules"]["min_edge_units"] = 100
    with pytest.raises(ValueError, match="mandate_hash"):
        CampaignMandate.model_validate(tampered)
    with factory() as session:
        balances = (
            TradingLedgerRepository(session)
            .rebuild(campaign_portfolio_id(mandate.id, StrategyId.MENTIONS_MAKER.value))
            .balances_microdollars
        )
    assert balances[LedgerAccount.CASH] == mandate.bankroll_microdollars


_MAKER_ONLY = CampaignTerms(strategies=(StrategyId.MENTIONS_MAKER,))


def _refuse_providers(monkeypatch: MonkeyPatch) -> None:
    def blocked(_self: object) -> tuple[str, ...]:
        return ("vertex: application default credentials are not configured",)

    def unbound(_settings: object) -> str:
        raise ValueError("Vertex credentials are unavailable: not bound")

    monkeypatch.setattr(
        "oracle.services.campaign_mandates.ReadinessService.paid_forecast_blockers", blocked
    )
    monkeypatch.setattr("oracle.services.campaign_mandates.current_mandate_fingerprint", unbound)


def test_a_maker_only_report_prints_no_forecast_cost(tmp_path: Path) -> None:
    proposal = build_campaign_proposal(_campaign_settings(tmp_path), _MAKER_ONLY, now=_NOW)

    assert proposal.envelope.as_tuple() == (0,) * 9
    assert proposal.expected_gross_microdollars == proposal.expected_net_microdollars == 0
    assert proposal.ceiling_microdollars == proposal.daily_ceiling_microdollars == 0
    assert "mentions maker only for 14 days" in proposal.report
    assert "Provider cost: none." in proposal.report
    for forecast_line in (
        "forecasts/day",
        "Expected provider cost",
        "Hard ceiling",
        "envelope",
        "Triage",
        "Entry band",
        "Recent moves",
    ):
        assert forecast_line not in proposal.report
    assert "Mentions maker: no LLM input" in proposal.report


def test_a_maker_only_campaign_starts_without_adc_and_reserves_nothing(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    _refuse_providers(monkeypatch)
    proposal = build_campaign_proposal(settings, _MAKER_ONLY, now=_NOW)

    mandate = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=_MAKER_ONLY,
        approval_token=proposal.approval_token,
        now=_NOW,
    )

    assert mandate.forecast_strategies == ()
    assert set(mandate.provider_limits.model_dump().values()) == {0}
    assert mandate.forecast_config_hash == proposal.config_pin
    assert mandate.trading_pin == (proposal.config_pin, False)


def test_any_llm_strategy_keeps_the_adc_guard(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    settings = _campaign_settings(tmp_path)
    _refuse_providers(monkeypatch)
    for strategies in (
        (StrategyId.BLIND_AGGREGATE, StrategyId.FAVORITE_BASELINE),
        (StrategyId.BLIND_AGGREGATE, StrategyId.MENTIONS_MAKER),
    ):
        terms = CampaignTerms(strategies=strategies)
        proposal = build_campaign_proposal(settings, terms, now=_NOW)
        assert "Hard ceiling" in proposal.report
        with pytest.raises(ValueError, match="readiness is blocked"):
            start_campaign(
                settings=settings,
                session_factory=_memory_factory(),
                terms=terms,
                approval_token=proposal.approval_token,
                now=_NOW,
            )


@pytest.mark.parametrize(
    "strategies",
    [
        (StrategyId.FAVORITE_BASELINE,),
        (StrategyId.FAVORITE_BASELINE, StrategyId.MENTIONS_MAKER),
    ],
    ids=["favorite_only", "favorite_and_maker"],
)
def test_rule_only_campaigns_pay_for_no_forecast(
    tmp_path: Path, monkeypatch: MonkeyPatch, strategies: tuple[StrategyId, ...]
) -> None:
    settings = _campaign_settings(tmp_path)
    _refuse_providers(monkeypatch)
    terms = CampaignTerms(strategies=strategies)
    proposal = build_campaign_proposal(settings, terms, now=_NOW)

    assert proposal.envelope.as_tuple() == (0,) * 9
    assert proposal.expected_gross_microdollars == proposal.ceiling_microdollars == 0
    assert "Provider cost: none." in proposal.report
    assert "shared, not caused by it" not in proposal.report
    assert "Hard ceiling" not in proposal.report
    assert "Favorite baseline: no LLM input" in proposal.report
    # The baseline still crosses the book, so the taker rules still bind it.
    assert "Entry band" in proposal.report and "Spread:" in proposal.report
    mandate = start_campaign(
        settings=settings,
        session_factory=_memory_factory(),
        terms=terms,
        approval_token=proposal.approval_token,
        now=_NOW,
    )
    assert not mandate.calls_providers
    assert set(mandate.provider_limits.model_dump().values()) == {0}


def test_a_favorite_only_campaign_without_scan_picks_is_refused(tmp_path: Path) -> None:
    terms = CampaignTerms(
        strategies=(StrategyId.FAVORITE_BASELINE,),
        strategy_rules=StrategyRules.current(favorite_markets_per_day=None),
    )
    with pytest.raises(ValueError, match="buys only scan candidates"):
        build_campaign_proposal(_campaign_settings(tmp_path), terms, now=_NOW)


def test_maker_rules_exist_exactly_when_the_maker_trades() -> None:
    mandate = maker_mandate(_NOW)
    without_rules = mandate.model_copy(update={"maker_rules": None})
    with pytest.raises(ValueError, match="maker rules"):
        CampaignMandate.model_validate(
            {
                **without_rules.model_dump(),
                "mandate_hash": hash_model(without_rules, "mandate_hash"),
            }
        )
    stray = mandate.model_copy(update={"strategies": (StrategyId.FAVORITE_BASELINE,)})
    with pytest.raises(ValueError, match="maker rules"):
        CampaignMandate.model_validate(
            {**stray.model_dump(), "mandate_hash": hash_model(stray, "mandate_hash")}
        )
    legacy = mandate.model_copy(
        update={"strategies": (StrategyId.FAVORITE_BASELINE,), "maker_rules": None}
    )
    payload = {**legacy.model_dump(mode="json"), "mandate_hash": hash_model(legacy, "mandate_hash")}
    # A mandate stored before maker rules existed has no key at all and keeps its hash.
    del payload["maker_rules"]
    assert CampaignMandate.model_validate(payload).maker_rules is None


def test_cli_maker_flags_round_trip_through_the_start_command(monkeypatch: MonkeyPatch) -> None:
    reported: list[CampaignTerms] = []
    started: list[CampaignTerms] = []
    monkeypatch.setattr(
        cli_main, "_print_campaign_report", lambda terms, _workspace: reported.append(terms)
    )
    monkeypatch.setattr(
        cli_main, "_start_campaign", lambda terms, _token, _workspace: started.append(terms)
    )
    flags = [
        "--strategy",
        "mentions_maker",
        "--maker-fair-shrink",
        "0.05",
        "--maker-min-edge",
        "0.02",
        "--maker-cancel-lead-minutes",
        "15",
        "--maker-event-cap-bps",
        "200",
        "--maker-kill-min-contracts",
        "500",
        "--maker-kill-min-events",
        "40",
        "--maker-kill-margin",
        "0.02",
    ]
    result = CliRunner().invoke(cli_main.app, ["campaign", "report", *flags])
    assert result.exit_code == 0, result.output
    terms = reported[0]
    assert terms.strategies == (StrategyId.MENTIONS_MAKER,)
    assert terms.maker_rules == MakerRules(
        fair_shrink_units=500,
        min_edge_units=200,
        cancel_lead_minutes=15,
        max_event_exposure_bps=200,
        kill_min_contracts=500,
        kill_min_events=40,
        kill_margin_units=200,
    )
    command = start_command(terms, "token")
    assert command.endswith(
        "--strategy mentions_maker --maker-fair-shrink 0.05 --maker-min-edge 0.02 "
        "--maker-kill-margin 0.02 --maker-cancel-lead-minutes 15 --maker-event-cap-bps 200 "
        "--maker-kill-min-contracts 500 --maker-kill-min-events 40"
    )
    replay = CliRunner().invoke(cli_main.app, shlex.split(command)[1:])
    assert replay.exit_code == 0, replay.output
    assert started == [terms]


class _CountingMaker:
    def __init__(self, error: Exception | None = None) -> None:
        self.ticks = 0
        self.error = error

    async def run_once(self, *, stand_down: str | None = None) -> object:
        del stand_down
        self.ticks += 1
        if self.error is not None:
            raise self.error
        return None


@pytest.mark.asyncio
async def test_a_maker_only_campaign_never_scans_for_forecasts() -> None:
    factory = store()
    mandate = maker_mandate(_NOW)
    start(factory, mandate)
    universe = _RecordingUniverseEngine()
    supervisor = CampaignSupervisor(
        session_factory=factory, universe_engine=cast(UniverseEngine, universe), clock=lambda: _NOW
    )
    assert await supervisor.run_once() == 0
    assert universe.mandates == []


@pytest.mark.asyncio
async def test_maker_tick_failure_is_alerted_and_never_raised() -> None:
    factory = store()
    maker = _CountingMaker(RuntimeError("tape down"))
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _RecordingUniverseEngine()),
        clock=lambda: _NOW,
        maker_service=maker,
    )
    assert not await supervisor.run_maker_once()
    with factory() as session:
        alert = session.scalars(
            select(TradingAlertRow).where(TradingAlertRow.code == "supervisor_maker_failed")
        ).one()
    assert alert.detail == "RuntimeError: tape down"


@pytest.mark.asyncio
async def test_the_maker_loop_runs_beside_the_scan_loop_and_stops_with_it() -> None:
    factory = store()
    maker = _CountingMaker()
    supervisor = CampaignSupervisor(
        session_factory=factory,
        universe_engine=cast(UniverseEngine, _RecordingUniverseEngine()),
        clock=lambda: _NOW,
        scan_interval=timedelta(minutes=15),
        maker_service=maker,
        maker_interval=timedelta(seconds=60),
    )
    await supervisor.start()
    for _ in range(50):
        if maker.ticks:
            break
        await asyncio.sleep(0.01)
    await supervisor.stop()
    assert maker.ticks == 1


@pytest.mark.parametrize(
    ("strategies", "validated"),
    [
        ((StrategyId.MENTIONS_MAKER,), False),
        ((StrategyId.BLIND_AGGREGATE, StrategyId.MENTIONS_MAKER), True),
    ],
    ids=["maker_only", "with_forecasts"],
)
def test_report_pnl_prints_forecast_validation_only_for_forecast_strategies(
    strategies: tuple[StrategyId, ...], validated: bool
) -> None:
    factory = store()
    start(factory, maker_mandate(_NOW, strategies=strategies))
    with factory() as session:
        summary = mandate_for_reporting(session, now=_NOW)
        assert summary is not None
        text = cli_main.campaign_pnl_text(session, summary, now=_NOW)

    assert "Mentions maker" in text or "mentions_maker" in text
    assert ("Markout drift" in text) is validated
    assert ("Recent-move guard" in text) is validated
