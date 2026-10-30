from __future__ import annotations

import shlex
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pytest import MonkeyPatch
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker
from typer.testing import CliRunner

from oracle.cli import main as cli_main
from oracle.cli.main import render_pnl_report
from oracle.config import Settings
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.models import CampaignMandateRow, ProviderRateCardRow
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.providers.rate_cards import ProviderRateCard
from oracle.services.campaign_mandates import (
    PILOT_TERMS,
    CampaignTerms,
    build_campaign_proposal,
    end_campaign,
    start_campaign,
    start_command,
)
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.services.campaign_supervisor import maximum_forecast_envelope
from oracle.services.campaign_usage import _mandate_rate_cards
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    CampaignMandate,
    ForecastPolicy,
    LedgerAccount,
    ResearchQualityFloor,
    StrategyId,
    StrategyRules,
    TradingMode,
    UniverseRules,
)
from tests.test_cli_builders import _settings
from tests.test_trading_api import _NOW as _TRADING_NOW
from tests.test_trading_api import _factory as _trading_factory
from tests.test_trading_api import _seed_trading_reads

_NOW = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
_PIN = "e" * 64


def _campaign_settings(tmp_path: Path) -> Settings:
    registry = tmp_path / "tools.toml"
    registry.write_text("tools = []\n", encoding="utf-8")
    return _settings(tmp_path=tmp_path, registry_path=registry)


def _memory_factory() -> sessionmaker[Session]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    return create_session_factory(engine)


def _ready(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(
        "oracle.services.campaign_mandates.ReadinessService.paid_forecast_blockers",
        lambda _self: (),
    )
    monkeypatch.setattr(
        "oracle.services.campaign_mandates.current_mandate_fingerprint", lambda _s: _PIN
    )


def test_default_report_prices_ten_forecasts_a_day_for_two_weeks(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    proposal = build_campaign_proposal(settings, CampaignTerms(), now=_NOW)
    envelope = maximum_forecast_envelope(settings)

    assert proposal.terms.total_forecasts == 140
    # 3 agents, full stages and triage: 15 calls at the measured 273k/68k tokens per 26 calls.
    assert proposal.expected_gross_microdollars == 530_475 * 140 == 74_266_500
    assert proposal.expected_net_microdollars == 37_133_250
    assert proposal.ceiling_microdollars == envelope.cost_microdollars * 140
    assert proposal.daily_ceiling_microdollars == envelope.cost_microdollars * 10
    assert "10 forecasts/day for 14 days" in proposal.report
    assert "$74.27 gross" in proposal.report
    assert "~$37.13 net" in proposal.report
    assert "Forecasting: 3 agents, full, triage" in proposal.report
    assert proposal.policy.max_daily_triage_calls == 30
    assert "At most 30 triages per UTC day" in proposal.report
    assert "buys up to 10 eligible markets a UTC day straight from each scan" in proposal.report
    assert "5% per market (1% when triage flags a rule risk)" in proposal.report
    assert f"Approval token: {proposal.approval_token}" in proposal.report


def test_expected_net_stops_crediting_after_the_promotion_ends(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    late = build_campaign_proposal(
        settings,
        CampaignTerms(forecasts_per_day=1, days=2),
        now=datetime(2026, 12, 31, 12, tzinfo=UTC),
    )

    assert late.expected_gross_microdollars == 1_060_950
    assert late.expected_net_microdollars == 265_238 + 530_475


def test_approval_token_binds_every_parameter_but_not_the_clock(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    base = CampaignTerms()
    variants = (
        replace(base, forecasts_per_day=9),
        replace(base, days=13),
        replace(base, bankroll_per_strategy_microdollars=999_000_000),
        replace(base, min_research_quality=ResearchQualityFloor.DEGRADED),
        replace(base, universe_rules=UniverseRules(exclude_series=("KXNFLGAME",))),
        replace(base, universe_rules=UniverseRules(max_close_seconds=3 * 86_400)),
    )

    token = build_campaign_proposal(settings, base, now=_NOW).approval_token
    later = build_campaign_proposal(settings, base, now=_NOW + timedelta(hours=5))
    others = {
        build_campaign_proposal(settings, terms, now=_NOW).approval_token for terms in variants
    }

    assert later.approval_token == token
    assert token not in others
    assert len(others) == len(variants)


def test_the_report_prints_the_start_command_that_accepts_its_token(
    tmp_path: Path,
) -> None:
    settings = _campaign_settings(tmp_path)
    pilot = build_campaign_proposal(settings, PILOT_TERMS, now=_NOW)
    custom_terms = CampaignTerms(
        forecasts_per_day=3,
        days=5,
        bankroll_per_strategy_microdollars=250_500_000,
        universe_rules=UniverseRules(
            min_close_seconds=5_400, include_categories=("Sports", "Pop culture")
        ),
    )
    custom = build_campaign_proposal(settings, custom_terms, now=_NOW)

    assert f"oracle campaign start-pilot --approve {pilot.approval_token}" in pilot.report
    assert start_command(custom_terms, custom.approval_token) == (
        f"oracle campaign start --approve {custom.approval_token} --forecasts-per-day 3 "
        "--days 5 --bankroll-per-strategy 250.5 --min-close-hours 1.5 "
        "--include-category Sports --include-category 'Pop culture'"
    )
    assert start_command(custom_terms, custom.approval_token) in custom.report


def test_start_command_keeps_whole_dollar_bankrolls(tmp_path: Path) -> None:
    # rstrip("0") once printed a $500 bankroll as "5", so the command was unusable.
    terms = CampaignTerms(bankroll_per_strategy_microdollars=500_000_000)
    proposal = build_campaign_proposal(_campaign_settings(tmp_path), terms, now=_NOW)

    assert "--bankroll-per-strategy 500" in start_command(terms, proposal.approval_token)


def test_campaign_terms_reject_out_of_range_values() -> None:
    with pytest.raises(ValueError, match="forecasts per day"):
        CampaignTerms(forecasts_per_day=0)
    with pytest.raises(ValueError, match="forecasts per day"):
        CampaignTerms(forecasts_per_day=97)
    with pytest.raises(ValueError, match="campaign days"):
        CampaignTerms(days=0)


def test_start_requires_the_exact_token_and_ready_credentials(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    proposal = build_campaign_proposal(settings, CampaignTerms(), now=_NOW)

    with pytest.raises(ValueError, match="approval token does not match"):
        start_campaign(
            settings=settings,
            session_factory=factory,
            terms=replace(CampaignTerms(), days=7),
            approval_token=proposal.approval_token,
            now=_NOW,
        )
    monkeypatch.setattr(
        "oracle.services.campaign_mandates.ReadinessService.paid_forecast_blockers",
        lambda _self: ("credentials: Application Default Credentials are missing",),
    )
    with pytest.raises(ValueError, match="Application Default Credentials are missing"):
        start_campaign(
            settings=settings,
            session_factory=factory,
            terms=CampaignTerms(),
            approval_token=proposal.approval_token,
            now=_NOW,
        )
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(CampaignMandateRow)) == 0


def test_start_persists_a_funded_credit_priced_mandate(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    _ready(monkeypatch)
    terms = CampaignTerms(min_research_quality=ResearchQualityFloor.DEGRADED)
    proposal = build_campaign_proposal(settings, terms, now=_NOW)
    envelope = maximum_forecast_envelope(settings)

    mandate = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=terms,
        approval_token=proposal.approval_token,
        now=_NOW,
    )

    assert mandate.forecast_config_hash == _PIN
    assert mandate.min_research_quality is ResearchQualityFloor.DEGRADED
    assert mandate.expires_at - mandate.starts_at == timedelta(days=14)
    assert mandate.universe_rules.max_daily_forecasts == 10
    assert mandate.provider_limits.max_forecasts == 140
    assert mandate.provider_limits.max_daily_forecasts == 10
    assert mandate.provider_limits.max_cost_microdollars == envelope.cost_microdollars * 140
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(ProviderRateCardRow)) == 2
        cards = _mandate_rate_cards(session, mandate.id)
        assert cards.model.credit_basis_points_at(_NOW) == 5_000
        assert ProviderRateCard.model_validate(cards.model.model_dump()) == cards.model
        assert TradingRuntimeRepository(session).get_or_create().modes.trading_mode is (
            TradingMode.PAPER
        )
        for strategy in mandate.strategies:
            balances = (
                TradingLedgerRepository(session)
                .rebuild(campaign_portfolio_id(mandate.id, strategy.value))
                .balances_microdollars
            )
            assert balances[LedgerAccount.CASH] == mandate.bankroll_microdollars


def test_ending_a_campaign_frees_the_slot_and_keeps_it_reportable(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    _ready(monkeypatch)
    token = build_campaign_proposal(settings, PILOT_TERMS, now=_NOW).approval_token
    first = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=PILOT_TERMS,
        approval_token=token,
        now=_NOW,
    )

    ending = end_campaign(session_factory=factory, now=_NOW + timedelta(hours=1))
    # A token starts one campaign; replaying it from shell history is refused.
    with pytest.raises(ValueError, match="starts one campaign only"):
        start_campaign(
            settings=settings,
            session_factory=factory,
            terms=PILOT_TERMS,
            approval_token=token,
            now=_NOW + timedelta(hours=2),
        )
    fresh = build_campaign_proposal(
        settings, PILOT_TERMS, now=_NOW, previous_mandate_id=first.id
    ).approval_token
    second = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=PILOT_TERMS,
        approval_token=fresh,
        now=_NOW + timedelta(hours=2),
    )

    assert ending.mandate_id == first.id
    assert ending.trading_disabled
    assert second.id != first.id
    with factory() as session:
        assert CampaignMandateRepository(session).active(at=_NOW + timedelta(hours=3)) == second
        ended = mandate_for_reporting(session, now=_NOW, mandate_id=first.id)
        assert ended is not None
        assert ended.ended_at == _NOW + timedelta(hours=1)
        assert not ended.active_at(_NOW + timedelta(hours=1))


def test_pnl_report_prints_every_strategy_with_costs_and_quality() -> None:
    factory = _trading_factory()
    _seed_trading_reads(factory)
    with factory() as session:
        mandate = mandate_for_reporting(session, now=_TRADING_NOW)
        assert mandate is not None
        report = render_pnl_report(mandate, mandate_pnl(session, mandate), now=_TRADING_NOW)

    assert "blind_aggregate" in report
    assert "price_aware_aggregate" in report
    assert "Provider cost net (shared)" in report
    assert "All-in PnL (net, own cost)" in report
    assert "0.200000" in report
    assert "Settled positions" in report
    assert "blind_aggregate by research quality:" in report
    assert "pass" in report


def test_default_terms_fund_all_four_strategies_under_bound_rules(tmp_path: Path) -> None:
    proposal = build_campaign_proposal(_campaign_settings(tmp_path), CampaignTerms(), now=_NOW)

    assert proposal.terms.strategies == ALL_STRATEGIES
    assert proposal.terms.strategy_rules == StrategyRules.current()
    assert "Funds: 4 isolated simulated portfolios" in proposal.report
    assert "below $0.3 or above $0.95" in proposal.report
    assert "YES spread of at most $0.1" in proposal.report
    assert "Market blend: 1/3 blind aggregate and 2/3 market midpoint" in proposal.report
    assert "buys the one side asking $0.85 to $0.95" in proposal.report


def test_approval_token_binds_strategies_and_strategy_rules(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    base = CampaignTerms()
    variants = (
        replace(base, strategies=(StrategyId.BLIND_AGGREGATE, StrategyId.FAVORITE_BASELINE)),
        replace(
            base,
            strategy_rules=StrategyRules(
                blend_llm_weight_numerator=1, blend_llm_weight_denominator=4
            ),
        ),
        replace(base, strategy_rules=StrategyRules.current(favorite_min_price_units=8_600)),
        replace(base, strategy_rules=StrategyRules.current(favorite_max_price_units=9_400)),
        replace(base, strategy_rules=StrategyRules.current(min_entry_price_units=3_500)),
        replace(base, strategy_rules=StrategyRules.current(max_entry_price_units=9_600)),
        replace(base, strategy_rules=StrategyRules.current(max_entry_spread_units=500)),
        replace(base, strategy_rules=StrategyRules.current(recent_move_threshold_units=1_500)),
        replace(
            base,
            forecast_policy=ForecastPolicy(
                profile=ForecastProfile.preset(ForecastStagePreset.LEAN)
            ),
            strategies=(StrategyId.BLIND_AGGREGATE, StrategyId.MARKET_BLEND),
        ),
        replace(base, forecast_policy=ForecastPolicy(exploration_share_bps=1_000)),
        replace(base, forecast_policy=ForecastPolicy(profile=ForecastProfile(agent_count=4))),
    )

    token = build_campaign_proposal(settings, base, now=_NOW).approval_token
    others = {
        build_campaign_proposal(settings, terms, now=_NOW).approval_token for terms in variants
    }

    assert token not in others
    assert len(others) == len(variants)


def test_start_binds_the_strategy_rules_into_the_mandate_hash(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _campaign_settings(tmp_path)
    factory = _memory_factory()
    _ready(monkeypatch)
    terms = CampaignTerms(strategy_rules=StrategyRules(min_entry_price_units=1_500))
    proposal = build_campaign_proposal(settings, terms, now=_NOW)

    mandate = start_campaign(
        settings=settings,
        session_factory=factory,
        terms=terms,
        approval_token=proposal.approval_token,
        now=_NOW,
    )

    assert mandate.strategies == ALL_STRATEGIES
    assert mandate.strategy_rules == terms.strategy_rules
    tampered = mandate.model_dump()
    tampered["strategy_rules"]["min_entry_price_units"] = 1_000
    with pytest.raises(ValueError, match="mandate_hash"):
        CampaignMandate.model_validate(tampered)
    with factory() as session:
        stored = CampaignMandateRepository(session).get(mandate.id)
        assert stored == mandate
        for strategy in ALL_STRATEGIES:
            balances = (
                TradingLedgerRepository(session)
                .rebuild(campaign_portfolio_id(mandate.id, strategy.value))
                .balances_microdollars
            )
            assert balances[LedgerAccount.CASH] == mandate.bankroll_microdollars


def test_cli_strategy_flags_round_trip_through_the_start_command(
    monkeypatch: MonkeyPatch,
) -> None:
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
        "market_blend",
        "--strategy",
        "favorite_baseline",
        "--blend-llm-weight",
        "0.25",
        "--favorite-min-price",
        "0.86",
        "--favorite-max-price",
        "0.94",
        "--min-entry-price",
        "0.12",
        "--max-entry-price",
        "0.98",
        "--max-entry-spread",
        "0.05",
        "--recent-move-threshold",
        "0.15",
        "--favorite-markets-per-day",
        "4",
        "--agent-count",
        "4",
        "--forecast-stages",
        "lean",
        "--no-triage",
        "--exploration-share",
        "0.1",
        "--max-daily-triage",
        "25",
    ]

    result = CliRunner().invoke(cli_main.app, ["campaign", "report", *flags])

    assert result.exit_code == 0, result.output
    terms = reported[0]
    assert terms.strategies == (StrategyId.MARKET_BLEND, StrategyId.FAVORITE_BASELINE)
    assert terms.strategy_rules == StrategyRules.current(
        blend_llm_weight_numerator=1,
        blend_llm_weight_denominator=4,
        favorite_min_price_units=8_600,
        favorite_max_price_units=9_400,
        min_entry_price_units=1_200,
        max_entry_price_units=9_800,
        max_entry_spread_units=500,
        recent_move_threshold_units=1_500,
        favorite_markets_per_day=4,
    )
    assert terms.forecast_policy == ForecastPolicy(
        profile=ForecastProfile.preset(ForecastStagePreset.LEAN, agent_count=4, triage=False),
        exploration_share_bps=1_000,
        max_daily_triage_calls=25,
    )
    command = start_command(terms, "token")
    assert command.endswith(
        "--strategy market_blend --strategy favorite_baseline --blend-llm-weight 1/4 "
        "--favorite-min-price 0.86 --favorite-max-price 0.94 --min-entry-price 0.12 "
        "--max-entry-price 0.98 --max-entry-spread 0.05 --recent-move-threshold 0.15 "
        "--favorite-markets-per-day 4 --agent-count 4 --forecast-stages lean --no-triage "
        "--exploration-share 0.1 --max-daily-triage 25"
    )
    replay = CliRunner().invoke(cli_main.app, shlex.split(command)[1:])
    assert replay.exit_code == 0, replay.output
    assert started == [terms]
    assert start_command(CampaignTerms(), "token") == "oracle campaign start --approve token"


@pytest.mark.parametrize(
    ("flag", "value"),
    [
        ("--blend-llm-weight", "1.5"),
        ("--blend-llm-weight", "third"),
        ("--min-entry-price", "0.123456"),
        ("--favorite-min-price", "0.05"),
        ("--strategy", "momentum"),
    ],
)
def test_cli_rejects_invalid_strategy_flags(
    monkeypatch: MonkeyPatch, flag: str, value: str
) -> None:
    monkeypatch.setattr(cli_main, "_print_campaign_report", lambda _terms, _workspace: None)

    result = CliRunner().invoke(cli_main.app, ["campaign", "report", flag, value])

    assert result.exit_code != 0
