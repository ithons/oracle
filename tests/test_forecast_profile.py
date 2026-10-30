from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from pytest import MonkeyPatch

from oracle.core.types import ForecastPhase
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.forecasting.roster import (
    AgentRosterError,
    active_agents,
    parse_agent_roster,
    parse_forecast_profile,
)
from oracle.forecasting.schemas import (
    AgentRole,
    ForecastEstimate,
    GenerationMode,
    carry_forward_forecasts,
)
from oracle.services.campaign_mandates import CampaignTerms, build_campaign_proposal
from oracle.services.campaign_supervisor import maximum_forecast_envelope
from oracle.services.preflight import (
    ForecastPreflightService,
    expected_cost_per_forecast_microdollars,
    forecast_authorization_fingerprint,
    forecast_gemini_call_ceiling,
    forecast_gemini_call_floor,
)
from oracle.trading.schemas import (
    CampaignMandate,
    ForecastPolicy,
    StrategyId,
    StrategyRules,
    hash_model,
)
from tests.test_campaign_mandates import _campaign_settings
from tests.test_campaign_universe import _mandate
from tests.test_preflight import FakeMarketMetadataClient, _market_payload, _ready_settings

_NOW = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
_LEAN = ForecastProfile.preset(ForecastStagePreset.LEAN)


@pytest.mark.parametrize(
    ("profile", "floor", "ceiling"),
    [
        # Research 2 + per agent blind, critique, revision, market-aware; 3 re-askable outputs.
        (ForecastProfile(agent_count=6, triage=False), 26, 44),
        # Triage adds one call and one re-ask.
        (ForecastProfile(agent_count=6), 27, 46),
        (ForecastProfile(), 2 + 1 + 4 * 3, 2 + 2 + 7 * 3),
        # Lean: blind and its re-ask only.
        (_LEAN, 2 + 1 + 1 * 3, 2 + 2 + 2 * 3),
        (ForecastProfile(agent_count=1, debate=False, triage=False), 2 + 2, 2 + 4),
    ],
)
def test_profile_ceilings_count_every_call_and_re_ask(
    profile: ForecastProfile, floor: int, ceiling: int
) -> None:
    assert forecast_gemini_call_floor(profile) == floor
    assert forecast_gemini_call_ceiling(profile) == ceiling


def test_legacy_integer_ceilings_keep_the_full_untriaged_pipeline() -> None:
    assert forecast_gemini_call_ceiling(6) == 44
    assert forecast_gemini_call_floor(6) == 26
    assert forecast_gemini_call_ceiling(0) == 0


def test_expected_cost_scales_the_measured_run_by_calls() -> None:
    # 273k input and 68k output tokens over 26 calls at $1.50 and $7.50 per million.
    assert expected_cost_per_forecast_microdollars(
        ForecastProfile(agent_count=6, triage=False)
    ) == (919_500)
    assert expected_cost_per_forecast_microdollars(ForecastProfile()) == 530_475
    assert expected_cost_per_forecast_microdollars(_LEAN) == 212_190


def test_envelope_math_follows_the_profile(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    full = maximum_forecast_envelope(settings)
    lean = maximum_forecast_envelope(settings, _LEAN)
    six = maximum_forecast_envelope(settings, ForecastProfile(agent_count=6, triage=False))

    assert (full.gemini_calls, lean.gemini_calls, six.gemini_calls) == (25, 10, 44)
    for envelope in (full, lean, six):
        assert envelope.provider_attempts == envelope.gemini_calls * 3
        assert envelope.input_tokens == envelope.gemini_calls * 200_000
        assert envelope.output_tokens == envelope.gemini_calls * 32_768
    # $1.50/M x 200k + $7.50/M x 32,768 = $0.54576 per call.
    assert lean.cost_microdollars == 10 * 545_760
    assert full.cost_microdollars == 25 * 545_760
    with pytest.raises(AgentRosterError, match="roster has 6"):
        maximum_forecast_envelope(settings, ForecastProfile(agent_count=7))


def test_roster_file_profile_and_its_legacy_absence(tmp_path: Path) -> None:
    shipped = Path("config/agents.toml").read_bytes()
    profile = parse_forecast_profile(shipped, source=Path("config/agents.toml"))
    agents = active_agents(parse_agent_roster(shipped, source=Path("agents.toml")), profile)

    assert profile == ForecastProfile(agent_count=3, debate=True, market_aware_revision=True)
    assert [agent.agent_id for agent in agents] == ["base_rate", "rules_analyst", "integrator"]

    legacy = tmp_path / "agents.toml"
    legacy.write_text(
        "\n".join(
            f'[[agents]]\nid = "{name}"\nname = "{name}"\nrole = "{name}"\n'
            for name in ("base_rate", "skeptic")
        ),
        encoding="utf-8",
    )
    assert parse_forecast_profile(legacy.read_bytes(), source=legacy) == ForecastProfile(
        agent_count=2, triage=False
    )


def test_proposal_binds_the_profile_into_report_envelope_and_mandate(tmp_path: Path) -> None:
    settings = _campaign_settings(tmp_path)
    lean_terms = CampaignTerms(
        strategies=(StrategyId.BLIND_AGGREGATE, StrategyId.FAVORITE_BASELINE),
        forecast_policy=ForecastPolicy(profile=_LEAN),
    )

    default = build_campaign_proposal(settings, CampaignTerms(), now=_NOW)
    lean = build_campaign_proposal(settings, lean_terms, now=_NOW)

    assert default.policy.profile == ForecastProfile()
    assert lean.envelope.gemini_calls == 10
    assert lean.ceiling_microdollars == lean.envelope.cost_microdollars * 140
    assert lean.expected_gross_microdollars == 212_190 * 140
    assert "Forecasting: 3 agents, lean, triage" in lean.report
    assert "10 Gemini calls" in lean.report
    assert default.approval_token != lean.approval_token


def test_a_profile_without_market_aware_refuses_the_price_aware_strategy(tmp_path: Path) -> None:
    terms = CampaignTerms(forecast_policy=ForecastPolicy(profile=_LEAN))

    with pytest.raises(ValueError, match="price-aware strategy needs the market-aware"):
        build_campaign_proposal(_campaign_settings(tmp_path), terms, now=_NOW)


def test_legacy_mandate_payloads_keep_their_hash_after_new_fields() -> None:
    legacy = _mandate(max_daily_forecasts=1, max_forecasts=1)
    banded = legacy.model_copy(update={"strategy_rules": StrategyRules(), "mandate_hash": "0" * 64})
    sealed = CampaignMandate.model_validate(
        {**banded.model_dump(), "mandate_hash": hash_model(banded, "mandate_hash")}
    )
    # What a store written before these fields holds: no policy, rules without the new keys.
    stored = sealed.model_dump(mode="json")
    del stored["forecast_policy"]
    for key in StrategyRules.HASH_OMITTED_WHEN_NONE:
        del stored["strategy_rules"][key]

    reloaded = CampaignMandate.model_validate(stored)

    assert reloaded.mandate_hash == sealed.mandate_hash
    assert reloaded.strategy_rules is not None
    assert reloaded.strategy_rules.max_entry_spread_units is None
    assert reloaded.forecast_policy is None
    current = legacy.model_copy(
        update={
            "strategy_rules": StrategyRules.current(),
            "forecast_policy": ForecastPolicy(),
            "mandate_hash": "0" * 64,
        }
    )
    assert hash_model(current, "mandate_hash") != sealed.mandate_hash


def test_carried_forward_stages_are_deterministic_copies() -> None:
    blind = ForecastEstimate(
        forecast_id="forecast_blind",
        agent_id="base_rate",
        role=AgentRole.BASE_RATE,
        phase=ForecastPhase.BLIND,
        probability=0.4,
        interval_lower=0.3,
        interval_upper=0.5,
        confidence=0.5,
        reasoning_summary="Blind estimate.",
        generation_mode=GenerationMode.LLM,
        llm_call_sequence=3,
    )

    (revision,) = carry_forward_forecasts((blind,), ForecastPhase.BLIND_REVISION)

    assert revision.phase is ForecastPhase.BLIND_REVISION
    assert revision.probability == 0.4
    assert revision.generation_mode is GenerationMode.DETERMINISTIC
    assert revision.llm_call_sequence is None
    assert revision.forecast_id != blind.forecast_id
    assert "skips the blind_revision stage" in revision.reasoning_summary


async def test_preflight_authorizes_the_requested_profile(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    service = ForecastPreflightService(
        settings, market_client=FakeMarketMetadataClient(_market_payload())
    )

    default = await service.inspect("KXABC-26DEC31-T1")
    lean = await service.inspect("KXABC-26DEC31-T1", profile=_LEAN)

    assert default.ready and lean.ready
    assert (default.agent_count, default.gemini_call_ceiling) == (3, 25)
    assert (lean.agent_count, lean.gemini_call_ceiling) == (3, 10)
    assert lean.forecast_profile == _LEAN
    assert lean.authorization_fingerprint == forecast_authorization_fingerprint(lean)
    assert lean.authorization_fingerprint != default.authorization_fingerprint
    assert lean.config_fingerprint != default.config_fingerprint


async def test_legacy_preflights_serialize_without_a_profile(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    settings = _ready_settings(tmp_path, monkeypatch)
    service = ForecastPreflightService(
        settings, market_client=FakeMarketMetadataClient(_market_payload())
    )
    preflight = await service.inspect("KXABC-26DEC31-T1")
    blocked = preflight.model_copy(
        update={"forecast_profile": None, "ready": False, "authorization_fingerprint": None}
    )

    assert "forecast_profile" not in blocked.model_dump(mode="json")
    assert blocked.profile == ForecastProfile(agent_count=3, triage=False)
