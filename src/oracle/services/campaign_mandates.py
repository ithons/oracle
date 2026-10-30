"""Operator-approved paper campaign mandates: report, start, end.

The approval token is a digest of every mandate parameter, the per-forecast
envelope, the rate terms, the credential-free configuration pin and the most
recent mandate. A token printed by ``report`` only starts the identical
campaign, and only once: starting it makes a new mandate the most recent one.
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, Settings
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.forecasting.profile import ForecastProfile
from oracle.forecasting.roster import parse_forecast_profile
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.manifest import (
    build_run_config_snapshot,
    current_mandate_fingerprint,
    mandate_config_fingerprint,
)
from oracle.persistence.models import CampaignMandateRow
from oracle.persistence.rate_cards import ProviderRateCardRepository
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.providers.rate_cards import (
    ProviderRate,
    ProviderRateCard,
    ProviderRateUnit,
    build_rate_card,
    gemini_flash_rate_card,
)
from oracle.runtime_assets import resolve_runtime_path
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.campaign_supervisor import (
    daily_triage_spend_ceiling_microdollars,
    maximum_forecast_envelope,
    triage_cost_ceiling_microdollars,
)
from oracle.services.preflight import (
    expected_cost_per_forecast_microdollars,
)
from oracle.services.readiness import ReadinessService
from oracle.trading.accounting import opening_balance_transaction
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    AccountEnvironment,
    CampaignMandate,
    ForecastMode,
    ForecastPolicy,
    MakerRules,
    OperatingModes,
    ProviderLimits,
    ResearchQualityFloor,
    RiskCaps,
    StrategyId,
    StrategyRules,
    TradingMode,
    UniverseRules,
    hash_model,
)

FIRECRAWL_PROMOTIONAL_SOURCE = "https://www.firecrawl.dev/pricing"
MAX_FORECASTS_PER_DAY = 96
MAX_CAMPAIGN_DAYS = 90
STRATEGY_LABELS = {
    StrategyId.BLIND_AGGREGATE: "blind aggregate",
    StrategyId.PRICE_AWARE_AGGREGATE: "price-aware aggregate",
    StrategyId.MARKET_BLEND: "market blend",
    StrategyId.FAVORITE_BASELINE: "favorite baseline",
    StrategyId.MENTIONS_MAKER: "mentions maker",
}


@dataclass(frozen=True, slots=True)
class CampaignTerms:
    forecasts_per_day: int = 10
    days: int = 14
    bankroll_per_strategy_microdollars: int = 1_000_000_000
    min_research_quality: ResearchQualityFloor = ResearchQualityFloor.PASS
    universe_rules: UniverseRules = field(default_factory=UniverseRules)
    risk_caps: RiskCaps = field(default_factory=RiskCaps)
    strategies: tuple[StrategyId, ...] = ALL_STRATEGIES
    strategy_rules: StrategyRules = field(default_factory=StrategyRules.current)
    # None takes the roster file's profile and the policy defaults at report time.
    forecast_policy: ForecastPolicy | None = None
    maker_rules: MakerRules = field(default_factory=MakerRules)

    def __post_init__(self) -> None:
        if not self.strategies or len(set(self.strategies)) != len(self.strategies):
            raise ValueError("campaign strategies must be nonempty and unique")
        if not 1 <= self.forecasts_per_day <= MAX_FORECASTS_PER_DAY:
            # One dispatch per 15-minute tick bounds a day at 96 forecasts.
            raise ValueError(f"forecasts per day must be 1 through {MAX_FORECASTS_PER_DAY}")
        if not 1 <= self.days <= MAX_CAMPAIGN_DAYS:
            raise ValueError(f"campaign days must be 1 through {MAX_CAMPAIGN_DAYS}")
        if self.bankroll_per_strategy_microdollars <= 0:
            raise ValueError("bankroll per strategy must be positive")

    @property
    def total_forecasts(self) -> int:
        return self.forecasts_per_day * self.days

    @property
    def duration(self) -> timedelta:
        return timedelta(days=self.days)

    @property
    def calls_providers(self) -> bool:
        """Whether the campaign pays for forecasts: only an LLM strategy reads one.

        The rule strategies read only books, so a favorite-only or maker-only campaign
        dispatches nothing and reserves no provider budget.
        """
        return any(strategy.uses_llm for strategy in self.strategies)

    @property
    def trades_takers(self) -> bool:
        """Whether any strategy crosses the book, so the taker entry rules bind it."""
        return any(strategy.trades_forecasts for strategy in self.strategies)

    @property
    def makes_markets(self) -> bool:
        return StrategyId.MENTIONS_MAKER in self.strategies

    def mandate_maker_rules(self) -> MakerRules | None:
        return self.maker_rules if self.makes_markets else None

    def mandate_universe_rules(self) -> UniverseRules:
        return self.universe_rules.model_copy(
            update={"max_daily_forecasts": self.forecasts_per_day}
        )

    def resolved_policy(self, settings: Settings) -> ForecastPolicy:
        policy = self.forecast_policy or ForecastPolicy(
            profile=configured_forecast_profile(settings)
        )
        if policy.max_daily_triage_calls is not None:
            return policy
        # Bound explicitly so the cap is in the mandate hash and the approval token.
        return policy.model_copy(
            update={"max_daily_triage_calls": policy.daily_triage_cap(self.forecasts_per_day)}
        )

    def as_json(self, policy: ForecastPolicy) -> dict[str, JsonValue]:
        terms: dict[str, JsonValue] = {
            "forecasts_per_day": self.forecasts_per_day,
            "days": self.days,
            "bankroll_microdollars_per_strategy": self.bankroll_per_strategy_microdollars,
            "strategies": [strategy.value for strategy in self.strategies],
            "strategy_rules": self.strategy_rules.model_dump(mode="json"),
            "min_research_quality": self.min_research_quality.value,
            "universe_rules": self.mandate_universe_rules().model_dump(mode="json"),
            "risk_caps": self.risk_caps.model_dump(mode="json"),
            "forecast_policy": policy.model_dump(mode="json"),
        }
        # Present only for maker campaigns, so every earlier campaign keeps its token.
        maker_rules = self.mandate_maker_rules()
        if maker_rules is not None:
            terms["maker_rules"] = maker_rules.model_dump(mode="json")
        return terms


PILOT_TERMS = CampaignTerms(forecasts_per_day=2, days=1)
# A campaign without forecast strategies reserves nothing and is authorized nothing.
NO_PROVIDER_ENVELOPE = ProviderBudgetEnvelope(0, 0, 0, 0, 0, 0, 0, 0, 0)


@dataclass(frozen=True, slots=True)
class CampaignProposal:
    terms: CampaignTerms
    config_pin: str
    approval_token: str
    envelope: ProviderBudgetEnvelope
    policy: ForecastPolicy
    expected_gross_microdollars: int
    expected_net_microdollars: int
    ceiling_microdollars: int
    daily_ceiling_microdollars: int
    report: str


def build_campaign_proposal(
    settings: Settings,
    terms: CampaignTerms,
    *,
    now: datetime,
    previous_mandate_id: str | None = None,
) -> CampaignProposal:
    """Price a campaign; ``previous_mandate_id`` is the latest mandate already started."""
    _require_aware(now)
    policy = terms.resolved_policy(settings)
    _require_profile_supports(terms.strategies, policy.profile)
    _require_rule_strategies_trade(terms)
    config_pin = _credential_free_pin(settings)
    envelope = (
        maximum_forecast_envelope(settings, policy.profile)
        if terms.calls_providers
        else NO_PROVIDER_ENVELOPE
    )
    model_card = gemini_flash_rate_card(model=GEMINI_MODEL, captured_at=now)
    payload: dict[str, JsonValue] = {
        "kind": "oracle.paper-campaign.v1",
        "terms": terms.as_json(policy),
        "config_pin": config_pin,
        "per_forecast_envelope": list(envelope.as_tuple()),
        "model": GEMINI_MODEL,
        "model_rates": _rate_terms(model_card),
        "firecrawl_monetary_cost_microdollars": 0,
        # Binds the token to one start: after it, the latest mandate differs.
        "previous_mandate_id": previous_mandate_id,
    }
    approval_token = sha256_json(payload)
    per_forecast = (
        expected_cost_per_forecast_microdollars(policy.profile) if terms.calls_providers else 0
    )
    expected_gross = per_forecast * terms.total_forecasts
    expected_net = _expected_net(terms, model_card, per_forecast, now=now)
    ceiling = envelope.cost_microdollars * terms.total_forecasts
    daily_ceiling = envelope.cost_microdollars * terms.forecasts_per_day
    return CampaignProposal(
        terms=terms,
        config_pin=config_pin,
        approval_token=approval_token,
        envelope=envelope,
        policy=policy,
        expected_gross_microdollars=expected_gross,
        expected_net_microdollars=expected_net,
        ceiling_microdollars=ceiling,
        daily_ceiling_microdollars=daily_ceiling,
        report=_report(
            terms=terms,
            policy=policy,
            per_forecast=per_forecast,
            envelope=envelope,
            config_pin=config_pin,
            approval_token=approval_token,
            expected_gross=expected_gross,
            expected_net=expected_net,
            ceiling=ceiling,
            daily_ceiling=daily_ceiling,
        ),
    )


def start_campaign(
    *,
    settings: Settings,
    session_factory: sessionmaker[Session],
    terms: CampaignTerms,
    approval_token: str,
    now: datetime,
) -> CampaignMandate:
    with session_factory() as session:
        previous = latest_mandate_id(session)
    proposal = build_campaign_proposal(settings, terms, now=now, previous_mandate_id=previous)
    if approval_token != proposal.approval_token:
        raise ValueError(
            "approval token does not match these campaign terms, the current build, or the "
            "latest campaign (a token starts one campaign only); run `oracle campaign report` "
            "with the same flags for a fresh token"
        )
    forecast_pin = _forecast_pin(settings, terms, proposal)
    model_card = gemini_flash_rate_card(model=GEMINI_MODEL, captured_at=now)
    firecrawl_card = _firecrawl_card(now)
    mandate = _mandate(
        terms,
        policy=proposal.policy,
        envelope=proposal.envelope,
        forecast_pin=forecast_pin,
        rate_card_hash=sha256_json(
            {"model": model_card.rate_card_hash, "firecrawl": firecrawl_card.rate_card_hash}
        ),
        now=now,
    )
    with session_factory.begin() as session:
        mandates = CampaignMandateRepository(session)
        if mandates.active(at=now) is not None:
            raise ValueError("another campaign mandate is already active")
        if latest_mandate_id(session) != previous:
            raise ValueError("another campaign started while this one was being approved")
        ProviderRateCardRepository(session).add(model_card)
        ProviderRateCardRepository(session).add(firecrawl_card)
        mandates.save(mandate)
        _fund_portfolios(session, mandate)
        runtime_repository = TradingRuntimeRepository(session)
        runtime = runtime_repository.get_or_create()
        runtime_repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.PAPER,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=runtime.version,
        )
    return mandate


def _forecast_pin(settings: Settings, terms: CampaignTerms, proposal: CampaignProposal) -> str:
    if not terms.calls_providers:
        # No forecast is ever dispatched, so the pin is never compared with a bound one.
        return proposal.config_pin
    blockers = ReadinessService(settings).paid_forecast_blockers()
    if blockers:
        raise ValueError(f"campaign readiness is blocked: {'; '.join(blockers)}")
    # Binding Vertex credentials here proves ADC works before any money is reserved.
    return current_mandate_fingerprint(settings)


def latest_mandate_id(session: Session) -> str | None:
    """The most recently created mandate, whatever its state."""
    return session.scalar(
        select(CampaignMandateRow.id)
        .order_by(CampaignMandateRow.created_at.desc(), CampaignMandateRow.id.desc())
        .limit(1)
    )


@dataclass(frozen=True, slots=True)
class CampaignEnding:
    mandate_id: str | None
    ended_at: datetime | None
    trading_disabled: bool


def end_campaign(
    *,
    session_factory: sessionmaker[Session],
    now: datetime,
    reason: str = "operator ended the campaign",
) -> CampaignEnding:
    """Stop new scans, forecasts and trades; settlement and valuation continue."""
    _require_aware(now)
    with session_factory.begin() as session:
        mandates = CampaignMandateRepository(session)
        mandate = mandates.active(at=now)
        ended_at = mandates.end(mandate.id, at=now, reason=reason) if mandate else None
        repository = TradingRuntimeRepository(session)
        runtime = repository.get_or_create()
        disabled = runtime.modes.trading_mode is TradingMode.DISABLED
        if not disabled and not runtime.emergency_stopped:
            repository.set_modes(
                OperatingModes(
                    forecast_mode=runtime.modes.forecast_mode,
                    trading_mode=TradingMode.DISABLED,
                    account_environment=AccountEnvironment.NONE,
                ),
                expected_version=runtime.version,
            )
            disabled = True
    return CampaignEnding(
        mandate_id=mandate.id if mandate is not None else None,
        ended_at=ended_at,
        trading_disabled=disabled or runtime.emergency_stopped,
    )


def _credential_free_pin(settings: Settings) -> str:
    inputs = capture_runtime_inputs(settings)
    snapshot = build_run_config_snapshot(
        settings,
        execution_mode=RunExecutionMode.LIVE,
        runtime_inputs=inputs,
    )
    return mandate_config_fingerprint(snapshot, include_credentials=False)


def _mandate(
    terms: CampaignTerms,
    *,
    policy: ForecastPolicy,
    envelope: ProviderBudgetEnvelope,
    forecast_pin: str,
    rate_card_hash: str,
    now: datetime,
) -> CampaignMandate:
    draft = CampaignMandate.model_construct(
        id=f"paper-campaign-{now.strftime('%Y%m%dT%H%M%SZ')}",
        version=1,
        created_at=now,
        starts_at=now,
        expires_at=now + terms.duration,
        bankroll_microdollars=terms.bankroll_per_strategy_microdollars,
        strategies=terms.strategies,
        strategy_rules=terms.strategy_rules,
        forecast_policy=policy,
        maker_rules=terms.mandate_maker_rules(),
        provider_limits=provider_limits(
            envelope,
            total_forecasts=terms.total_forecasts,
            daily_forecasts=terms.forecasts_per_day,
        ),
        risk_caps=terms.risk_caps,
        universe_rules=terms.mandate_universe_rules(),
        min_research_quality=terms.min_research_quality,
        forecast_config_hash=forecast_pin,
        rate_card_hash=rate_card_hash,
        mandate_hash="0" * 64,
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def provider_limits(
    envelope: ProviderBudgetEnvelope,
    *,
    total_forecasts: int,
    daily_forecasts: int,
) -> ProviderLimits:
    total = [value * total_forecasts for value in envelope.as_tuple()]
    daily = [value * daily_forecasts for value in envelope.as_tuple()]
    return ProviderLimits(
        max_forecasts=total[0],
        max_gemini_calls=total[1],
        max_provider_attempts=total[2],
        max_firecrawl_searches=total[3],
        max_firecrawl_scrapes=total[4],
        max_firecrawl_credits=total[5],
        max_input_tokens=total[6],
        max_output_tokens=total[7],
        max_cost_microdollars=total[8],
        max_daily_forecasts=daily[0],
        max_daily_gemini_calls=daily[1],
        max_daily_provider_attempts=daily[2],
        max_daily_firecrawl_searches=daily[3],
        max_daily_firecrawl_scrapes=daily[4],
        max_daily_firecrawl_credits=daily[5],
        max_daily_input_tokens=daily[6],
        max_daily_output_tokens=daily[7],
        max_daily_cost_microdollars=daily[8],
    )


def _fund_portfolios(session: Session, mandate: CampaignMandate) -> None:
    # Funding at start keeps cash equal to the ledger from the first report.
    ledger = TradingLedgerRepository(session)
    for strategy in mandate.strategies:
        portfolio_id = campaign_portfolio_id(mandate.id, strategy.value)
        if ledger.rebuild(portfolio_id).as_of_sequence:
            continue
        ledger.append(
            opening_balance_transaction(
                portfolio_id=portfolio_id,
                mandate_id=mandate.id,
                bankroll_microdollars=mandate.bankroll_microdollars,
                occurred_at=mandate.starts_at,
            )
        )


def _firecrawl_card(now: datetime) -> ProviderRateCard:
    return build_rate_card(
        id=f"firecrawl-promotional-{now.strftime('%Y%m%dT%H%M%SZ')}",
        provider="firecrawl",
        service="promotional-credits",
        effective_at=now,
        captured_at=now,
        source_url=FIRECRAWL_PROMOTIONAL_SOURCE,
        rates=(ProviderRate(unit=ProviderRateUnit.CREDIT, microdollars_per_million_units=0),),
    )


def _rate_terms(card: ProviderRateCard) -> JsonValue:
    # Rates and credit windows, not the card identity, which embeds capture time.
    return {
        "rates": [rate.model_dump(mode="json") for rate in card.rates],
        "credit_windows": [window.model_dump(mode="json") for window in card.credit_windows],
    }


def configured_forecast_profile(settings: Settings) -> ForecastProfile:
    roster_path = resolve_runtime_path(settings.forecasting.agent_registry_path)
    return parse_forecast_profile(roster_path.read_bytes(), source=roster_path)


def _require_profile_supports(strategies: tuple[StrategyId, ...], profile: ForecastProfile) -> None:
    # Without the market-aware stage its aggregate is the blind one carried forward, so a
    # price-aware portfolio would silently duplicate the blind portfolio.
    if StrategyId.PRICE_AWARE_AGGREGATE in strategies and not profile.market_aware_revision:
        raise ValueError(
            "the price-aware strategy needs the market-aware revision stage; drop "
            "--strategy price_aware_aggregate or use --forecast-stages full"
        )


def _require_rule_strategies_trade(terms: CampaignTerms) -> None:
    # With no forecast to trade, the baseline buys only its own scan candidates.
    if (
        not terms.calls_providers
        and StrategyId.FAVORITE_BASELINE in terms.strategies
        and terms.strategy_rules.favorite_markets_per_day is None
    ):
        raise ValueError(
            "a favorite baseline without an LLM strategy buys only scan candidates; "
            "set favorite_markets_per_day or add a forecast strategy"
        )


def _expected_net(
    terms: CampaignTerms, card: ProviderRateCard, per_forecast: int, *, now: datetime
) -> int:
    per_day = per_forecast * terms.forecasts_per_day
    total = 0
    for day in range(terms.days):
        credit = card.credit_basis_points_at(now + timedelta(days=day))
        total += per_day - per_day * credit // 10_000
    return total


def _report(
    *,
    terms: CampaignTerms,
    policy: ForecastPolicy,
    per_forecast: int,
    envelope: ProviderBudgetEnvelope,
    config_pin: str,
    approval_token: str,
    expected_gross: int,
    expected_net: int,
    ceiling: int,
    daily_ceiling: int,
) -> str:
    if not terms.calls_providers:
        return _provider_free_report(
            terms=terms, config_pin=config_pin, approval_token=approval_token
        )
    rules = terms.mandate_universe_rules()
    bankroll = terms.bankroll_per_strategy_microdollars
    quality = (
        "PASS only"
        if terms.min_research_quality is ResearchQualityFloor.PASS
        else "PASS or DEGRADED (FAIL never trades)"
    )
    lines = (
        f"Oracle paper campaign: {terms.forecasts_per_day} forecasts/day for {terms.days} days",
        "",
        f"Funds: {len(terms.strategies)} isolated simulated portfolios of "
        f"${_dollars(bankroll)} each, "
        f"{', '.join(STRATEGY_LABELS[strategy] for strategy in terms.strategies)}, all "
        "trading the same forecasts. No demo or production account orders.",
        *_strategy_lines(terms),
        f"Universe: binary, non-combo Kalshi markets closing in "
        f"{_hours(rules.min_close_seconds)} to {_hours(rules.max_close_seconds)}"
        f"{_filters(rules)}. Scanned at startup and every 15 minutes.",
        f"Schedule: at most {terms.forecasts_per_day} forecasts per UTC day and "
        f"{terms.total_forecasts} in total; one dispatch at a time.",
        f"Research quality admitted to trading: {quality}.",
        f"Forecasting: {policy.profile.label()}; "
        f"{policy.exploration_share_bps / 100:g}% of daily slots chosen at random among "
        "eligible markets, the rest by expected PnL per forecast dollar.",
        *_triage_lines(terms, policy, envelope),
        _risk_line(terms.risk_caps, policy),
        "Settlement: finalized exchange results only. Settlement and valuation keep "
        "running after the campaign ends until every position settles.",
        "",
        f"Expected provider cost: ${_dollars(expected_gross)} gross at standard rates "
        f"(~${_dollars(per_forecast)} per forecast, scaled from the measured run), "
        f"~${_dollars(expected_net)} net while the 50% credit applies.",
        f"Hard ceiling: ${_dollars(ceiling)} Gemini cost "
        f"(${_dollars(daily_ceiling)} per day), {envelope.gemini_calls} calls and "
        f"{envelope.provider_attempts} HTTP attempts per forecast, "
        f"{envelope.firecrawl_credits * terms.total_forecasts} Firecrawl credits. "
        "This bounds reservations; it is not expected spend.",
        f"Per-forecast envelope: {envelope.gemini_calls} Gemini calls including one "
        "re-ask per forecast output, inputs up to "
        f"{envelope.input_tokens // max(envelope.gemini_calls, 1):,} tokens and outputs up to "
        f"{envelope.output_tokens // max(envelope.gemini_calls, 1):,} tokens per call, "
        f"${_dollars(envelope.cost_microdollars)} maximum.",
        "",
        f"Configuration pin (credentials excluded): {config_pin}",
        f"Approval token: {approval_token}",
        f"Start it with: {start_command(terms, approval_token)}",
        "The token starts this campaign once; report again for any later campaign.",
    )
    return "\n".join(lines) + "\n"


def _triage_lines(
    terms: CampaignTerms, policy: ForecastPolicy, envelope: ProviderBudgetEnvelope
) -> tuple[str, ...]:
    if not policy.profile.triage:
        return ()
    cap = policy.daily_triage_cap(terms.forecasts_per_day)
    per_reject = triage_cost_ceiling_microdollars(envelope)
    return (
        "Triage: a market the triage call rejects frees its forecast slot for another "
        f"candidate the same day and is charged only that call (at most ${_dollars(per_reject)} "
        "with its re-ask and every HTTP retry), outside the forecast ceiling below. At most "
        f"{cap} triages per UTC day, and dispatch stops for the day before rejected markets "
        f"could pass ${_dollars(daily_triage_spend_ceiling_microdollars(envelope, cap))}.",
    )


def _provider_free_report(*, terms: CampaignTerms, config_pin: str, approval_token: str) -> str:
    bankroll = terms.bankroll_per_strategy_microdollars
    caps = terms.risk_caps
    labels = ", ".join(STRATEGY_LABELS[strategy] for strategy in terms.strategies)
    portfolios = "portfolio" if len(terms.strategies) == 1 else "portfolios each"
    title = (
        "mentions maker only"
        if terms.strategies == (StrategyId.MENTIONS_MAKER,)
        else f"{labels} without forecasts"
    )
    per_market = (
        f"{caps.max_market_exposure_bps / 100:g}% per market, "
        f"{caps.max_event_exposure_bps / 100:g}% per event, "
        if terms.trades_takers
        else ""
    )
    lines = (
        f"Oracle paper campaign: {title} for {terms.days} days",
        "",
        f"Funds: {len(terms.strategies)} isolated simulated {portfolios} of "
        f"${_dollars(bankroll)}, {labels}. No demo or production account orders.",
        *_strategy_lines(terms),
        *_scan_lines(terms),
        f"Risk: {per_market}{caps.max_category_exposure_bps / 100:g}% per category, "
        f"{caps.max_total_open_exposure_bps / 100:g}% total open exposure, and a durable halt "
        f"at {caps.max_drawdown_bps / 100:g}% drawdown.",
        "Settlement: finalized exchange results only. Settlement and valuation keep "
        "running after the campaign ends until every position settles.",
        "",
        "Provider cost: none. No forecast is dispatched, so the campaign makes no Gemini or "
        "Firecrawl call, reserves no provider budget and needs no Vertex credentials.",
        "",
        f"Configuration pin (credentials excluded): {config_pin}",
        f"Approval token: {approval_token}",
        f"Start it with: {start_command(terms, approval_token)}",
        "The token starts this campaign once; report again for any later campaign.",
    )
    return "\n".join(lines) + "\n"


def _scan_lines(terms: CampaignTerms) -> tuple[str, ...]:
    if not terms.trades_takers:
        return ()
    rules = terms.mandate_universe_rules()
    return (
        f"Universe: binary, non-combo Kalshi markets closing in "
        f"{_hours(rules.min_close_seconds)} to {_hours(rules.max_close_seconds)}"
        f"{_filters(rules)}. Scanned at startup and every 15 minutes for favorite "
        "candidates only; no market is scheduled for a forecast.",
    )


def _risk_line(caps: RiskCaps, policy: ForecastPolicy) -> str:
    def pct(bps: int) -> str:
        return f"{bps / 100:g}%"

    flagged = policy.market_cap_bps(caps, flagged=True)
    return (
        f"Risk per portfolio: {pct(caps.max_market_exposure_bps)} per market "
        f"({pct(flagged)} when triage flags a rule risk), "
        f"{pct(caps.max_event_exposure_bps)} per event, "
        f"{pct(caps.max_category_exposure_bps)} per category, "
        f"{pct(caps.max_total_open_exposure_bps)} total open exposure, and a durable halt at "
        f"{pct(caps.max_drawdown_bps)} drawdown. Hold to settlement."
    )


def _taker_rule_lines(rules: StrategyRules) -> list[str]:
    # The maker rests bids: it is exempt from the taker band, spread and recent-move rules.
    lines = [
        f"Entry band: no strategy buys a contract priced below "
        f"${_price(rules.min_entry_price_units)} or above ${_price(rules.max_entry_price_units)}.",
    ]
    if rules.max_entry_spread_units is not None:
        lines.append(
            "Spread: every taker entry needs a two-sided book with a YES spread of at most "
            f"${_price(rules.max_entry_spread_units)}, checked at decision and at fill."
        )
    if rules.recent_move_threshold_units is not None:
        lines.append(
            "Recent moves: LLM strategies never buy against a move of "
            f"${_price(rules.recent_move_threshold_units)} or more over the last 1, 3 or 6 "
            "hours that began after the forecast."
        )
    return lines


def _strategy_lines(terms: CampaignTerms) -> tuple[str, ...]:
    rules = terms.strategy_rules
    lines: list[str] = []
    if terms.trades_takers:
        lines.extend(_taker_rule_lines(rules))
    if StrategyId.MARKET_BLEND in terms.strategies:
        weight = rules.blend_llm_weight
        lines.append(
            f"Market blend: {weight.numerator}/{weight.denominator} blind aggregate and "
            f"{1 - weight} market midpoint in log-odds, then the same edge gate."
        )
    if StrategyId.FAVORITE_BASELINE in terms.strategies:
        band = (
            "Favorite baseline: no LLM input; buys the one side asking "
            f"${_price(rules.favorite_min_price_units)} to "
            f"${_price(rules.favorite_max_price_units)}"
        )
        lines.append(
            f"{band} on every forecast market, sized by the same risk caps, one bet per "
            "event. Provider cost is shared, not caused by it."
            if terms.calls_providers
            else f"{band}, sized by the same risk caps. It pays no provider cost."
        )
        if rules.favorite_markets_per_day is not None:
            lines.append(
                f"Favorite candidates: it also buys up to {rules.favorite_markets_per_day} "
                "eligible markets a UTC day straight from each scan, one per event, under the "
                "same spread cap and risk caps. They use no forecast slot and cost nothing in "
                "provider calls."
            )
    maker = terms.mandate_maker_rules()
    if maker is not None:
        lines.append(
            "Mentions maker: no LLM input; rests NO bids on mention markets at least "
            f"${_price(maker.min_edge_units)} better than mid less "
            f"${_price(maker.fair_shrink_units)}, at most one tick inside the spread, "
            f"{maker.max_event_exposure_bps / 100:g}% of bankroll per event, polled every "
            f"{maker.poll_interval_seconds}s; every quote is cancelled "
            f"{maker.cancel_lead_minutes} minutes before the event starts. Paper fills come "
            "only from prints strictly through the quote (an upper bound). It halts when the "
            f"fill-conditional YES rate reaches the average fill price less "
            f"${_price(maker.kill_margin_units)} after {maker.kill_min_contracts} contracts "
            f"across {maker.kill_min_events} events."
        )
    return tuple(lines)


def _price(units: int) -> str:
    return format((Decimal(units) / 10_000).normalize(), "f")


def start_command(terms: CampaignTerms, approval_token: str) -> str:
    """The exact CLI invocation whose flags rebuild these terms."""
    if terms == PILOT_TERMS:
        return f"oracle campaign start-pilot --approve {approval_token}"
    defaults = CampaignTerms()
    rules = terms.universe_rules
    default_rules = defaults.universe_rules
    flags: list[str] = []
    for flag, value, default in (
        ("--forecasts-per-day", terms.forecasts_per_day, defaults.forecasts_per_day),
        ("--days", terms.days, defaults.days),
        (
            "--bankroll-per-strategy",
            terms.bankroll_per_strategy_microdollars,
            defaults.bankroll_per_strategy_microdollars,
        ),
        (
            "--min-research-quality",
            terms.min_research_quality,
            defaults.min_research_quality,
        ),
        ("--min-close-hours", rules.min_close_seconds, default_rules.min_close_seconds),
        ("--max-close-hours", rules.max_close_seconds, default_rules.max_close_seconds),
        ("--max-events", rules.max_expanded_events, default_rules.max_expanded_events),
    ):
        if value != default:
            flags.append(f"{flag} {_flag_value(flag, value)}")
    for flag, values in (
        ("--include-category", rules.include_categories),
        ("--exclude-category", rules.exclude_categories),
        ("--include-series", rules.include_series),
        ("--exclude-series", rules.exclude_series),
    ):
        flags.extend(f"{flag} {shlex.quote(value)}" for value in values)
    flags.extend(_strategy_flags(terms, defaults))
    return " ".join(("oracle campaign start", f"--approve {approval_token}", *flags))


def _strategy_flags(terms: CampaignTerms, defaults: CampaignTerms) -> list[str]:
    flags: list[str] = []
    if terms.strategies != defaults.strategies:
        flags.extend(f"--strategy {strategy.value}" for strategy in terms.strategies)
    rules = terms.strategy_rules
    default_rules = defaults.strategy_rules
    if rules.blend_llm_weight != default_rules.blend_llm_weight:
        weight = rules.blend_llm_weight
        flags.append(f"--blend-llm-weight {weight.numerator}/{weight.denominator}")
    for flag, value, default in (
        (
            "--favorite-min-price",
            rules.favorite_min_price_units,
            default_rules.favorite_min_price_units,
        ),
        (
            "--favorite-max-price",
            rules.favorite_max_price_units,
            default_rules.favorite_max_price_units,
        ),
        ("--min-entry-price", rules.min_entry_price_units, default_rules.min_entry_price_units),
        ("--max-entry-price", rules.max_entry_price_units, default_rules.max_entry_price_units),
        ("--max-entry-spread", rules.max_entry_spread_units, default_rules.max_entry_spread_units),
        (
            "--recent-move-threshold",
            rules.recent_move_threshold_units,
            default_rules.recent_move_threshold_units,
        ),
    ):
        if value != default and value is not None:
            flags.append(f"{flag} {_price(value)}")
    favorites = rules.favorite_markets_per_day
    if favorites != default_rules.favorite_markets_per_day and favorites is not None:
        flags.append(f"--favorite-markets-per-day {favorites}")
    flags.extend(_policy_flags(terms.forecast_policy))
    return flags + _maker_flags(terms, defaults)


def _policy_flags(policy: ForecastPolicy | None) -> list[str]:
    if policy is None:
        return []
    profile = policy.profile
    preset = profile.stage_preset
    if preset is None:
        raise ValueError("a campaign profile must skip both debate and market-aware or neither")
    flags = [f"--agent-count {profile.agent_count}", f"--forecast-stages {preset.value}"]
    if not profile.triage:
        flags.append("--no-triage")
    defaults = ForecastPolicy()
    if policy.exploration_share_bps != defaults.exploration_share_bps:
        share = Fraction(policy.exploration_share_bps, 10_000)
        flags.append(
            f"--exploration-share {format(Decimal(share.numerator) / share.denominator, 'f')}"
        )
    if policy.max_daily_triage_calls is not None:
        flags.append(f"--max-daily-triage {policy.max_daily_triage_calls}")
    return flags


def _maker_flags(terms: CampaignTerms, defaults: CampaignTerms) -> list[str]:
    maker = terms.mandate_maker_rules()
    if maker is None:
        return []
    default = defaults.maker_rules
    flags = [
        f"{flag} {_price(value)}"
        for flag, value, standard in (
            ("--maker-fair-shrink", maker.fair_shrink_units, default.fair_shrink_units),
            ("--maker-min-edge", maker.min_edge_units, default.min_edge_units),
            ("--maker-kill-margin", maker.kill_margin_units, default.kill_margin_units),
        )
        if value != standard
    ]
    flags.extend(
        f"{flag} {value}"
        for flag, value, standard in (
            (
                "--maker-cancel-lead-minutes",
                maker.cancel_lead_minutes,
                default.cancel_lead_minutes,
            ),
            (
                "--maker-event-cap-bps",
                maker.max_event_exposure_bps,
                default.max_event_exposure_bps,
            ),
            (
                "--maker-kill-min-contracts",
                maker.kill_min_contracts,
                default.kill_min_contracts,
            ),
            ("--maker-kill-min-events", maker.kill_min_events, default.kill_min_events),
        )
        if value != standard
    )
    return flags


def _flag_value(flag: str, value: object) -> str:
    if flag == "--bankroll-per-strategy" and isinstance(value, int):
        return format((Decimal(value) / 1_000_000).normalize(), "f")
    if flag.endswith("-close-hours") and isinstance(value, int):
        return format(value / 3_600, ".12g")
    if isinstance(value, ResearchQualityFloor):
        return value.value
    return str(value)


def _filters(rules: UniverseRules) -> str:
    parts = [
        f"{label} {', '.join(values)}"
        for label, values in (
            ("including categories", rules.include_categories),
            ("excluding categories", rules.exclude_categories),
            ("including series", rules.include_series),
            ("excluding series", rules.exclude_series),
        )
        if values
    ]
    return "" if not parts else "; " + "; ".join(parts)


def _hours(seconds: int) -> str:
    hours = seconds / 3_600
    return f"{hours:g} hours" if hours < 48 else f"{hours / 24:g} days"


def _dollars(microdollars: int) -> str:
    return f"{microdollars / 1_000_000:,.2f}"


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("campaign timestamps must be timezone-aware")
