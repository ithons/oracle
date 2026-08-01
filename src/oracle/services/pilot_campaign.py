from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, Settings
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.orchestration.workflow import RunExecutionMode
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.manifest import build_run_config_snapshot
from oracle.persistence.rate_cards import ProviderRateCardRepository
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.providers.rate_cards import (
    GEMINI_36_FLASH_STANDARD_INPUT_MICRODOLLARS_PER_MILLION,
    GEMINI_36_FLASH_STANDARD_OUTPUT_MICRODOLLARS_PER_MILLION,
    ProviderRate,
    ProviderRateUnit,
    build_rate_card,
)
from oracle.runtime_inputs import capture_runtime_inputs
from oracle.services.campaign_supervisor import maximum_forecast_envelope
from oracle.services.readiness import ReadinessService
from oracle.trading.schemas import (
    AccountEnvironment,
    CampaignMandate,
    ForecastMode,
    OperatingModes,
    ProviderLimits,
    StrategyId,
    TradingMode,
    UniverseRules,
    hash_model,
)

PILOT_DURATION = timedelta(hours=24)
PILOT_MAX_FORECASTS = 2
GEMINI_PRICING_URL = (
    "https://cloud.google.com/gemini-enterprise-agent-platform/generative-ai/pricing"
)
FIRECRAWL_PROMOTIONAL_SOURCE = "https://www.firecrawl.dev/pricing"


@dataclass(frozen=True, slots=True)
class PilotProposal:
    config_hash: str
    approval_token: str
    max_gemini_cost_microdollars: int
    max_firecrawl_credits: int
    report: str


def build_pilot_proposal(settings: Settings) -> PilotProposal:
    runtime_inputs = capture_runtime_inputs(settings, bind_vertex_credentials=True)
    config_hash = sha256_json(
        build_run_config_snapshot(
            settings,
            execution_mode=RunExecutionMode.LIVE,
            runtime_inputs=runtime_inputs,
        )
    )
    envelope = maximum_forecast_envelope(settings)
    payload: JsonValue = {
        "kind": "oracle.paper-pilot.v1",
        "duration_seconds": int(PILOT_DURATION.total_seconds()),
        "max_forecasts": PILOT_MAX_FORECASTS,
        "bankroll_microdollars_per_strategy": 1_000_000_000,
        "strategies": [
            StrategyId.BLIND_AGGREGATE.value,
            StrategyId.PRICE_AWARE_AGGREGATE.value,
        ],
        "config_hash": config_hash,
        "per_forecast_envelope": list(envelope.as_tuple()),
        "firecrawl_monetary_cost_microdollars": 0,
    }
    approval_token = sha256_json(payload)
    maximum_cost = envelope.cost_microdollars * PILOT_MAX_FORECASTS
    firecrawl_credits = envelope.firecrawl_credits * PILOT_MAX_FORECASTS
    return PilotProposal(
        config_hash=config_hash,
        approval_token=approval_token,
        max_gemini_cost_microdollars=maximum_cost,
        max_firecrawl_credits=firecrawl_credits,
        report=_report(
            config_hash=config_hash,
            approval_token=approval_token,
            envelope=envelope,
            maximum_cost=maximum_cost,
            firecrawl_credits=firecrawl_credits,
        ),
    )


def start_pilot(
    *,
    settings: Settings,
    session_factory: sessionmaker[Session],
    approval_token: str,
    now: datetime,
) -> CampaignMandate:
    proposal = build_pilot_proposal(settings)
    if approval_token != proposal.approval_token:
        raise ValueError("pilot approval token does not match the current operator report")
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("pilot start time must be timezone-aware")
    blockers = ReadinessService(settings).paid_forecast_blockers()
    if blockers:
        raise ValueError(f"pilot readiness is blocked: {'; '.join(blockers)}")
    envelope = maximum_forecast_envelope(settings)
    model_card = build_rate_card(
        id=f"vertex-{GEMINI_MODEL}-standard-{now.strftime('%Y%m%dT%H%M%SZ')}",
        provider="vertex",
        service=f"{GEMINI_MODEL}-standard",
        effective_at=now,
        captured_at=now,
        source_url=GEMINI_PRICING_URL,
        rates=(
            ProviderRate(
                unit=ProviderRateUnit.INPUT_TOKEN,
                microdollars_per_million_units=(
                    GEMINI_36_FLASH_STANDARD_INPUT_MICRODOLLARS_PER_MILLION
                ),
            ),
            ProviderRate(
                unit=ProviderRateUnit.OUTPUT_TOKEN,
                microdollars_per_million_units=(
                    GEMINI_36_FLASH_STANDARD_OUTPUT_MICRODOLLARS_PER_MILLION
                ),
            ),
        ),
    )
    firecrawl_card = build_rate_card(
        id=f"firecrawl-promotional-{now.strftime('%Y%m%dT%H%M%SZ')}",
        provider="firecrawl",
        service="promotional-credits",
        effective_at=now,
        captured_at=now,
        source_url=FIRECRAWL_PROMOTIONAL_SOURCE,
        rates=(
            ProviderRate(
                unit=ProviderRateUnit.CREDIT,
                microdollars_per_million_units=0,
            ),
        ),
    )
    rate_card_hash = sha256_json(
        {"model": model_card.rate_card_hash, "firecrawl": firecrawl_card.rate_card_hash}
    )
    limits = _provider_limits(envelope)
    draft = CampaignMandate.model_construct(
        id=f"paper-pilot-{now.strftime('%Y%m%dT%H%M%SZ')}",
        version=1,
        created_at=now,
        starts_at=now,
        expires_at=now + PILOT_DURATION,
        bankroll_microdollars=1_000_000_000,
        strategies=(StrategyId.BLIND_AGGREGATE, StrategyId.PRICE_AWARE_AGGREGATE),
        provider_limits=limits,
        universe_rules=UniverseRules(max_daily_forecasts=PILOT_MAX_FORECASTS),
        forecast_config_hash=proposal.config_hash,
        rate_card_hash=rate_card_hash,
        mandate_hash="0" * 64,
    )
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    with session_factory.begin() as session:
        mandates = CampaignMandateRepository(session)
        if mandates.active(at=now) is not None:
            raise ValueError("another campaign mandate is already active")
        ProviderRateCardRepository(session).add(model_card)
        ProviderRateCardRepository(session).add(firecrawl_card)
        mandates.save(mandate)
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


def end_pilot(*, session_factory: sessionmaker[Session]) -> None:
    with session_factory.begin() as session:
        repository = TradingRuntimeRepository(session)
        runtime = repository.get_or_create()
        repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.DISABLED,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=runtime.version,
        )


def _provider_limits(envelope: ProviderBudgetEnvelope) -> ProviderLimits:
    multiplier = PILOT_MAX_FORECASTS
    values = [value * multiplier for value in envelope.as_tuple()]
    return ProviderLimits(
        max_forecasts=values[0],
        max_gemini_calls=values[1],
        max_provider_attempts=values[2],
        max_firecrawl_searches=values[3],
        max_firecrawl_scrapes=values[4],
        max_firecrawl_credits=values[5],
        max_input_tokens=values[6],
        max_output_tokens=values[7],
        max_cost_microdollars=values[8],
        max_daily_forecasts=values[0],
        max_daily_gemini_calls=values[1],
        max_daily_provider_attempts=values[2],
        max_daily_firecrawl_searches=values[3],
        max_daily_firecrawl_scrapes=values[4],
        max_daily_firecrawl_credits=values[5],
        max_daily_input_tokens=values[6],
        max_daily_output_tokens=values[7],
        max_daily_cost_microdollars=values[8],
    )


def _report(
    *,
    config_hash: str,
    approval_token: str,
    envelope: ProviderBudgetEnvelope,
    maximum_cost: int,
    firecrawl_credits: int,
) -> str:
    lines = (
        "Oracle 24-hour paper pilot",
        "",
        "Purpose: validate the complete unattended workflow. Results do not count "
        "toward the eight-week promotion cohort.",
        "Funds: two isolated simulated $1,000.00 portfolios, blind aggregate and "
        "price-aware aggregate.",
        "Universe: active binary Kalshi markets closing in 2 hours through 7 days. "
        "Ambiguous, multivariate, unsupported, inactive, and unsafe-to-research "
        "contracts are excluded and recorded.",
        f"Schedule: scan production public data at startup and every 15 minutes; at most "
        f"{PILOT_MAX_FORECASTS} forecasts total; no catch-up work after downtime.",
        f"Research: Firecrawl only, at most {envelope.firecrawl_searches} searches, "
        f"{envelope.firecrawl_scrapes} scrapes, and {envelope.firecrawl_credits} credits "
        "per forecast. Promotional monetary cost is $0.00; usage is still recorded.",
        f"Forecasting: {GEMINI_MODEL} with high thinking, at most "
        f"{envelope.gemini_calls} logical calls and {envelope.provider_attempts} HTTP "
        "attempts per forecast. Inputs are capped at 200,000 UTF-8 bytes per call and "
        "outputs at 8,192 tokens.",
        "Maximum pilot provider envelope: "
        f"{envelope.gemini_calls * PILOT_MAX_FORECASTS} Gemini calls, "
        f"{envelope.provider_attempts * PILOT_MAX_FORECASTS} HTTP attempts, "
        f"{firecrawl_credits} Firecrawl credits, and "
        f"${maximum_cost / 1_000_000:.6f} Gemini cost. This is a worst-case reservation, "
        "not expected spend.",
        "Trading: simulated BUY YES or BUY NO only, real opposing book depth, marketable "
        "limit IOC, two-second dispatch delay, partial fills, immediate remainder "
        "cancellation, and hold to settlement. No demo or production account orders.",
        "Risk per portfolio: 5% per market, 10% per event, 20% per category, 50% total "
        "open exposure, and a durable halt at 10% drawdown. No leverage, shorts, maker "
        "orders, GTC orders, manual tickets, or early exits.",
        "Accounting: exact fixed-point values, append-only balanced ledger, isolated "
        "bankrolls, fees, fills, positions, valuations, settlement versions, provider "
        "usage, and alerts.",
        f"Configuration fingerprint: {config_hash}",
        f"Approval token: {approval_token}",
    )
    return "\n".join(lines) + "\n"
