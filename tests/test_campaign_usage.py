from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from pytest import MonkeyPatch
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from oracle.config import GEMINI_MODEL
from oracle.core.hashing import sha256_json
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    ForecastJobRow,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
    TradingAlertRow,
)
from oracle.persistence.rate_cards import ProviderRateCardRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.providers.rate_cards import (
    GEMINI_FLASH_INTRO_CREDIT_ENDS_AT,
    ProviderRate,
    ProviderRateCard,
    ProviderRateUnit,
    build_rate_card,
    gemini_flash_list_cost_microdollars,
    gemini_flash_rate_card,
)
from oracle.services import campaign_usage
from oracle.services.campaign_usage import (
    CampaignRunCost,
    CampaignUsageFinalizer,
    _attempt_usage,
    _AttemptUsage,
    _gross_cost,
    _mandate_rate_cards,
    _MandateRateCards,
    _promotional_credit,
)
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import CampaignMandate, ProviderLimits, StrategyId, hash_model
from tests.test_campaign_universe import FakeUniverseClient, _market

_CAPTURED = datetime(2026, 7, 31, 11, 0, tzinfo=UTC)
_PER_CALL = (200_000, 32_768)


def _cards() -> _MandateRateCards:
    firecrawl = build_rate_card(
        id="firecrawl-test",
        provider="firecrawl",
        service="promotional-credits",
        effective_at=_CAPTURED,
        captured_at=_CAPTURED,
        source_url="https://www.firecrawl.dev/pricing",
        rates=(ProviderRate(unit=ProviderRateUnit.CREDIT, microdollars_per_million_units=0),),
    )
    return _MandateRateCards(
        model=gemini_flash_rate_card(model=GEMINI_MODEL, captured_at=_CAPTURED),
        firecrawl=firecrawl,
    )


def _vertex_attempt() -> ProviderAttemptRow:
    return ProviderAttemptRow(
        provider="vertex",
        provider_operation="generate_content",
        authorized_request_limit=3,
        started_at=_CAPTURED,
    )


def _vertex_receipt(
    *,
    finished_at: datetime,
    requests: tuple[int, int],
    tokens: tuple[int, int, int] | None,
) -> ProviderAttemptReceiptRow:
    receipt = ProviderAttemptReceiptRow(
        observed_request_count_min=requests[0],
        observed_request_count_max=requests[1],
        finished_at=finished_at,
    )
    if tokens is not None:
        prompt, thought, output = tokens
        receipt.gemini_prompt_tokens = prompt
        receipt.gemini_thought_tokens = thought
        receipt.gemini_output_tokens = output
        receipt.gemini_tool_tokens = 0
        receipt.gemini_total_tokens = prompt + thought + output
    return receipt


def test_exact_usage_counts_thoughts_as_billed_output() -> None:
    receipt = _vertex_receipt(
        finished_at=_CAPTURED, requests=(2, 2), tokens=(10_000, 3_000, 1_000)
    )

    usage = _attempt_usage(_vertex_attempt(), receipt, _PER_CALL)

    assert (usage.input_tokens, usage.output_tokens) == (10_000, 4_000)
    assert usage.provider_requests == 2
    assert not usage.estimated


def test_crashed_or_unparsed_calls_are_charged_the_reserved_maximum() -> None:
    crashed = _vertex_receipt(finished_at=_CAPTURED, requests=(0, 3), tokens=None)
    unanswered = _vertex_receipt(
        finished_at=_CAPTURED, requests=(1, 2), tokens=(10_000, 3_000, 1_000)
    )

    crash_usage = _attempt_usage(_vertex_attempt(), crashed, _PER_CALL)
    missing_usage = _attempt_usage(_vertex_attempt(), None, _PER_CALL)
    retry_usage = _attempt_usage(_vertex_attempt(), unanswered, _PER_CALL)

    three_caps = (3 * _PER_CALL[0], 3 * _PER_CALL[1])
    assert (crash_usage.input_tokens, crash_usage.output_tokens) == three_caps
    assert crash_usage.estimated
    assert (missing_usage.input_tokens, missing_usage.output_tokens) == three_caps
    assert missing_usage.provider_requests == 3
    assert (retry_usage.input_tokens, retry_usage.output_tokens) == (210_000, 36_768)
    assert retry_usage.estimated


def test_a_call_whose_dispatches_all_timed_out_never_costs_less_than_one_that_answered() -> None:
    all_timed_out = _vertex_receipt(finished_at=_CAPTURED, requests=(0, 3), tokens=None)
    answered_last = _vertex_receipt(
        finished_at=_CAPTURED, requests=(1, 3), tokens=(_PER_CALL[0], 0, _PER_CALL[1])
    )

    lost = _attempt_usage(_vertex_attempt(), all_timed_out, _PER_CALL)
    answered = _attempt_usage(_vertex_attempt(), answered_last, _PER_CALL)

    assert lost.input_tokens >= answered.input_tokens
    assert lost.output_tokens >= answered.output_tokens


def test_intro_credit_applies_by_finish_time_and_gross_stays_billed() -> None:
    cards = _cards()
    before = _AttemptUsage(1, 1_000_000, 100_000, 0, _CAPTURED, False)
    after = _AttemptUsage(1, 1_000_000, 100_000, 0, GEMINI_FLASH_INTRO_CREDIT_ENDS_AT, False)
    single = gemini_flash_list_cost_microdollars(input_tokens=1_000_000, output_tokens=100_000)

    assert single == 2_250_000
    assert _gross_cost((before, after), cards) == 2 * single
    assert _promotional_credit((before,), cards) == single // 2
    assert _promotional_credit((after,), cards) == 0
    assert _promotional_credit((before, after), cards) == single // 2


def test_cards_without_credit_windows_keep_their_original_hash() -> None:
    card = build_rate_card(
        id="legacy",
        provider="vertex",
        service="gemini-3.6-flash-standard",
        effective_at=_CAPTURED,
        captured_at=_CAPTURED,
        source_url="https://cloud.google.com/vertex-ai/generative-ai/pricing",
        rates=(ProviderRate(unit=ProviderRateUnit.INPUT_TOKEN, microdollars_per_million_units=1),),
    )
    legacy_payload = card.model_dump(mode="json", exclude={"rate_card_hash", "credit_windows"})

    assert card.rate_card_hash == sha256_json(legacy_payload)
    assert ProviderRateCard.model_validate(
        {**legacy_payload, "rate_card_hash": card.rate_card_hash}
    ) == card


def test_finalizer_resolves_the_mandate_bound_rate_cards() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    cards = _cards()
    binding = sha256_json(
        {"model": cards.model.rate_card_hash, "firecrawl": cards.firecrawl.rate_card_hash}
    )
    with factory.begin() as session:
        ProviderRateCardRepository(session).add(cards.model)
        ProviderRateCardRepository(session).add(cards.firecrawl)
        CampaignMandateRepository(session).save(_mandate("bound", binding))
        CampaignMandateRepository(session).save(_mandate("unbound", "f" * 64))

    with factory() as session:
        assert _mandate_rate_cards(session, "bound") == cards
        with pytest.raises(ValueError, match="no persisted rate cards"):
            _mandate_rate_cards(session, "unbound")


async def test_finalizer_prices_a_run_against_the_bound_cards() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    cards = _cards()
    binding = sha256_json(
        {"model": cards.model.rate_card_hash, "firecrawl": cards.firecrawl.rate_card_hash}
    )
    mandate = _mandate("priced", binding)
    with factory.begin() as session:
        ProviderRateCardRepository(session).add(cards.model)
        ProviderRateCardRepository(session).add(cards.firecrawl)
        CampaignMandateRepository(session).save(mandate)
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            (_market("KX-PRICED", category="Economics", volume=200),)
        ),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    ).scan(mandate, now=_CAPTURED + timedelta(minutes=1))

    cost = CampaignUsageFinalizer(factory).finalize(
        job_id=scan.scheduled_job_ids[0],
        run_id="run-without-provider-attempts",
        now=_CAPTURED + timedelta(minutes=2),
    )

    assert cost == CampaignRunCost(0, 0, 0, 0)
    retried = CampaignUsageFinalizer(factory).finalize(
        job_id=scan.scheduled_job_ids[0],
        run_id="run-without-provider-attempts",
        now=_CAPTURED + timedelta(hours=3),
    )
    assert retried == cost


async def test_budget_finalization_is_idempotent_and_keeps_the_credit() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate("credited", "f" * 64)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            (_market("KX-CREDIT", category="Economics", volume=200),)
        ),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    ).scan(mandate, now=_CAPTURED + timedelta(minutes=1))
    consumed = ProviderBudgetEnvelope(1, 3, 3, 1, 1, 3, 90, 10, 400)
    with factory.begin() as session:
        job = session.get(ForecastJobRow, scan.scheduled_job_ids[0])
        assert job is not None
        repository = CampaignProviderBudgetRepository(session)
        authority = repository.authority(job.provider_reservation_id)
        first = repository.finalize(
            authority, consumed=consumed, now=_CAPTURED, credit_microdollars=200
        )
        again = repository.finalize(
            authority, consumed=consumed, now=_CAPTURED + timedelta(days=1)
        )
        with pytest.raises(ValueError, match="different finalization"):
            repository.finalize(
                authority,
                consumed=ProviderBudgetEnvelope(1, 4, 4, 1, 1, 3, 90, 10, 400),
                now=_CAPTURED,
            )

    assert again == first
    assert first.credit_microdollars == 200
    assert CampaignUsageFinalizer(factory).finalize(
        job_id=scan.scheduled_job_ids[0], run_id="any", now=_CAPTURED
    ) == CampaignRunCost(400, 200, 200, 0)


def _mandate(mandate_id: str, rate_card_hash: str, *, forecasts: int = 1) -> CampaignMandate:
    envelope = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500)
    limits = ProviderLimits(
        max_forecasts=forecasts,
        max_gemini_calls=envelope.gemini_calls * forecasts,
        max_provider_attempts=envelope.provider_attempts * forecasts,
        max_firecrawl_searches=envelope.firecrawl_searches * forecasts,
        max_firecrawl_scrapes=envelope.firecrawl_scrapes * forecasts,
        max_firecrawl_credits=envelope.firecrawl_credits * forecasts,
        max_input_tokens=envelope.input_tokens * forecasts,
        max_output_tokens=envelope.output_tokens * forecasts,
        max_cost_microdollars=envelope.cost_microdollars * forecasts,
        max_daily_forecasts=forecasts,
        max_daily_gemini_calls=envelope.gemini_calls * forecasts,
        max_daily_provider_attempts=envelope.provider_attempts * forecasts,
        max_daily_firecrawl_searches=envelope.firecrawl_searches * forecasts,
        max_daily_firecrawl_scrapes=envelope.firecrawl_scrapes * forecasts,
        max_daily_firecrawl_credits=envelope.firecrawl_credits * forecasts,
        max_daily_input_tokens=envelope.input_tokens * forecasts,
        max_daily_output_tokens=envelope.output_tokens * forecasts,
        max_daily_cost_microdollars=envelope.cost_microdollars * forecasts,
    )
    draft = CampaignMandate.model_construct(
        id=mandate_id,
        version=1,
        created_at=_CAPTURED,
        starts_at=_CAPTURED,
        expires_at=_CAPTURED + timedelta(days=1),
        bankroll_microdollars=1_000_000_000,
        strategies=(StrategyId.BLIND_AGGREGATE,),
        provider_limits=limits,
        forecast_config_hash="a" * 64,
        rate_card_hash=rate_card_hash,
        mandate_hash="0" * 64,
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def _firecrawl(
    operation: str, credits: int
) -> tuple[ProviderAttemptRow, ProviderAttemptReceiptRow]:
    attempt = ProviderAttemptRow(
        provider="firecrawl",
        provider_operation=operation,
        authorized_request_limit=1,
        authorized_firecrawl_credit_limit=2 if operation == "search" else 1,
        started_at=_CAPTURED,
    )
    receipt = ProviderAttemptReceiptRow(
        observed_request_count_min=1,
        observed_request_count_max=1,
        firecrawl_reported_credits=credits,
        finished_at=_CAPTURED,
    )
    return attempt, receipt


async def test_usage_above_the_reservation_finalizes_alerts_and_counts_against_capacity(
    monkeypatch: MonkeyPatch,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    cards = _cards()
    binding = sha256_json(
        {"model": cards.model.rate_card_hash, "firecrawl": cards.firecrawl.rate_card_hash}
    )
    mandate = _mandate("overrun", binding, forecasts=2)
    with factory.begin() as session:
        ProviderRateCardRepository(session).add(cards.model)
        ProviderRateCardRepository(session).add(cards.firecrawl)
        CampaignMandateRepository(session).save(mandate)
    envelope = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500)
    scan = await UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((_market("KX-OVER", category="Economics", volume=9),)),
        per_forecast_budget=envelope,
    ).scan(mandate, now=_CAPTURED + timedelta(minutes=1))
    # Four 2-credit searches and five scrapes fill the 14-credit envelope; a stealth
    # retry billed one more scrape at 5 credits.
    rows = (
        *(_firecrawl("search", 2) for _ in range(4)),
        *(_firecrawl("scrape", 1) for _ in range(4)),
        _firecrawl("scrape", 5),
    )

    def overrun_attempts(
        session: Session, run_id: str
    ) -> tuple[tuple[ProviderAttemptRow, ProviderAttemptReceiptRow | None], ...]:
        del session, run_id
        return rows

    monkeypatch.setattr(campaign_usage, "_run_attempts", overrun_attempts)
    job_id = scan.scheduled_job_ids[0]

    cost = CampaignUsageFinalizer(factory).finalize(
        job_id=job_id, run_id="run-overrun", now=_CAPTURED + timedelta(minutes=5)
    )
    again = CampaignUsageFinalizer(factory).finalize(
        job_id=job_id, run_id="run-overrun", now=_CAPTURED + timedelta(hours=1)
    )

    assert cost.overrun == (("firecrawl_credits", 3),)
    assert again.overrun == cost.overrun
    with factory.begin() as session:
        job = session.get(ForecastJobRow, job_id)
        assert job is not None
        repository = CampaignProviderBudgetRepository(session)
        finalization = repository.finalization(job.provider_reservation_id)
        assert finalization is not None
        assert finalization.consumed.firecrawl_credits == 17
        alerts = tuple(session.scalars(select(TradingAlertRow)))
        assert [(alert.code, alert.severity) for alert in alerts] == [
            ("campaign_usage_overrun", "warning")
        ]
        # 17 spent plus a fresh 14 exceeds the 28-credit campaign ceiling.
        with pytest.raises(CampaignBudgetExceededError, match="firecrawl_credits"):
            repository.reserve_forecast(
                reservation_id="budget-next",
                mandate=mandate,
                job_id="job-next",
                envelope=envelope,
                now=_CAPTURED + timedelta(minutes=10),
            )
