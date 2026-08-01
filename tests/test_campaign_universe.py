from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    ForecastJobRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
    UniverseDecisionRow,
    UniverseObservationRow,
    UniverseScanRow,
)
from oracle.persistence.session import create_schema, create_session_factory
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.universe import UniverseEngine, next_scan_time
from oracle.trading.schemas import (
    CampaignMandate,
    ProviderLimits,
    StrategyId,
    hash_model,
)

_NOW = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)
_FORECAST_BUDGET = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100_000, 20_000, 500_000)


class FakeUniverseClient:
    def __init__(self, payloads: tuple[dict[str, JsonValue], ...]) -> None:
        self.payloads = payloads
        self.calls: list[dict[str, object]] = []

    async def iter_markets(self, **kwargs: object):  # type: ignore[no-untyped-def]
        self.calls.append(kwargs)
        for payload in self.payloads:
            yield payload


def test_campaign_budget_reservation_is_daily_bounded_and_releases_unused_capacity() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=3)
    with Session(engine) as session, session.begin():
        CampaignMandateRepository(session).save(mandate)
        repository = CampaignProviderBudgetRepository(session)
        first = repository.reserve_forecast(
            reservation_id="reservation-1",
            mandate=mandate,
            job_id="job-1",
            envelope=_FORECAST_BUDGET,
            now=_NOW,
        )
        repeated = repository.reserve_forecast(
            reservation_id="reservation-1",
            mandate=mandate,
            job_id="job-1",
            envelope=_FORECAST_BUDGET,
            now=_NOW,
        )
        repository.reserve_forecast(
            reservation_id="reservation-2",
            mandate=mandate,
            job_id="job-2",
            envelope=_FORECAST_BUDGET,
            now=_NOW,
        )
        assert repeated == first
        with pytest.raises(CampaignBudgetExceededError, match="UTC day forecast_count"):
            repository.reserve_forecast(
                reservation_id="reservation-3",
                mandate=mandate,
                job_id="job-3",
                envelope=_FORECAST_BUDGET,
                now=_NOW,
            )
        repository.finalize(
            first,
            consumed=ProviderBudgetEnvelope(0, 0, 0, 0, 0, 0, 0, 0, 0),
            now=_NOW + timedelta(minutes=1),
        )
        third = repository.reserve_forecast(
            reservation_id="reservation-3",
            mandate=mandate,
            job_id="job-3",
            envelope=_FORECAST_BUDGET,
            now=_NOW,
        )
        assert third.job_id == "job-3"


async def test_universe_engine_persists_funnel_and_schedules_diverse_candidates() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=10)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    client = FakeUniverseClient(
        (
            _market("KX-ECON", category="Economics", volume=200),
            _market("KX-WEATHER", category="Weather", volume=100),
            _market("KX-MVE", category="Economics", volume=500, mve=True),
            cast(dict[str, JsonValue], {"ticker": "BROKEN"}),
        )
    )
    engine_service = UniverseEngine(
        session_factory=factory,
        market_client=client,
        per_forecast_budget=_FORECAST_BUDGET,
    )

    result = await engine_service.scan(mandate, now=_NOW)

    assert result.observed_count == 4
    assert result.eligible_count == 2
    assert len(result.scheduled_job_ids) == 2
    call = client.calls[0]
    assert call["mve_filter"] == "exclude"
    assert "status" not in call
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(UniverseObservationRow)) == 4
        assert session.scalar(select(func.count()).select_from(UniverseDecisionRow)) == 3
        assert session.scalar(select(func.count()).select_from(ForecastJobRow)) == 2


async def test_universe_engine_does_not_schedule_after_cancellation() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=10)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    engine_service = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((_market("KX-ECON", category="Economics", volume=200),)),
        per_forecast_budget=_FORECAST_BUDGET,
    )

    result = await engine_service.scan(mandate, now=_NOW, is_cancelled=lambda: True)

    assert result.scheduled_job_ids == ()
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(ForecastJobRow)) == 0
        assert session.scalar(select(UniverseScanRow.status)) == "cancelled"


def test_next_scan_never_catches_up_missed_intervals() -> None:
    assert next_scan_time(_NOW) == _NOW + timedelta(minutes=15)
    assert next_scan_time(_NOW + timedelta(hours=7)) == _NOW + timedelta(
        hours=7,
        minutes=15,
    )


async def test_repeated_scan_does_not_reserve_or_schedule_same_contract_twice() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=2)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    service = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            (_market("KX-REPEAT", category="Economics", volume=200),)
        ),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    )

    first = await service.scan(mandate, now=_NOW)
    second = await service.scan(mandate, now=_NOW + timedelta(minutes=15))

    assert len(first.scheduled_job_ids) == 1
    assert second.scheduled_job_ids == ()
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(ForecastJobRow)) == 1
        assert (
            session.scalar(select(func.count()).select_from(ProviderBudgetReservationRow)) == 1
        )

    CampaignUsageFinalizer(factory).finalize(
        job_id=first.scheduled_job_ids[0],
        run_id=None,
        now=_NOW + timedelta(minutes=16),
    )
    with factory() as session:
        finalization = session.scalar(select(ProviderBudgetFinalizationRow))
        assert finalization is not None
        assert finalization.forecast_count == 1
        assert finalization.gemini_calls == 0


def _mandate(*, max_daily_forecasts: int, max_forecasts: int) -> CampaignMandate:
    multiplier = max_forecasts
    daily = max_daily_forecasts
    limits = ProviderLimits(
        max_forecasts=max_forecasts,
        max_gemini_calls=26 * multiplier,
        max_provider_attempts=78 * multiplier,
        max_firecrawl_searches=4 * multiplier,
        max_firecrawl_scrapes=6 * multiplier,
        max_firecrawl_credits=14 * multiplier,
        max_input_tokens=100_000 * multiplier,
        max_output_tokens=20_000 * multiplier,
        max_cost_microdollars=500_000 * multiplier,
        max_daily_forecasts=daily,
        max_daily_gemini_calls=26 * daily,
        max_daily_provider_attempts=78 * daily,
        max_daily_firecrawl_searches=4 * daily,
        max_daily_firecrawl_scrapes=6 * daily,
        max_daily_firecrawl_credits=14 * daily,
        max_daily_input_tokens=100_000 * daily,
        max_daily_output_tokens=20_000 * daily,
        max_daily_cost_microdollars=500_000 * daily,
    )
    draft = CampaignMandate.model_construct(
        id="campaign-1",
        version=1,
        created_at=_NOW - timedelta(days=1),
        starts_at=_NOW - timedelta(hours=1),
        expires_at=_NOW + timedelta(weeks=8),
        bankroll_microdollars=1_000_000_000,
        strategies=(StrategyId.BLIND_AGGREGATE, StrategyId.PRICE_AWARE_AGGREGATE),
        provider_limits=limits,
        forecast_config_hash="a" * 64,
        rate_card_hash="b" * 64,
        mandate_hash="0" * 64,
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def _market(
    ticker: str,
    *,
    category: str,
    volume: int,
    mve: bool = False,
) -> dict[str, JsonValue]:
    return {
        "ticker": ticker,
        "event_ticker": f"EVENT-{ticker}",
        "title": f"Will {ticker} happen?",
        "category": category,
        "status": "open",
        "close_time": (_NOW + timedelta(days=2)).isoformat(),
        "rules_primary": "Resolves Yes if the named event happens.",
        "rules_secondary": "The official publication controls resolution.",
        "settlement_sources": "Official publication",
        "price_level_structure": "binary",
        "notional_value_dollars": "1.0000",
        "mve_collection_ticker": "MVE-1" if mve else None,
        "yes_bid_dollars": "0.4000",
        "yes_ask_dollars": "0.4500",
        "volume_fp": str(volume),
    }
