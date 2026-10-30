from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from oracle.api.trading_routes import universe_payload
from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    FavoriteScanSignalRow,
    ForecastJobRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
    UniverseDecisionRow,
    UniverseObservationRow,
    UniverseScanRow,
)
from oracle.persistence.session import create_db_engine, create_schema, create_session_factory
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.universe import (
    FUNNEL_SAMPLE_LIMIT,
    FUNNEL_SAMPLE_PER_REASON,
    EventHorizonCache,
    UniverseEngine,
    _FunnelBuilder,
    collect_universe,
    next_scan_time,
)
from oracle.trading.paper import PaperBroker, PaperOrderRejectedError
from oracle.trading.schemas import (
    BrokerId,
    CampaignMandate,
    OrderIntent,
    OutcomeSide,
    ProviderLimits,
    StrategyId,
    UniverseRules,
    hash_model,
)
from oracle.trading.universe import (
    RankedCandidate,
    UniverseAssessment,
    UniverseReason,
    assess_market,
    build_contract_version,
    select_diverse_candidates,
    trade_cutoff,
    trading_window_closed,
)
from oracle.venue.kalshi.rest import KalshiClient, KalshiPageLimitError, parse_kalshi_market
from tests.support.kalshi_fixtures import (
    BASE_URL,
    RECORDED_AT,
    RecordedKalshi,
    load_fixture,
    recorded_market,
)

_NOW = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)
_FORECAST_BUDGET = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100_000, 20_000, 500_000)
_SOURCE: dict[str, JsonValue] = {
    "name": "Official publication",
    "url": "https://example.test/source",
}


class FakeUniverseClient:
    """Serves enriched market dicts back as Kalshi events with nested markets."""

    def __init__(self, markets: tuple[dict[str, JsonValue], ...]) -> None:
        self.events: dict[str, dict[str, JsonValue]] = {}
        for market in markets:
            ticker = str(market.get("event_ticker") or f"EVENT-{market['ticker']}")
            event = self.events.setdefault(
                ticker,
                {
                    "event_ticker": ticker,
                    "category": market.get("category"),
                    "series_ticker": market.get("series_ticker"),
                    "settlement_sources": [_SOURCE],
                    "markets": [],
                },
            )
            nested = {
                key: value
                for key, value in market.items()
                if key not in {"category", "series_ticker", "settlement_sources"}
            }
            cast(list[JsonValue], event["markets"]).append(nested)
        self.index_calls: list[dict[str, object]] = []
        self.expanded: list[tuple[str, ...]] = []

    async def iter_events(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 200,
    ) -> AsyncIterator[dict[str, JsonValue]]:
        self.index_calls.append({"status": status, "nested": with_nested_markets})
        for event in self.events.values():
            yield {key: value for key, value in event.items() if key != "markets"}

    async def get_events_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        tickers: tuple[str, ...] = (),
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        assert with_nested_markets
        self.expanded.append(tickers)
        return {"events": [self.events[ticker] for ticker in tickers]}

    def remember_event(self, event: dict[str, JsonValue]) -> dict[str, JsonValue]:
        return {key: value for key, value in event.items() if key != "markets"}

    async def series_for_event(
        self,
        event: dict[str, JsonValue],
    ) -> dict[str, JsonValue] | None:
        return None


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
    broken = cast(dict[str, JsonValue], {"ticker": "BROKEN", "event_ticker": "EVENT-BROKEN"})
    client = FakeUniverseClient(
        (
            _market("KX-ECON", category="Economics", volume=200),
            _market("KX-ECON-2", category="Economics", volume=150),
            _market("KX-WEATHER", category="Weather", volume=100),
            _market("KX-MVE", category="Economics", volume=500, mve=True),
            broken,
        )
    )
    engine_service = UniverseEngine(
        session_factory=factory,
        market_client=client,
        per_forecast_budget=_FORECAST_BUDGET,
    )

    result = await engine_service.scan(mandate, now=_NOW)

    assert result.observed_count == 5
    assert result.eligible_count == 3
    assert len(result.scheduled_job_ids) == 2
    assert client.index_calls == [{"status": "open", "nested": False}]
    with factory() as session:
        scan = session.scalar(select(UniverseScanRow))
        assert scan is not None
        assert scan.funnel is not None
        assert scan.funnel["markets"] == {
            "included": 3,
            "invalid_payload": 1,
            "multivariate": 1,
        }
        assert sorted(cast(list[str], scan.funnel["selected"])) == ["KX-ECON", "KX-WEATHER"]
        # Only scheduled candidates are persisted, not every observed market.
        assert session.scalar(select(func.count()).select_from(UniverseObservationRow)) == 2
        assert session.scalar(select(func.count()).select_from(UniverseDecisionRow)) == 2
        assert session.scalar(select(func.count()).select_from(ForecastJobRow)) == 2


async def test_markets_payload_shows_a_truthful_funnel_after_the_daily_cap() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=10)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    client = FakeUniverseClient(
        (
            _market("KX-ECON", category="Economics", volume=200),
            _market("KX-WEATHER", category="Weather", volume=100),
            _market("KX-MVE", category="Economics", volume=500, mve=True),
        )
    )
    service = UniverseEngine(
        session_factory=factory, market_client=client, per_forecast_budget=_FORECAST_BUDGET
    )

    await service.scan(mandate, now=_NOW)
    capped = await service.scan(mandate, now=_NOW + timedelta(minutes=15))

    assert capped.scheduled_job_ids == ()
    with factory() as session:
        payload = universe_payload(session, limit=50)
        assert session.scalar(select(func.count()).select_from(UniverseObservationRow)) == 1
    funnel = payload.funnel
    assert funnel is not None
    assert payload.scan_id == capped.scan_id
    assert (payload.included_count, payload.excluded_count) == (2, 1)
    assert (funnel.observed, funnel.eligible, funnel.scheduled) == (3, 2, 0)
    assert funnel.already_scheduled == 1
    assert funnel.budget_exhausted
    assert funnel.market_reasons == {"included": 2, "multivariate": 1}
    by_ticker = {entry.ticker: entry for entry in funnel.sample}
    assert by_ticker["KX-MVE"].reason_code == "multivariate"
    assert not by_ticker["KX-MVE"].included
    assert by_ticker["KX-WEATHER"].included
    assert not by_ticker["KX-WEATHER"].scheduled


def test_funnel_sample_is_bounded_per_reason_and_overall() -> None:
    builder = _FunnelBuilder()
    market = parse_kalshi_market(_enriched_recorded_market())
    for reason in (UniverseReason.MULTIVARIATE, UniverseReason.PROVISIONAL):
        assessment = UniverseAssessment(False, reason, "excluded", None)
        for _ in range(FUNNEL_SAMPLE_LIMIT):
            builder.markets[reason.value] += 1
            builder.sample_exclusion(market, assessment)

    assert len(builder.excluded_sample) == 2 * FUNNEL_SAMPLE_PER_REASON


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
        market_client=FakeUniverseClient((_market("KX-REPEAT", category="Economics", volume=200),)),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    )

    first = await service.scan(mandate, now=_NOW)
    second = await service.scan(mandate, now=_NOW + timedelta(minutes=15))

    assert len(first.scheduled_job_ids) == 1
    assert second.scheduled_job_ids == ()
    with factory() as session:
        assert session.scalar(select(func.count()).select_from(ForecastJobRow)) == 1
        assert session.scalar(select(func.count()).select_from(ProviderBudgetReservationRow)) == 1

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


async def test_candidate_limit_applies_after_already_scheduled_contracts() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=5)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    client = FakeUniverseClient(
        (
            _market("KX-TOP", category="Economics", volume=2_000),
            _market("KX-NEXT", category="Economics", volume=100),
        )
    )
    service = UniverseEngine(
        session_factory=factory,
        market_client=client,
        per_forecast_budget=_FORECAST_BUDGET,
    )

    first = await service.scan(mandate, now=_NOW)
    second = await service.scan(mandate, now=_NOW + timedelta(days=1))

    assert len(first.scheduled_job_ids) == len(second.scheduled_job_ids) == 1
    with factory() as session:
        decisions = session.scalars(select(UniverseObservationRow.ticker)).all()
    assert sorted(cast(list[str], decisions)) == ["KX-NEXT", "KX-TOP"]


async def test_a_favorite_scan_pick_keeps_its_market_and_event_out_of_scheduling() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=3, max_forecasts=3)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    markets = (
        _market("KX-PICKED", category="Economics", volume=2_000, event="EVENT-HELD"),
        _market("KX-SIBLING", category="Economics", volume=1_500, event="EVENT-HELD"),
        _market("KX-FREE", category="Economics", volume=100),
    )
    service = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(markets),
        per_forecast_budget=_FORECAST_BUDGET,
    )
    funnel = await collect_universe(
        FakeUniverseClient(markets), mandate.universe_rules, now=_NOW - timedelta(minutes=15)
    )
    picked = next(c for c in funnel.candidates if c.market.ticker == "KX-PICKED")
    with factory.begin() as session:
        repository = UniverseRepository(session)
        repository.start_scan(
            scan_id="scan_earlier",
            mandate_id=mandate.id,
            started_at=_NOW - timedelta(minutes=15),
            min_close_time=_NOW,
            max_close_time=_NOW + timedelta(days=30),
        )
        repository.save_contract(picked.contract)
        session.add(
            FavoriteScanSignalRow(
                id="signal_scan_pick",
                mandate_id=mandate.id,
                scan_id="scan_earlier",
                contract_version_id=picked.contract.id,
                ticker="KX-PICKED",
                event_ticker="EVENT-HELD",
                side="yes",
                limit_price_units=9_000,
                fee_microdollars=0,
                created_at=_NOW - timedelta(minutes=15),
                signal_hash="a" * 64,
                payload={},
            )
        )

    result = await service.scan(mandate, now=_NOW)

    with factory() as session:
        tickers = session.scalars(
            select(UniverseObservationRow.ticker).where(
                UniverseObservationRow.scan_id == result.scan_id
            )
        ).all()
    assert list(tickers) == ["KX-FREE"]


def test_live_binary_market_is_eligible_and_horizon_uses_the_game_time() -> None:
    market = parse_kalshi_market(_enriched_recorded_market())
    rules = UniverseRules()

    assert market.price_level_structure == "linear_cent"
    assert market.market_type == "binary"
    assert assess_market(market, now=RECORDED_AT, rules=rules).included
    in_play = cast(datetime, market.occurrence_datetime) - timedelta(hours=1)
    late = assess_market(market, now=in_play, rules=rules)
    assert late.reason is UniverseReason.IN_PLAY
    assert cast(datetime, market.close_time) - in_play > timedelta(days=1)


def test_game_admission_needs_the_mandate_lead_before_tip_off() -> None:
    # The recorded CLE at PHI game tips off at 23:00Z; occurrence is the expected end, 02:00Z.
    market = parse_kalshi_market(_enriched_recorded_market())
    tip_off = datetime(2026, 10, 22, 23, tzinfo=UTC)
    rules = UniverseRules()

    assert trade_cutoff(market) == tip_off
    assert assess_market(market, now=tip_off - timedelta(hours=2), rules=rules).included
    near = assess_market(market, now=tip_off - timedelta(hours=1), rules=rules)
    assert near.reason is UniverseReason.CLOSE_HORIZON
    assert assess_market(market, now=tip_off, rules=rules).reason is UniverseReason.IN_PLAY


def test_backstop_free_market_keeps_its_close_as_the_cutoff() -> None:
    # KXHIGHNY shape: trading closes before the observation the market settles on.
    payload = {
        **_enriched_recorded_market(),
        "close_time": "2026-10-23T05:00:00Z",
        "occurrence_datetime": "2026-10-23T14:00:00Z",
        "expected_expiration_time": "2026-10-23T19:00:00Z",
    }
    market = parse_kalshi_market(payload)

    assert trade_cutoff(market) == datetime(2026, 10, 23, 5, tzinfo=UTC)
    assert not trading_window_closed(
        cutoff=trade_cutoff(market),
        close_time=market.close_time,
        now=datetime(2026, 10, 23, 3, tzinfo=UTC),
        lead=timedelta(hours=1),
    )


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"market_type": "scalar"}, UniverseReason.UNSUPPORTED_PAYOUT),
        ({"notional_value_dollars": "100.0000"}, UniverseReason.UNSUPPORTED_PAYOUT),
        ({"category": None}, UniverseReason.MISSING_CATEGORY),
        ({"settlement_sources": None}, UniverseReason.MISSING_SETTLEMENT_SOURCE),
        ({"series_ticker": "KXMVESPORTSMULTIGAMEEXTENDED"}, UniverseReason.EXCLUDED_SERIES),
    ],
)
def test_live_market_exclusion_reasons(
    change: dict[str, JsonValue],
    reason: UniverseReason,
) -> None:
    market = parse_kalshi_market({**_enriched_recorded_market(), **change})

    assert assess_market(market, now=RECORDED_AT, rules=UniverseRules()).reason is reason


def test_universe_rules_filter_categories_and_series_case_insensitively() -> None:
    market = parse_kalshi_market(_enriched_recorded_market())

    sports_excluded = UniverseRules(exclude_categories=("sports",))
    only_economics = UniverseRules(include_categories=("Economics",))
    series_excluded = UniverseRules(exclude_series=("kxnbagame",))

    for rules in (sports_excluded, only_economics):
        result = assess_market(market, now=RECORDED_AT, rules=rules)
        assert result.reason is UniverseReason.EXCLUDED_CATEGORY
    excluded = assess_market(market, now=RECORDED_AT, rules=series_excluded)
    assert excluded.reason is UniverseReason.EXCLUDED_SERIES
    with pytest.raises(ValueError, match="both included and excluded"):
        UniverseRules(include_categories=("Sports",), exclude_categories=("sports",))


def test_event_horizon_cache_stays_bounded_across_a_long_campaign() -> None:
    cache = EventHorizonCache(ttl=timedelta(hours=6), max_entries=2)
    cache.record("KXA", None, now=_NOW)
    cache.record("KXB", None, now=_NOW)
    later = _NOW + timedelta(hours=7)
    cache.record("KXC", None, now=later)
    assert cache.size == 1
    cache.record("KXD", None, now=later)
    cache.record("KXE", None, now=later)

    assert cache.size == 2
    assert cache.lookup("KXC", now=later) == (False, None)
    assert cache.lookup("KXE", now=later) == (True, None)
    assert cache.lookup("KXE", now=later + timedelta(hours=7)) == (False, None)
    assert cache.size == 1


async def test_recorded_events_yield_live_candidates_and_skip_known_far_events() -> None:
    recorded = RecordedKalshi()
    client = KalshiClient(BASE_URL, transport=recorded.transport)
    cache = EventHorizonCache()

    funnel = await collect_universe(client, UniverseRules(), now=RECORDED_AT, horizon_cache=cache)

    assert {candidate.market.ticker for candidate in funnel.candidates} == {
        "KXNBAGAME-26OCT22CLEPHI-CLE",
        "KXNBAGAME-26OCT22CLEPHI-PHI",
        "KXNBAGAME-26OCT22DENOKC-DEN",
        "KXNBAGAME-26OCT22DENOKC-OKC",
    }
    assert funnel.event_counts["expanded"] == 2
    assert funnel.expansion_requests == 1
    candidate = funnel.candidates[0].market
    assert candidate.category == "Sports"
    assert candidate.series_ticker == "KXNBAGAME"
    assert candidate.settlement_sources

    short = UniverseRules(min_close_seconds=3_600, max_close_seconds=7_200)
    first = await collect_universe(client, short, now=RECORDED_AT, horizon_cache=cache)
    again = await collect_universe(client, short, now=RECORDED_AT, horizon_cache=cache)
    assert first.candidates == ()
    assert again.event_counts["known_out_of_window"] == 2
    assert again.expansion_requests == 0


async def test_selection_takes_one_side_of_each_recorded_game() -> None:
    client = KalshiClient(BASE_URL, transport=RecordedKalshi().transport)
    funnel = await collect_universe(client, UniverseRules(), now=RECORDED_AT)

    def events(selected: tuple[RankedCandidate, ...]) -> list[str]:
        return sorted(str(candidate.market.event_ticker) for candidate in selected)

    games = ["KXNBAGAME-26OCT22CLEPHI", "KXNBAGAME-26OCT22DENOKC"]
    assert events(select_diverse_candidates(funnel.candidates, limit=2)) == games
    assert events(select_diverse_candidates(funnel.candidates, limit=4)) == games
    assert (
        events(
            select_diverse_candidates(
                funnel.candidates, limit=4, taken_events=frozenset({games[0]})
            )
        )
        == games[1:]
    )
    legs = select_diverse_candidates(funnel.candidates, limit=4, one_per_event=False)
    assert len(legs) == 4
    assert events(legs[:2]) == games


async def test_a_later_scan_never_schedules_the_other_side_of_a_scheduled_game() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=2, max_forecasts=4)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    game = "EVENT-GAME"
    service = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient(
            (
                _market("KX-GAME-HOME", category="Sports", volume=300, event=game),
                _market("KX-GAME-AWAY", category="Sports", volume=299, event=game),
            )
        ),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    )

    first = await service.scan(mandate, now=_NOW)
    second = await service.scan(mandate, now=_NOW + timedelta(minutes=15))

    assert len(first.scheduled_job_ids) == 1
    assert second.scheduled_job_ids == ()


async def test_expansion_budget_prefers_events_dated_inside_the_window() -> None:
    markets = (
        _market("KXFAR-99-A", category="Economics", volume=10, event="KXFAR-99"),
        _market("KXSOON-26JUL31-A", category="Economics", volume=10, event="KXSOON-26JUL31"),
    )
    client = FakeUniverseClient(markets)

    funnel = await collect_universe(
        client,
        UniverseRules(max_expanded_events=1),
        now=_NOW,
    )

    assert client.expanded == [("KXSOON-26JUL31",)]
    assert funnel.event_counts["not_expanded"] == 1


async def test_paper_dispatch_rebuilds_the_scanned_contract_hash_from_live_payloads() -> None:
    recorded = RecordedKalshi()
    client = KalshiClient(BASE_URL, transport=recorded.transport)
    funnel = await collect_universe(client, UniverseRules(), now=RECORDED_AT)
    scanned = next(
        candidate
        for candidate in funnel.candidates
        if candidate.market.ticker == "KXNBAGAME-26OCT22CLEPHI-CLE"
    )

    dispatch_client = KalshiClient(BASE_URL, transport=recorded.transport)
    payload = await dispatch_client.get_market_payload(scanned.market.ticker)
    rebuilt = build_contract_version(
        parse_kalshi_market(cast(dict[str, object], payload["market"])),
        observed_at=RECORDED_AT,
    )

    assert rebuilt.content_hash == scanned.contract.content_hash
    broker = PaperBroker(
        market_client=dispatch_client,
        clock=_FixedClock(RECORDED_AT),
        risk_is_approved=lambda: True,
    )
    result = await broker.execute(
        _intent(scanned.market.ticker),
        expected_contract_hash=scanned.contract.content_hash,
    )
    assert result.fills
    with pytest.raises(PaperOrderRejectedError, match="terms changed"):
        await broker.execute(_intent(scanned.market.ticker), expected_contract_hash="0" * 64)


class _FixedClock:
    def __init__(self, now: datetime) -> None:
        self._now = now

    def now(self) -> datetime:
        return self._now

    async def advance(self, seconds: int) -> None:
        self._now += timedelta(seconds=seconds)


def _intent(ticker: str) -> OrderIntent:
    draft = OrderIntent.model_construct(
        id="intent-live",
        client_order_id="client-live",
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        allocation_plan_id="allocation-1",
        risk_decision_id="risk-1",
        contract_version_id="contract-1",
        ticker=ticker,
        side=OutcomeSide.YES,
        quantity_units=100,
        limit_price_units=9_900,
        broker=BrokerId.PAPER,
        created_at=RECORDED_AT,
        mandate_hash="a" * 64,
        intent_hash="0" * 64,
    )
    return OrderIntent.model_validate(
        {**draft.model_dump(), "intent_hash": hash_model(draft, "intent_hash")}
    )


def _enriched_recorded_market() -> dict[str, object]:
    event = load_fixture("event_nba_game_plain.json")["event"]
    assert isinstance(event, dict)
    sources = cast(list[dict[str, str]], event["settlement_sources"])
    return {
        **recorded_market("market_nba_game.json"),
        "category": event["category"],
        "series_ticker": event["series_ticker"],
        "settlement_sources": "\n".join(f"{s['name']}: {s['url']}" for s in sources),
    }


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
        universe_rules=UniverseRules(),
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
    event: str | None = None,
) -> dict[str, JsonValue]:
    """A live-shaped market after event enrichment (category, series, sources)."""
    return {
        "ticker": ticker,
        "event_ticker": event or f"EVENT-{ticker}",
        "series_ticker": f"SERIES-{category.upper()}",
        "title": f"Will {ticker} happen?",
        "yes_sub_title": ticker,
        "category": category,
        "status": "active",
        "market_type": "binary",
        "price_level_structure": "linear_cent",
        "notional_value_dollars": "1.0000",
        "close_time": (_NOW + timedelta(days=2)).isoformat(),
        "expected_expiration_time": (_NOW + timedelta(days=2)).isoformat(),
        "rules_primary": "Resolves Yes if the named event happens.",
        "rules_secondary": "The official publication controls resolution.",
        "settlement_sources": f"{_SOURCE['name']}: {_SOURCE['url']}",
        "can_close_early": False,
        "mve_collection_ticker": "MVE-1" if mve else None,
        "yes_bid_dollars": "0.4000",
        "yes_bid_size_fp": "10.00",
        "yes_ask_dollars": "0.4500",
        "yes_ask_size_fp": "12.00",
        "volume_fp": f"{volume}.00",
    }


class _TruncatedIndexClient(FakeUniverseClient):
    async def iter_events(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 200,
    ) -> AsyncIterator[dict[str, JsonValue]]:
        async for event in super().iter_events(status=status):
            yield event
        raise KalshiPageLimitError("Kalshi event listing exceeded its bounded page limit")


async def test_index_page_cap_truncates_instead_of_failing_the_scan() -> None:
    client = _TruncatedIndexClient((_market("KX-ECON", category="Economics", volume=200),))

    funnel = await collect_universe(client, UniverseRules(), now=_NOW)

    assert funnel.event_counts["index_truncated"] == 1
    assert [candidate.market.ticker for candidate in funnel.candidates] == ["KX-ECON"]


async def test_file_backed_scan_persists_from_a_worker_thread(tmp_path: Path) -> None:
    engine = create_db_engine(f"sqlite+pysqlite:///{tmp_path / 'scan.sqlite3'}")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    service = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((_market("KX-FILE", category="Economics", volume=9),)),
        per_forecast_budget=_FORECAST_BUDGET,
    )

    result = await service.scan(mandate, now=_NOW)

    assert service._run_blocking is asyncio.to_thread
    assert len(result.scheduled_job_ids) == 1
    with factory() as session:
        scan = session.scalar(select(UniverseScanRow))
        assert scan is not None
        assert scan.status == "completed"
        assert scan.funnel is not None
        assert scan.funnel["selected"] == ["KX-FILE"]
    engine.dispose()
