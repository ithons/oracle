from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import ForecastPhase, JsonValue
from oracle.persistence.models import (
    AggregationRow,
    ForecastJobRow,
    ForecastJobRuleRiskRow,
    ForecastMarkoutRow,
    ForecastRunRow,
    ForecastTriageRow,
    MarketRevealRow,
    MarketRow,
    TradingAlertRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.reporting.stats import InsufficientSample, MeanInterval, mean_interval
from oracle.services.campaign_markouts import (
    CampaignMarkoutService,
    MarkoutHorizon,
    due_markouts,
    markout_targets,
)
from oracle.services.campaign_supervisor import job_idempotency_key
from oracle.services.validation_reporting import markout_drift
from tests.support.kalshi_fixtures import load_fixture
from tests.test_campaign_supervisor import (
    _alert_codes,
    _campaign,
    _factory,
    _FakeDispatcher,
    _jobs,
    _supervisor,
)
from tests.test_campaign_universe import _NOW

# Minute candles recorded at these instants; the third quoted 0.65/0.66.
_MINUTE_END = datetime.fromtimestamp(1_793_316_360, tz=UTC)


class _CandleClient:
    def __init__(self) -> None:
        self.requests: list[tuple[str, datetime, datetime, int]] = []

    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]:
        self.requests.append((ticker, start, end, period_minutes))
        payload = load_fixture("candlesticks_batch_minute.json")
        markets = payload["markets"]
        assert isinstance(markets, list) and isinstance(markets[0], dict)
        return {"markets": [{**markets[0], "market_ticker": ticker}]}


def test_markout_targets_by_hand() -> None:
    revealed = datetime(2026, 10, 22, 12, tzinfo=UTC)
    cutoff = revealed + timedelta(days=2)

    targets = markout_targets(revealed_at=revealed, cutoff_at=cutoff)

    assert targets == {
        MarkoutHorizon.PRE_7D: datetime(2026, 10, 15, 12, tzinfo=UTC),
        MarkoutHorizon.PRE_24H: datetime(2026, 10, 21, 12, tzinfo=UTC),
        MarkoutHorizon.POST_1H: datetime(2026, 10, 22, 13, tzinfo=UTC),
        MarkoutHorizon.POST_6H: datetime(2026, 10, 22, 18, tzinfo=UTC),
        MarkoutHorizon.POST_24H: datetime(2026, 10, 23, 12, tzinfo=UTC),
        MarkoutHorizon.CUTOFF: cutoff,
    }
    assert MarkoutHorizon.CUTOFF not in markout_targets(revealed_at=revealed, cutoff_at=revealed)


@dataclass(frozen=True)
class _Reveal:
    at: datetime
    bid: float | None
    ask: float | None
    blind: float


async def _completed_jobs(
    factory: sessionmaker[Session], reveals: tuple[_Reveal, ...]
) -> tuple[str, ...]:
    """Dispatch one job per reveal and finish each as a completed, revealed run."""
    _, job_ids = await _campaign(
        factory, tuple(f"KX-MARK-{index}" for index in range(len(reveals)))
    )
    supervisor, _ = _supervisor(factory)
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    for job_id, reveal in zip(job_ids, reveals, strict=True):
        await supervisor.run_once()
        _finish_revealed(factory, job_id, reveal)
    return job_ids


def _finish_revealed(factory: sessionmaker[Session], job_id: str, reveal: _Reveal) -> None:
    run_id = f"run-{job_id}"
    with factory.begin() as session:
        repository = OperationRepository(session)
        operation = repository.get_by_idempotency_key(job_idempotency_key(job_id))
        assert operation is not None
        repository.claim_next(started_at=_NOW)
        if session.get(MarketRow, "KX-RUN") is None:
            session.add(MarketRow(ticker="KX-RUN", title="Run market"))
        run = ForecastRunRow(
            id=run_id,
            requested_market="KX-RUN",
            market_ticker="KX-RUN",
            status="running",
            execution_mode="live",
            config_hash=ConfigSnapshotRepository(session).save({"run": job_id}),
            created_at=_NOW,
            completed_at=None,
            error_type=None,
            error_message=None,
        )
        session.add(run)
        session.flush()
        session.add(
            MarketRevealRow(
                run_id=run_id,
                purpose="forecast",
                revealed_at=reveal.at,
                yes_bid=reveal.bid,
                yes_ask=reveal.ask,
                payload={},
            )
        )
        session.add(
            AggregationRow(
                run_id=run_id,
                phase=ForecastPhase.BLIND_REVISION.value,
                method="test",
                probability=reveal.blind,
                interval_lower=max(0.0, reveal.blind - 0.1),
                interval_upper=min(1.0, reveal.blind + 0.1),
                weights={},
                diagnostics={},
                payload=None,
            )
        )
        session.flush()
        repository.link_run(operation.operation_id, run_id, linked_at=_NOW)
        run.status = "completed"
        run.completed_at = _NOW
        session.flush()
        repository.mark_succeeded(operation.operation_id, result={"run_id": run_id})


async def test_due_markouts_are_scheduled_then_filled_from_public_candles() -> None:
    factory = _factory()
    revealed = _MINUTE_END - timedelta(hours=1)
    (job_id,) = await _completed_jobs(factory, (_Reveal(revealed, 0.6, 0.62, 0.7),))
    run_id = f"run-{job_id}"
    clock_now = _MINUTE_END + timedelta(minutes=1)

    with factory() as session:
        due = due_markouts(session, now=clock_now)
    assert [(target.run_id, target.horizon) for target in due] == [
        (run_id, MarkoutHorizon.PRE_7D),
        (run_id, MarkoutHorizon.PRE_24H),
        (run_id, MarkoutHorizon.POST_1H),
    ]

    client = _CandleClient()
    service = CampaignMarkoutService(
        session_factory=factory, market_client=client, clock=lambda: clock_now
    )
    assert await service.poll() == 3
    assert await service.poll() == 0

    with factory() as session:
        rows = {row.horizon: row for row in session.scalars(select(ForecastMarkoutRow))}
    assert rows["post_1h"].mid_units == 6_550
    assert rows["post_1h"].source == "quote_mid"
    # The recorded minutes start long after a week before the reveal.
    assert rows["pre_7d"].mid_units is None and rows["pre_7d"].source == "missing"
    ticker, start, end, period = client.requests[-1]
    assert (start, end, period) == (_MINUTE_END - timedelta(hours=1), _MINUTE_END, 1)
    assert ticker.startswith("KX-MARK-")


async def test_markout_drift_is_signed_by_disagreement_with_intervals() -> None:
    factory = _factory()
    revealed = datetime(2026, 7, 31, 12, tzinfo=UTC)
    # Blind 0.60 above a 0.50 mid, then the mid rises 3 cents: +300 toward the forecast.
    # Blind 0.30 below a 0.50 mid, then the mid rises 1 cent: -100, away from the forecast.
    first, second = await _completed_jobs(
        factory,
        (_Reveal(revealed, 0.49, 0.51, 0.6), _Reveal(revealed, 0.49, 0.51, 0.3)),
    )
    up, down = f"run-{first}", f"run-{second}"
    for run_id, mid in ((up, 5_300), (down, 5_100)):
        _add_post_1h_markout(factory, run_id, revealed, mid)

    with factory() as session:
        drift = {
            (row.selection, row.horizon): row.interval
            for row in markout_drift(session, "campaign-1")
        }

    interval = drift[("all", MarkoutHorizon.POST_1H)]
    # Mean of +300 and -100 is 100, but two runs are far too few for an interval.
    assert isinstance(interval, InsufficientSample)
    assert interval.count == 2
    assert interval.mean == pytest.approx(100)
    assert drift[("all", MarkoutHorizon.POST_24H)] is None
    assert drift[("unrecorded", MarkoutHorizon.POST_1H)] == interval
    assert mean_interval([]) is None


def _add_post_1h_markout(
    factory: sessionmaker[Session], run_id: str, revealed: datetime, mid: int
) -> None:
    with factory.begin() as session:
        session.add(
            ForecastMarkoutRow(
                id=f"markout-{run_id}",
                run_id=run_id,
                horizon="post_1h",
                target_at=revealed + timedelta(hours=1),
                observed_at=revealed + timedelta(hours=2),
                mid_units=mid,
                source="quote_mid",
            )
        )


async def test_drift_excludes_and_counts_runs_whose_reveal_has_no_quote_mid() -> None:
    factory = _factory()
    revealed = datetime(2026, 7, 31, 12, tzinfo=UTC)
    # A 15 cent reveal spread is past the 10 cent cap every horizon mid is held to, and a
    # one-sided reveal has no midpoint at all; only the 2 cent reveal yields a drift.
    jobs = await _completed_jobs(
        factory,
        (
            _Reveal(revealed, 0.30, 0.45, 0.6),
            _Reveal(revealed, None, 0.45, 0.6),
            _Reveal(revealed, 0.49, 0.51, 0.6),
        ),
    )
    for job_id in jobs:
        _add_post_1h_markout(factory, f"run-{job_id}", revealed, 5_300)

    with factory() as session:
        rows = [row for row in markout_drift(session, "campaign-1") if row.selection == "all"]

    post_1h = next(row for row in rows if row.horizon is MarkoutHorizon.POST_1H)
    assert post_1h.interval == InsufficientSample(count=1, mean=300.0)
    assert {row.excluded_wide_reveal for row in rows} == {2}


async def test_a_forecast_at_the_reveal_mid_has_no_drift_sign() -> None:
    factory = _factory()
    revealed = datetime(2026, 7, 31, 12, tzinfo=UTC)
    # In floats 0.15 * 1e4 - (0.14 + 0.16) / 2 * 1e4 is -2.3e-13, which once signed the run.
    (job_id,) = await _completed_jobs(factory, (_Reveal(revealed, 0.14, 0.16, 0.15),))
    _add_post_1h_markout(factory, f"run-{job_id}", revealed, 1_700)

    with factory() as session:
        drift = {
            (row.selection, row.horizon): row.interval
            for row in markout_drift(session, "campaign-1")
        }

    assert drift[("all", MarkoutHorizon.POST_1H)] is None


async def test_a_triage_skip_cancels_the_job_without_a_failure_alert() -> None:
    factory = _factory()
    _, (job_id,) = await _campaign(factory, ("KX-SKIP",))
    supervisor, _ = _supervisor(factory)
    supervisor.set_dispatcher(_FakeDispatcher(factory))
    await supervisor.run_once()
    run_id = f"run-{job_id}"
    with factory.begin() as session:
        repository = OperationRepository(session)
        operation = repository.get_by_idempotency_key(job_idempotency_key(job_id))
        assert operation is not None
        repository.claim_next(started_at=_NOW)
        session.add(MarketRow(ticker="KX-SKIP", title="Skip market"))
        session.add(
            ForecastRunRow(
                id=run_id,
                requested_market="KX-SKIP",
                market_ticker="KX-SKIP",
                status="failed",
                execution_mode="live",
                config_hash=ConfigSnapshotRepository(session).save({"run": job_id}),
                created_at=_NOW,
                completed_at=_NOW,
                error_type="TriageRejectedError",
                error_message="triage rejected the market",
            )
        )
        session.flush()
        session.add(
            ForecastTriageRow(
                run_id=run_id,
                worth_forecasting=False,
                rule_risk_flags=["live_broadcast_settlement_source"],
                llm_call_sequence=None,
                payload={"reason": "Settles on a live broadcast."},
                created_at=_NOW,
            )
        )
        session.flush()
        repository.link_run(operation.operation_id, run_id, linked_at=_NOW)
        repository.mark_failed(
            operation.operation_id,
            error_type="TriageRejectedError",
            error_message="triage rejected the market",
        )

    await supervisor.run_once()

    job = _jobs(factory)[job_id]
    assert job.status == "cancelled"
    assert job.last_error == "triage skipped the market: Settles on a live broadcast."
    assert job.attempts == 0
    assert not {"campaign_job_abandoned", "campaign_job_attempt_failed"} & set(
        _alert_codes(factory)
    )
    with factory() as session:
        recorded = session.get(ForecastJobRuleRiskRow, job_id)
        assert session.get(ForecastJobRow, job_id) is not None
    assert recorded is not None and not recorded.worth_forecasting
    assert recorded.rule_risk_flags == ["live_broadcast_settlement_source"]


def test_validation_report_prints_insufficient_data_and_excluded_runs() -> None:
    from oracle.cli.main import render_validation_report
    from oracle.services.validation_reporting import MarkoutDrift, RecentMoveSummary

    drift = (
        MarkoutDrift(MarkoutHorizon.POST_1H, "all", InsufficientSample(4, 120.0), 3),
        MarkoutDrift(MarkoutHorizon.POST_6H, "all", MeanInterval(12, 150.0, 50.0, 250.0), 3),
        MarkoutDrift(MarkoutHorizon.POST_24H, "all", None, 3),
    )
    text = render_validation_report(drift, RecentMoveSummary(0, 0, ()))

    assert "insufficient data (n=4)" in text
    assert "n=12   mean +1.50  [+0.50, +2.50]" in text
    assert "no markouts yet" in text
    assert "3 runs excluded" in text
    assert text.count("excluded") == 1


class _FlakyCandleClient(_CandleClient):
    """Fails every request for the tickers it is told to, serves the recording otherwise."""

    def __init__(self, failing: set[str]) -> None:
        super().__init__()
        self.failing = failing

    async def get_candlesticks_payload(
        self, ticker: str, *, start: datetime, end: datetime, period_minutes: int
    ) -> dict[str, JsonValue]:
        if ticker in self.failing:
            self.requests.append((ticker, start, end, period_minutes))
            raise RuntimeError(f"candles for {ticker} unavailable")
        return await super().get_candlesticks_payload(
            ticker, start=start, end=end, period_minutes=period_minutes
        )


async def _two_revealed_runs(factory: sessionmaker[Session]) -> tuple[str, str]:
    revealed = _MINUTE_END - timedelta(hours=1)
    first, second = await _completed_jobs(
        factory,
        (_Reveal(revealed, 0.6, 0.62, 0.7), _Reveal(revealed, 0.6, 0.62, 0.7)),
    )
    return f"run-{first}", f"run-{second}"


async def test_one_failing_markout_target_does_not_stall_the_rest() -> None:
    from oracle.persistence.models import ForecastMarkoutAttemptRow

    factory = _factory()
    bad_run, good_run = await _two_revealed_runs(factory)
    clock_now = _MINUTE_END + timedelta(minutes=1)
    client = _FlakyCandleClient({"KX-MARK-0"})
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    service = CampaignMarkoutService(
        session_factory=factory,
        market_client=client,
        clock=lambda: clock_now,
        sleep=sleep,
    )

    # Both runs have 3 due horizons; the bad run's 3 fail, the good run's 3 are written.
    assert await service.poll() == 3

    with factory() as session:
        written = {row.run_id for row in session.scalars(select(ForecastMarkoutRow))}
        attempts = session.scalars(select(ForecastMarkoutAttemptRow)).all()
    assert written == {good_run}
    assert {(row.run_id, row.attempt) for row in attempts} == {(bad_run, 1)}
    assert len(attempts) == 3
    assert all("unavailable" in row.error_detail for row in attempts)
    assert "markout_fetch_failed" in _alert_codes(factory)
    # Six requests are paced: a wait before each one after the first.
    assert len(client.requests) == 6
    assert sleeps == [0.5] * 5
    with factory.begin() as session, pytest.raises(DatabaseError, match="append-only"):
        session.execute(text("UPDATE forecast_markout_attempts SET attempt = 9"))


async def test_a_markout_target_is_abandoned_after_its_attempt_bound() -> None:
    factory = _factory()
    bad_run, _ = await _two_revealed_runs(factory)
    clock_now = _MINUTE_END + timedelta(minutes=1)
    client = _FlakyCandleClient({"KX-MARK-0"})

    async def sleep(seconds: float) -> None:
        return None

    def service() -> CampaignMarkoutService:
        # A new service per poll: the attempt count must survive a supervisor restart.
        return CampaignMarkoutService(
            session_factory=factory,
            market_client=client,
            clock=lambda: clock_now,
            sleep=sleep,
            max_attempts=3,
        )

    for _ in range(3):
        await service().poll()
    with factory() as session:
        due = due_markouts(session, now=clock_now, max_attempts=3)
    assert due == ()
    requests = len(client.requests)
    assert await service().poll() == 0
    assert len(client.requests) == requests
    with factory() as session:
        abandoned = session.scalars(
            select(TradingAlertRow).where(TradingAlertRow.code == "markout_abandoned")
        ).all()
    assert {row.related_id for row in abandoned} == {bad_run}
    assert {row.severity for row in abandoned} == {"critical"}
    assert len(abandoned) == 3


async def test_markout_attempts_default_to_five_before_abandoning() -> None:
    factory = _factory()
    await _two_revealed_runs(factory)
    clock_now = _MINUTE_END + timedelta(minutes=1)
    client = _FlakyCandleClient({"KX-MARK-0", "KX-MARK-1"})

    async def sleep(seconds: float) -> None:
        return None

    service = CampaignMarkoutService(
        session_factory=factory, market_client=client, clock=lambda: clock_now, sleep=sleep
    )
    for _ in range(6):
        await service.poll()

    # Six due targets, each tried five times and then never again.
    assert len(client.requests) == 6 * 5
