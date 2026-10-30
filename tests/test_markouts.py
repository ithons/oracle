from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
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
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.reporting.stats import mean_interval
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
    bid: float
    ask: float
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
    with factory.begin() as session:
        for run_id, mid in ((up, 5_300), (down, 5_100)):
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

    with factory() as session:
        drift = {
            (row.selection, row.horizon): row.interval
            for row in markout_drift(session, "campaign-1")
        }

    interval = drift[("all", MarkoutHorizon.POST_1H)]
    assert interval is not None
    # Mean of +300 and -100 is 100; SD 282.84; SE 200; 95% half-width 392.
    assert interval.count == 2
    assert interval.mean == pytest.approx(100)
    assert interval.lower == pytest.approx(100 - 1.959964 * 200)
    assert interval.upper == pytest.approx(100 + 1.959964 * 200)
    assert drift[("all", MarkoutHorizon.POST_24H)] is None
    assert drift[("unrecorded", MarkoutHorizon.POST_1H)] == interval
    assert mean_interval([]) is None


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
