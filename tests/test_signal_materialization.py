from __future__ import annotations

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import ForecastPhase
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    AggregationRow,
    AlphaSignalRow,
    FavoriteScanSignalRow,
    ForecastJobRow,
    ForecastRunRow,
    MarketRevealRow,
    MarketRow,
    OperationKind,
    ResearchQualityReportRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.recommendation.schemas import MarketReveal
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import ALL_STRATEGIES, ResearchQualityFloor, StrategyRules
from tests.test_campaign_universe import _NOW, FakeUniverseClient, _mandate, _market


async def test_completed_campaign_forecast_materializes_both_strategy_signals() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status="PASS")

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
    )

    assert len(signal_ids) == 2
    with factory() as session:
        signals = tuple(session.scalars(select(AlphaSignalRow).order_by(AlphaSignalRow.strategy)))
        assert {signal.strategy for signal in signals} == {
            "blind_aggregate",
            "price_aware_aggregate",
        }
        assert all(signal.side == "yes" for signal in signals)
        assert session.get(ForecastJobRow, job_id) is not None


@pytest.mark.parametrize("quality_status", ["DEGRADED", "FAIL"])
async def test_campaign_signals_honor_research_quality_gate(quality_status: str) -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status=quality_status)

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
    )

    assert signal_ids == ()
    with factory() as session:
        assert tuple(session.scalars(select(AlphaSignalRow))) == ()


@pytest.mark.parametrize(("quality_status", "expected"), [("DEGRADED", 2), ("FAIL", 0)])
async def test_a_degraded_mandate_admits_degraded_but_never_failed_research(
    quality_status: str, expected: int
) -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status=quality_status)

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
        min_research_quality=ResearchQualityFloor.DEGRADED,
    )

    assert len(signal_ids) == expected


async def test_campaign_signal_without_research_quality_report_fails_closed() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status=None)

    with pytest.raises(ValueError, match="no research quality report"):
        CampaignSignalMaterializer(factory).materialize(
            job_id=job_id,
            idempotency_key=idempotency_key,
        )


async def test_campaign_signal_thresholds_come_from_run_config() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(
        quality_status="PASS",
        min_recommendation_edge=0.30,
    )

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
    )

    assert signal_ids == ()


@pytest.mark.parametrize(
    ("fee_type", "expected"), [("quadratic", 2), ("flat", 0), ("unsupported", 0)]
)
async def test_campaign_signals_skip_fee_policies_execution_cannot_price(
    fee_type: str, expected: int
) -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(
        quality_status="PASS", fee_type=fee_type
    )

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
    )

    assert len(signal_ids) == expected


_BAND_RULES = StrategyRules(favorite_min_price_units=5_500, favorite_max_price_units=6_500)


async def test_one_forecast_materializes_all_four_strategy_signals() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status="PASS")

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
        strategies=ALL_STRATEGIES,
        rules=_BAND_RULES,
    )

    assert len(signal_ids) == 4
    with factory() as session:
        signals = {row.strategy: row for row in session.scalars(select(AlphaSignalRow))}
    assert {name: row.side for name, row in signals.items()} == {
        "blind_aggregate": "yes",
        "price_aware_aggregate": "yes",
        "market_blend": "yes",
        "favorite_baseline": "no",
    }
    assert len({row.payload["quote_reference"] for row in signals.values()}) == 1
    # sigmoid(0.8472979 / 3 - 2 * 0.4263427 / 3) = 0.49955: logit(0.70) pulled to the 0.395 mid.
    assert signals["market_blend"].probability_bps == 4_996
    assert signals["favorite_baseline"].probability_bps == 4_000
    assert signals["favorite_baseline"].payload["reason"] == "favorite_band"


@pytest.mark.parametrize("quality_status", ["DEGRADED", "FAIL"])
async def test_research_quality_never_gates_the_book_only_baseline(quality_status: str) -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status=quality_status)

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
        strategies=ALL_STRATEGIES,
        rules=_BAND_RULES,
    )

    with factory() as session:
        strategies = {row.strategy for row in session.scalars(select(AlphaSignalRow))}
    assert len(signal_ids) == 1
    assert strategies == {"favorite_baseline"}


async def test_blend_is_withheld_without_a_two_sided_quote() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(
        quality_status="PASS", yes_bid=None
    )

    CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
        strategies=ALL_STRATEGIES,
        rules=_BAND_RULES,
    )

    with factory() as session:
        strategies = {row.strategy for row in session.scalars(select(AlphaSignalRow))}
    assert "market_blend" not in strategies
    assert "blind_aggregate" in strategies


async def test_new_strategies_refuse_to_materialize_without_rules() -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status="PASS")

    with pytest.raises(ValueError, match="require mandate strategy rules"):
        CampaignSignalMaterializer(factory).materialize(
            job_id=job_id, idempotency_key=idempotency_key, strategies=ALL_STRATEGIES
        )


@pytest.mark.parametrize(
    ("ticker", "event"),
    [("KX-SIGNAL", "EVENT-KX-SIGNAL"), ("KX-SIBLING", "EVENT-KX-SIGNAL")],
    ids=["same_market", "same_event"],
)
async def test_a_scan_pick_keeps_the_baseline_off_its_market_and_event(
    ticker: str, event: str
) -> None:
    factory, job_id, idempotency_key = await _completed_campaign_run(quality_status="PASS")
    with factory.begin() as session:
        job = session.get(ForecastJobRow, job_id)
        assert job is not None
        session.add(
            FavoriteScanSignalRow(
                id="signal_scan_pick",
                mandate_id=job.mandate_id,
                scan_id=job.scan_id,
                contract_version_id=job.contract_version_id,
                ticker=ticker,
                event_ticker=event,
                side="no",
                limit_price_units=6_000,
                fee_microdollars=0,
                created_at=_NOW,
                signal_hash="f" * 64,
                payload={},
            )
        )

    signal_ids = CampaignSignalMaterializer(factory).materialize(
        job_id=job_id,
        idempotency_key=idempotency_key,
        strategies=ALL_STRATEGIES,
        rules=_BAND_RULES,
    )

    with factory() as session:
        strategies = {row.strategy for row in session.scalars(select(AlphaSignalRow))}
    assert len(signal_ids) == 3
    assert strategies == {"blind_aggregate", "price_aware_aggregate", "market_blend"}


async def _completed_campaign_run(
    *,
    quality_status: str | None,
    min_recommendation_edge: float = 0.02,
    fee_type: str | None = None,
    yes_bid: float | None = 0.39,
) -> tuple[sessionmaker[Session], str, str]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    mandate = _mandate(max_daily_forecasts=1, max_forecasts=1)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
    universe = UniverseEngine(
        session_factory=factory,
        market_client=FakeUniverseClient((_market("KX-SIGNAL", category="Economics", volume=200),)),
        per_forecast_budget=ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500),
    )
    result = await universe.scan(mandate, now=_NOW)
    job_id = result.scheduled_job_ids[0]
    run_id = "run-campaign-signal"
    operation_id = "op-campaign-signal"
    idempotency_key = "campaign-forecast-signal-test"
    reveal = MarketReveal(
        market_ticker="KX-SIGNAL",
        revealed_at=_NOW,
        yes_bid=yes_bid,
        yes_ask=0.40,
        no_bid=0.59,
        no_ask=0.60,
        diagnostics={} if fee_type is None else {"fee_type": fee_type},
    )
    with factory.begin() as session:
        config_hash = ConfigSnapshotRepository(session).save(
            {
                "run_manifest": {
                    "recommendation_policy": {
                        "min_recommendation_edge": min_recommendation_edge,
                        "uncertainty_buffer": 0.01,
                    }
                }
            }
        )
        session.add(MarketRow(ticker="KX-SIGNAL", title="Signal test"))
        run = ForecastRunRow(
            id=run_id,
            requested_market="KX-SIGNAL",
            market_ticker="KX-SIGNAL",
            status="running",
            execution_mode="live",
            config_hash=config_hash,
            created_at=_NOW,
            completed_at=None,
            error_type=None,
            error_message=None,
        )
        session.add(run)
        repository = OperationRepository(session)
        repository.submit(
            operation_id=operation_id,
            kind=OperationKind.FORECAST,
            idempotency_key=idempotency_key,
            request={"market": "KX-SIGNAL"},
            created_at=_NOW,
        )
        repository.claim_next(started_at=_NOW)
        repository.link_run(operation_id, run_id, linked_at=_NOW)
        for aggregation in (
            _aggregation(ForecastPhase.BLIND_REVISION, probability=0.70),
            _aggregation(ForecastPhase.MARKET_AWARE, probability=0.68),
        ):
            session.add(
                AggregationRow(
                    run_id=run_id,
                    phase=aggregation.phase.value,
                    method=aggregation.method,
                    probability=aggregation.probability,
                    interval_lower=aggregation.interval_lower,
                    interval_upper=aggregation.interval_upper,
                    weights=aggregation.weights,
                    diagnostics=aggregation.diagnostics,
                    payload=aggregation.model_dump(mode="json"),
                )
            )
        session.add(
            MarketRevealRow(
                run_id=run_id,
                purpose="decision",
                revealed_at=reveal.revealed_at,
                yes_bid=reveal.yes_bid,
                yes_ask=reveal.yes_ask,
                no_bid=reveal.no_bid,
                no_ask=reveal.no_ask,
                depth=None,
                spread=0.01,
                payload=reveal.model_dump(mode="json"),
            )
        )
        if quality_status is not None:
            session.add(
                ResearchQualityReportRow(
                    run_id=run_id,
                    version=1,
                    status=quality_status,
                    issues_json=[],
                    metrics_json={},
                    generated_at=_NOW,
                )
            )
        session.flush()
        run.status = "completed"
        run.completed_at = _NOW
        session.flush()
        repository.mark_succeeded(operation_id, result={"run_id": run_id})
    return factory, job_id, idempotency_key


def _aggregation(phase: ForecastPhase, *, probability: float) -> AggregationResult:
    return AggregationResult(
        method="equal_weight",
        phase=phase,
        probability=probability,
        interval_lower=probability - 0.05,
        interval_upper=probability + 0.05,
        weights={"agent": 1.0},
        disagreement=0.0,
        consensus_level=0.8,
        diagnostics={},
    )
