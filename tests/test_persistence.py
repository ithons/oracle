from __future__ import annotations

from sqlalchemy import create_engine, select

from oracle.core.hashing import sha256_json
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.models import AggregationRow, ForecastRunRow, RecommendationRow
from oracle.persistence.repositories import ForecastRunRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope


async def test_repository_persists_workflow_result() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    result = await OracleWorkflow(
        market_client=StaticMarketClient(
            KalshiMarket(
                ticker="KXABC-26DEC31-T1",
                title="Will the event happen?",
                rules_primary="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
                price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.45, no_ask=0.58),
            )
        ),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")
    run_id = "test-run"

    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        run = session.get(ForecastRunRow, run_id)
        aggregations = session.scalars(select(AggregationRow)).all()
        recommendations = session.scalars(select(RecommendationRow)).all()

    assert run is not None
    assert run.market_ticker == "KXABC-26DEC31-T1"
    assert len(aggregations) == 2
    assert len(recommendations) == 1
