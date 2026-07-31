from __future__ import annotations

import httpx
from sqlalchemy import create_engine, select

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.evaluation.schemas import MarketOutcome
from oracle.evaluation.watcher import KalshiOutcomeProvider, watch_resolved_outcomes
from oracle.market.kalshi_client import KalshiClient
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.models import EvaluationRow, OutcomeRow, PolicyEvaluationRow
from oracle.persistence.repositories import ForecastRunRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope


async def test_watch_resolved_outcomes_records_and_evaluates_completed_runs() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    run_id = "watch-run"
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
    with session_scope(factory) as session:
        ForecastRunRepository(session).save_result(
            run_id=run_id,
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    summary = await watch_resolved_outcomes(
        factory,
        FakeOutcomeProvider(outcome=False),
    )

    with session_scope(factory) as session:
        outcomes = session.scalars(select(OutcomeRow)).all()
        evaluations = session.scalars(select(EvaluationRow)).all()
        policy_evaluations = session.scalars(select(PolicyEvaluationRow)).all()

    assert summary.checked_runs == 1
    assert summary.resolved_markets == ("KXABC-26DEC31-T1",)
    assert summary.evaluated_runs == 1
    assert summary.evaluations_written == 2
    assert summary.policy_evaluations_written == len(policy_evaluations)
    assert len(outcomes) == 1
    assert len(evaluations) == 2
    assert len(policy_evaluations) == 5


async def test_kalshi_outcome_provider_parses_resolved_payload() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/markets/KXABC-26DEC31-T1")
        return httpx.Response(
            200,
            json={
                "market": {
                    "ticker": "KXABC-26DEC31-T1",
                    "status": "finalized",
                    "result": "yes",
                    "settlement_ts": "2026-01-02T00:00:00Z",
                }
            },
        )

    provider = KalshiOutcomeProvider(
        KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        )
    )

    outcome = await provider.get_outcome("KXABC-26DEC31-T1")

    assert outcome is not None
    assert outcome.outcome is True
    assert outcome.resolved_at.isoformat() == "2026-01-02T00:00:00+00:00"
    assert outcome.settlement_payload["result"] == "yes"


async def test_kalshi_outcome_provider_ignores_determined_result() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/markets/KXABC-26DEC31-T1")
        return httpx.Response(
            200,
            json={
                "market": {
                    "ticker": "KXABC-26DEC31-T1",
                    "status": "determined",
                    "result": "yes",
                    "settlement_ts": "2026-01-02T00:00:00Z",
                }
            },
        )

    provider = KalshiOutcomeProvider(
        KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        )
    )

    assert await provider.get_outcome("KXABC-26DEC31-T1") is None


async def test_kalshi_outcome_provider_falls_back_to_historical_market() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path.endswith("/historical/markets/KXABC-26DEC31-T1"):
            return httpx.Response(
                200,
                json={
                    "market": {
                        "ticker": "KXABC-26DEC31-T1",
                        "status": "finalized",
                        "result": "no",
                        "settlement_ts": "2026-01-02T00:00:00Z",
                    }
                },
            )
        return httpx.Response(404, json={"error": "not found"})

    provider = KalshiOutcomeProvider(
        KalshiClient(
            base_url="https://kalshi.test/trade-api/v2",
            transport=httpx.MockTransport(handler),
        )
    )

    outcome = await provider.get_outcome("KXABC-26DEC31-T1")

    assert outcome is not None
    assert outcome.outcome is False
    assert calls == [
        "/trade-api/v2/markets/KXABC-26DEC31-T1",
        "/trade-api/v2/historical/markets/KXABC-26DEC31-T1",
    ]


class FakeOutcomeProvider:
    def __init__(self, *, outcome: bool) -> None:
        self._outcome = outcome

    async def get_outcome(self, market_ticker: str) -> MarketOutcome:
        return MarketOutcome(
            market_ticker=market_ticker,
            resolved_at=utc_now(),
            outcome=self._outcome,
            settlement_payload={"source": "fake"},
        )
