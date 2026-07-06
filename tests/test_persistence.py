from __future__ import annotations

from pathlib import Path

from sqlalchemy import create_engine, select

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.ingestion import MarketIngestionService
from oracle.market.schemas import KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import (
    AggregationRow,
    CacheEntryRow,
    ConfigSnapshotRow,
    ForecastRunRow,
    MarketRow,
    MarketSnapshotRow,
    PolicyDecisionRow,
    RecommendationRow,
    ToolCallRow,
)
from oracle.persistence.repositories import (
    ConfigSnapshotRepository,
    ForecastRunRepository,
    MarketSnapshotRepository,
    build_config_hash,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.research.source_cache import SourceCache
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.executor import ToolExecutor
from oracle.tools.registry import ToolRegistry, ToolSpec


def test_create_db_engine_creates_sqlite_parent_directory(tmp_path: Path) -> None:
    db_path = tmp_path / "nested" / "oracle.sqlite3"

    engine = create_db_engine(f"sqlite+pysqlite:///{db_path}")
    create_schema(engine)
    engine.dispose()

    assert db_path.exists()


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
        policy_decisions = session.scalars(select(PolicyDecisionRow)).all()

    assert run is not None
    assert run.market_ticker == "KXABC-26DEC31-T1"
    assert len(aggregations) == 2
    assert len(recommendations) == 1
    assert "edge_audit" in recommendations[0].diagnostics
    assert "shadow_policies" in recommendations[0].diagnostics
    assert {decision.source for decision in policy_decisions} >= {"production", "shadow"}
    assert "production_conservative" in {decision.policy_id for decision in policy_decisions}
    assert "current_conservative" in {decision.policy_id for decision in policy_decisions}


async def test_repository_persists_duplicate_market_ingestions_in_one_transaction(
    tmp_path: Path,
) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    raw_market: dict[str, JsonValue] = {
        "ticker": "KXABC-26DEC31-T1",
        "title": "Will the event happen?",
        "rules_primary": "Resolves Yes if the event happens.",
        "settlement_sources": "Official source",
        "yes_bid": 40,
        "yes_ask": 45,
        "no_ask": 58,
    }
    ingestion_service = MarketIngestionService(blob_store=blob_store)
    first_ingestion = ingestion_service.ingest_payload(raw_market=raw_market)
    second_ingestion = ingestion_service.ingest_payload(raw_market=raw_market)
    result = await OracleWorkflow(
        market_client=StaticMarketClient(first_ingestion.market),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    with session_scope(factory) as session:
        snapshot_repository = MarketSnapshotRepository(session, blob_store)
        snapshot_repository.save_ingestion(first_ingestion)
        snapshot_repository.save_ingestion(second_ingestion)
        ForecastRunRepository(session).save_result(
            run_id="test-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        markets = session.scalars(select(MarketRow)).all()
        snapshots = session.scalars(select(MarketSnapshotRow)).all()
        recommendations = session.scalars(select(RecommendationRow)).all()

    assert len(markets) == 1
    assert len(snapshots) == 2
    assert len(recommendations) == 1


def test_config_snapshot_repository_persists_payload() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    payload: dict[str, JsonValue] = {
        "database": {"url": "<redacted>"},
        "llm": {"provider": "gemini", "model": "gemini-3.1-pro-preview"},
    }

    with session_scope(factory) as session:
        digest = ConfigSnapshotRepository(session).save(payload)

    with session_scope(factory) as session:
        row = session.get(ConfigSnapshotRow, digest)

    assert digest == build_config_hash(payload)
    assert row is not None
    assert row.payload == payload


async def test_repository_persists_tool_results(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    blob_store = BlobStore(tmp_path / "blobs")
    tool_spec = ToolSpec(
        tool_id="web_search",
        domain="general",
        aliases=("web",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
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
        research_engine=DeterministicResearchEngine(
            source_cache=SourceCache(blob_store),
            tool_executor=ToolExecutor(
                registry=ToolRegistry((tool_spec,)),
                tools=(BootstrapResearchTool(tool_spec),),
                cache=LocalToolCache(
                    root=tmp_path / "tool-cache",
                    blob_store=blob_store,
                ),
            ),
        ),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")

    assert len(result.tool_results) == 4
    assert all(not tool_result.cached for tool_result in result.tool_results)

    with session_scope(factory) as session:
        ForecastRunRepository(session, blob_store).save_result(
            run_id="test-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        tool_calls = session.scalars(select(ToolCallRow)).all()
        cache_entries = session.scalars(select(CacheEntryRow)).all()

    assert len(tool_calls) == 4
    assert len(cache_entries) == 4
    assert {tool_call.tool_id for tool_call in tool_calls} == {"web_search"}
    assert all(cache_entry.visibility_phase == "blind" for cache_entry in cache_entries)
