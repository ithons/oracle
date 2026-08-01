from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.evidence.schemas import (
    EvidenceClaim,
    EvidenceGraph,
    EvidenceStance,
    Source,
    SourceFetch,
)
from oracle.market.quarantine import PriceLeakageError
from oracle.market.schemas import ForecastQuestion, KalshiMarket, PriceSnapshot
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ArtifactRow, SourceFetchRow
from oracle.persistence.repositories import ForecastRunRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope
from oracle.research.extraction import DeterministicEvidenceExtractor
from oracle.research.planner import DeterministicResearchPlanner
from oracle.research.source_cache import SourceCache, SourceDocument, normalize_source_uri


def test_normalize_source_uri_sorts_query_and_strips_fragment() -> None:
    assert (
        normalize_source_uri(
            "HTTPS://Example.COM:443/path?b=2&utm_source=x&a=1&fbclid=y#section"
        )
        == "https://example.com/path?a=1&b=2"
    )


def test_source_cache_deduplicates_identical_fetches(tmp_path) -> None:  # type: ignore[no-untyped-def]
    cache = SourceCache(BlobStore(tmp_path))
    docs = (
        SourceDocument(uri="https://example.com?a=1&b=2", content="Same claim.", credibility=0.7),
        SourceDocument(
            uri="https://EXAMPLE.com?b=2&a=1#frag",
            content="Same claim.",
            credibility=0.7,
        ),
    )

    cached = cache.put_many(docs)

    assert len(cached) == 1
    assert cached[0].source.uri == "https://example.com/?a=1&b=2"


def test_source_cache_preserves_document_fetch_time(tmp_path) -> None:  # type: ignore[no-untyped-def]
    fetched_at = datetime(2026, 7, 1, 12, 30, tzinfo=UTC)
    cached = SourceCache(BlobStore(tmp_path)).put(
        SourceDocument(
            uri="https://example.com/report",
            content="Time-stamped report.",
            fetched_at=fetched_at,
        )
    )

    assert cached.fetch.fetched_at == fetched_at


def test_evidence_graph_rejects_claims_with_unknown_sources() -> None:
    with pytest.raises(ValueError, match="references unknown source missing-source"):
        EvidenceGraph(claims=(_claim(source_id="missing-source", fetch_id=None),))


def test_evidence_graph_rejects_claims_with_unknown_fetches() -> None:
    with pytest.raises(ValueError, match="references unknown fetch missing-fetch"):
        EvidenceGraph(
            sources=(Source(source_id="source_1", uri="https://example.com/one"),),
            claims=(_claim(source_id="source_1", fetch_id="missing-fetch"),),
        )


def test_evidence_graph_rejects_claims_with_mismatched_fetches() -> None:
    with pytest.raises(ValueError, match="source does not match fetch fetch_1"):
        EvidenceGraph(
            sources=(
                Source(source_id="source_1", uri="https://example.com/one"),
                Source(source_id="source_2", uri="https://example.com/two"),
            ),
            fetches=(
                SourceFetch(
                    fetch_id="fetch_1",
                    source_id="source_1",
                    fetched_at=utc_now(),
                    content_hash="content-hash",
                    raw_artifact_hash="artifact-hash",
                ),
            ),
            claims=(_claim(source_id="source_2", fetch_id="fetch_1"),),
        )


def test_extractor_links_claims_to_source_fetches(tmp_path) -> None:  # type: ignore[no-untyped-def]
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Will the event happen?",
        settlement_sources=(),
    )
    plan = DeterministicResearchPlanner().plan(question)
    task = plan.tasks[0]
    cache = SourceCache(BlobStore(tmp_path))
    cached = cache.put_many(
        (
            SourceDocument(
                uri="local://source",
                content="Authoritative source says this is the resolution criterion.",
                credibility=0.8,
                metadata={"task_id": task.task_id, "dedup_key": task.dedup_key},
            ),
        )
    )

    graph = DeterministicEvidenceExtractor().extract(plan=plan, documents=cached)

    assert graph.claims
    assert graph.claims[0].fetch_id == cached[0].fetch.fetch_id
    assert graph.sources[0].source_id == cached[0].source.source_id
    assert graph.fetches[0].raw_artifact_hash == cached[0].fetch.raw_artifact_hash


def test_evidence_extractor_rejects_semantic_price_leaks_in_assembled_context(
    tmp_path: Path,
) -> None:
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Will the event happen?",
        settlement_sources=(),
    )
    plan = DeterministicResearchPlanner().plan(question)
    cached = SourceCache(BlobStore(tmp_path)).put_many(
        (
            SourceDocument(
                uri="https://example.com/leak",
                content="Current odds: 63%.",
                metadata={"task_id": plan.tasks[0].task_id},
            ),
        )
    )

    with pytest.raises(PriceLeakageError, match="price-bearing fields or text"):
        DeterministicEvidenceExtractor().extract(plan=plan, documents=cached)


async def test_run_repository_can_persist_source_fetch_artifacts(tmp_path) -> None:  # type: ignore[no-untyped-def]
    blob_store = BlobStore(tmp_path)
    source_cache = SourceCache(blob_store)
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
        research_engine=DeterministicResearchEngine(source_cache=source_cache),
        forecasting_engine=DeterministicForecastingEngine(),
    ).run("KXABC-26DEC31-T1")
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)

    with session_scope(factory) as session:
        ForecastRunRepository(session, blob_store).save_result(
            run_id="research-cache-run",
            config_hash=sha256_json({"test": True}),
            result=result,
        )

    with session_scope(factory) as session:
        fetches = session.scalars(select(SourceFetchRow)).all()
        artifacts = session.scalars(select(ArtifactRow)).all()

    assert fetches
    assert {fetch.raw_artifact_hash for fetch in fetches}.issubset(
        {artifact.sha256 for artifact in artifacts}
    )


def _claim(*, source_id: str, fetch_id: str | None) -> EvidenceClaim:
    return EvidenceClaim(
        claim_id="claim_1",
        text="Claim text.",
        source_id=source_id,
        fetch_id=fetch_id,
        stance=EvidenceStance.BACKGROUND,
        confidence=0.7,
        credibility=0.7,
        recency=0.7,
        importance=0.7,
        extracted_at=utc_now(),
    )
