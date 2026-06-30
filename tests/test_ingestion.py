from __future__ import annotations

from sqlalchemy import create_engine, select

from oracle.market.ingestion import MarketIngestionService
from oracle.market.kalshi_client import parse_kalshi_market
from oracle.market.quarantine import assert_price_blind
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.models import ArtifactRow, MarketSnapshotRow
from oracle.persistence.repositories import MarketSnapshotRepository
from oracle.persistence.session import create_schema, create_session_factory, session_scope


def test_parse_docs_style_price_fields() -> None:
    market = parse_kalshi_market(
        {
            "ticker": "KXABC-26DEC31-T1",
            "title": "Will the event happen?",
            "yes_bid_dollars": "0.4100",
            "yes_ask_dollars": "0.4400",
            "no_bid_dollars": "0.5500",
            "no_ask_dollars": "0.5900",
            "last_price_dollars": "0.4200",
            "volume_fp": "123.5",
            "liquidity_dollars": "456.7",
        }
    )

    assert market.price_snapshot is not None
    assert market.price_snapshot.yes_bid == 0.41
    assert market.price_snapshot.yes_ask == 0.44
    assert market.price_snapshot.volume == 123.5
    assert market.price_snapshot.liquidity == 456.7


def test_ingestion_stores_private_payload_but_compiles_blind_question(tmp_path) -> None:  # type: ignore[no-untyped-def]
    service = MarketIngestionService(blob_store=BlobStore(tmp_path))

    result = service.ingest_payload(
        raw_market={
            "market": {
                "ticker": "KXABC-26DEC31-T1",
                "title": "Will the event happen?",
                "rules_primary": "Resolves Yes if the event happens.",
                "yes_bid": 40,
                "yes_ask": 45,
                "volume": 1000,
            }
        },
        raw_orderbook={"orderbook": {"yes": [[40, 10]], "no": [[55, 12]]}},
    )

    assert result.raw_market_hash
    assert result.raw_orderbook_hash
    assert result.market.price_snapshot is not None
    assert result.market.price_snapshot.raw_orderbook_hash == result.raw_orderbook_hash
    assert result.question.market_ticker == "KXABC-26DEC31-T1"
    assert_price_blind(result.question)


def test_snapshot_repository_persists_private_snapshot(tmp_path) -> None:  # type: ignore[no-untyped-def]
    blob_store = BlobStore(tmp_path)
    result = MarketIngestionService(blob_store=blob_store).ingest_payload(
        raw_market={
            "ticker": "KXABC-26DEC31-T1",
            "title": "Will the event happen?",
            "rules_primary": "Resolves Yes if the event happens.",
            "yes_bid": 40,
            "yes_ask": 45,
        }
    )
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)

    with session_scope(factory) as session:
        MarketSnapshotRepository(session, blob_store).save_ingestion(result)

    with session_scope(factory) as session:
        snapshots = session.scalars(select(MarketSnapshotRow)).all()
        artifacts = session.scalars(select(ArtifactRow)).all()

    assert len(snapshots) == 1
    assert snapshots[0].visibility_phase == "private"
    assert snapshots[0].price_fields["yes_bid"] == 0.4
    assert len(artifacts) == 1
