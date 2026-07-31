from __future__ import annotations

import pytest
from sqlalchemy import create_engine, select

from oracle.market.ingestion import MarketIngestionService
from oracle.market.kalshi_client import (
    KalshiClientError,
    parse_kalshi_market,
    parse_kalshi_orderbook,
)
from oracle.market.quarantine import assert_price_blind
from oracle.market.schemas import MarketStatus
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
            "yes_bid_size_fp": "7.25",
            "yes_ask_size_fp": "8.50",
            "volume_fp": "123.5",
            "liquidity_dollars": "456.7",
            "status": "active",
            "updated_time": "2026-07-30T20:00:00Z",
            "settlement_ts": "2026-08-01T00:00:00Z",
            "settlement_value_dollars": "1.0000",
            "result": "yes",
        }
    )

    assert market.price_snapshot is not None
    assert market.price_snapshot.yes_bid == 0.41
    assert market.price_snapshot.yes_ask == 0.44
    assert market.price_snapshot.yes_bid_size == 7.25
    assert market.price_snapshot.yes_ask_size == 8.5
    assert market.price_snapshot.volume == 123.5
    assert market.price_snapshot.liquidity is None
    assert market.status is MarketStatus.ACTIVE
    assert market.updated_time is not None
    assert market.settlement_ts is not None
    assert market.settlement_value == 1.0
    assert market.result == "yes"


def test_parse_fixed_point_orderbook_preserves_fractional_levels() -> None:
    orderbook = parse_kalshi_orderbook(
        {
            "orderbook_fp": {
                "yes_dollars": [["0.4100", "2.50"], ["0.4200", "3.75"]],
                "no_dollars": [["0.5500", "4.25"]],
            },
            "orderbook": {"yes": [[99, 1000]], "no": [[99, 1000]]},
        }
    )

    assert [(level.price, level.quantity) for level in orderbook.yes_bids] == [
        (0.41, 2.5),
        (0.42, 3.75),
    ]
    assert [(level.price, level.quantity) for level in orderbook.no_bids] == [
        (0.55, 4.25)
    ]


def test_legacy_prices_are_always_integral_cents() -> None:
    market = parse_kalshi_market(
        {
            "ticker": "KXABC-26DEC31-T1",
            "title": "Will the event happen?",
            "yes_bid": 1,
            "yes_ask": 2,
        }
    )
    orderbook = parse_kalshi_orderbook(
        {"orderbook": {"yes": [[1, 4]], "no": [[99, 3]]}}
    )

    assert market.price_snapshot is not None
    assert market.price_snapshot.yes_bid == 0.01
    assert market.price_snapshot.yes_ask == 0.02
    assert orderbook.yes_bids[0].price == 0.01


def test_legacy_prices_reject_ambiguous_fractional_cents() -> None:
    with pytest.raises(KalshiClientError, match="integral cents"):
        parse_kalshi_market(
            {
                "ticker": "KXABC-26DEC31-T1",
                "title": "Will the event happen?",
                "yes_bid": 1.01,
            }
        )

    with pytest.raises(KalshiClientError, match="integral cents"):
        parse_kalshi_orderbook({"orderbook": {"yes": [[1.01, 4]]}})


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
