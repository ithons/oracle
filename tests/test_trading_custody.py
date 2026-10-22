from __future__ import annotations

from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from oracle.persistence.blob_store import BlobStore
from oracle.persistence.browser_events import TradingEventRepository
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.order_repositories import OrderRepository
from oracle.persistence.session import create_schema
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.trading.paper import PaperBroker
from oracle.trading.schemas import OutcomeSide
from oracle.trading.universe import build_contract_version
from tests.test_paper_broker import (
    _NOW,
    FakePaperMarketClient,
    ManualPaperClock,
    _book,
    _intent,
    _market,
    _seed_order_parents,
)
from tests.test_trading_foundations import _transaction


def _codes(engine: Engine, tmp_path: Path) -> set[str]:
    audit = audit_store(
        engine,
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    return {finding.code for finding in audit.findings}


def _drop_update_triggers(engine: Engine, table: str) -> None:
    with engine.begin() as connection:
        names = connection.exec_driver_sql(
            "SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ? "
            "AND sql LIKE '%BEFORE UPDATE%'",
            (table,),
        ).scalars()
        for name in tuple(names):
            connection.exec_driver_sql(f'DROP TRIGGER "{name}"')


def test_audit_recomputes_ledger_transaction_hashes(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        TradingLedgerRepository(session).append(
            _transaction("audited-ledger", sequence=1, previous_hash=None)
        )
    assert "ledger_transaction_hash_mismatch" not in _codes(engine, tmp_path)

    _drop_update_triggers(engine, "ledger_postings")
    with engine.begin() as connection:
        connection.exec_driver_sql("UPDATE ledger_postings SET reference_id = 'forged-fill'")

    assert "ledger_transaction_hash_mismatch" in _codes(engine, tmp_path)


def test_audit_verifies_the_trading_event_chain(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        events = TradingEventRepository(session)
        for version in (1, 2):
            events.append(
                topic="orders",
                resource_type="order",
                resource_id="order-1",
                resource_version=version,
                payload={"version": version},
            )
    codes = _codes(engine, tmp_path)
    assert not {"trading_event_hash_mismatch", "trading_event_chain_invalid"} & codes

    _drop_update_triggers(engine, "trading_events")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "UPDATE trading_events SET payload = '{\"version\": 9}' WHERE sequence = 1"
        )

    assert "trading_event_hash_mismatch" in _codes(engine, tmp_path)


async def test_audit_verifies_order_event_hash_chains(tmp_path: Path) -> None:
    market = _market()
    broker = PaperBroker(
        market_client=FakePaperMarketClient(market, _book(no=[["0.6000", "0.50"]])),
        clock=ManualPaperClock(),
        risk_is_approved=lambda: True,
    )
    result = await broker.execute(
        _intent(OutcomeSide.YES, quantity=100, limit=4_000),
        expected_contract_hash=build_contract_version(market, observed_at=_NOW).content_hash,
    )
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        _seed_order_parents(session, market)
        OrderRepository(session).persist_execution(result)
    codes = _codes(engine, tmp_path)
    assert not {"order_event_hash_mismatch", "order_event_chain_invalid"} & codes

    _drop_update_triggers(engine, "order_events")
    with engine.begin() as connection:
        connection.exec_driver_sql("UPDATE order_events SET detail = 'forged' WHERE sequence = 1")

    assert "order_event_hash_mismatch" in _codes(engine, tmp_path)
