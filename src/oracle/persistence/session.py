from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import Connection, Engine, create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import DBAPIConnection, DBAPICursor
from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.migrations import (
    SchemaMigrationError,
    has_pending_migrations,
    migrate_schema,
)

SQLITE_BUSY_TIMEOUT_MS = 30_000

logger = logging.getLogger(__name__)


def create_db_engine(url: str, *, echo: bool = False) -> Engine:
    _ensure_sqlite_parent(url)
    connect_args: dict[str, object] = (
        {"timeout": SQLITE_BUSY_TIMEOUT_MS / 1000} if _is_sqlite_url(url) else {}
    )
    engine = create_engine(url, echo=echo, future=True, connect_args=connect_args)
    _configure_sqlite_connections(engine)
    return engine


def create_schema(engine: Engine) -> None:
    _configure_sqlite_connections(engine)
    if engine.dialect.name != "sqlite":
        with engine.begin() as connection:
            migrate_schema(connection)
        return
    with engine.connect() as connection:
        _migrate_sqlite_atomically(connection)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    _configure_sqlite_connections(engine)
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


@contextmanager
def session_scope(factory: sessionmaker[Session]) -> Iterator[Session]:
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def _migrate_sqlite_atomically(connection: Connection) -> None:
    # pysqlite autocommits DDL outside an explicit BEGIN, and SQLite ignores
    # foreign_keys changes inside a transaction, so both happen here by hand.
    # Table rebuilds need foreign keys off; the before/after check keeps the
    # guarantee that no migration introduces a dangling reference.
    driver = connection.connection.driver_connection
    if driver is None or getattr(driver, "in_transaction", True):
        raise SchemaMigrationError("schema migration requires an idle SQLite connection")
    if not has_pending_migrations(connection):
        # Validate the recorded history without taking a write lock.
        migrate_schema(connection)
        return
    connection.exec_driver_sql("PRAGMA foreign_keys=OFF")
    try:
        connection.exec_driver_sql("BEGIN IMMEDIATE")
        try:
            before = _foreign_key_violations(connection)
            migrate_schema(connection)
            _require_no_new_violations(before, _foreign_key_violations(connection))
        except BaseException:
            connection.exec_driver_sql("ROLLBACK")
            raise
        connection.exec_driver_sql("COMMIT")
    finally:
        connection.exec_driver_sql("PRAGMA foreign_keys=ON")


def _foreign_key_violations(connection: Connection) -> frozenset[tuple[object, ...]]:
    rows = connection.exec_driver_sql("PRAGMA foreign_key_check").fetchall()
    return frozenset(tuple(row) for row in rows)


def _require_no_new_violations(
    before: frozenset[tuple[object, ...]],
    after: frozenset[tuple[object, ...]],
) -> None:
    introduced = after - before
    if introduced:
        tables = ", ".join(sorted({str(row[0]) for row in introduced}))
        raise SchemaMigrationError(f"schema migration broke foreign keys in: {tables}")


def _is_sqlite_url(url: str) -> bool:
    return make_url(url).drivername.startswith("sqlite")


def _ensure_sqlite_parent(url: str) -> None:
    parsed = make_url(url)
    if not parsed.drivername.startswith("sqlite"):
        return
    database = parsed.database
    if database is None or database in {"", ":memory:"}:
        return
    Path(database).parent.mkdir(parents=True, exist_ok=True)


def _configure_sqlite_connections(engine: Engine) -> None:
    if engine.dialect.name != "sqlite":
        return
    if event.contains(engine, "connect", _configure_sqlite_connection):
        return
    event.listen(engine, "connect", _configure_sqlite_connection)


def _configure_sqlite_connection(
    dbapi_connection: DBAPIConnection,
    _: object,
) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        _enable_wal(cursor)
    finally:
        cursor.close()


def _enable_wal(cursor: DBAPICursor) -> None:
    # WAL lets readers (custody audits, API reads) coexist with supervisor writes.
    cursor.execute("PRAGMA journal_mode")
    row = cursor.fetchone()
    current = str(row[0]).lower() if row else ""
    if current in {"wal", "memory"}:
        return
    try:
        cursor.execute("PRAGMA journal_mode=WAL")
    except sqlite3.OperationalError as exc:
        logger.warning("SQLite connection stays in %s journal mode: %s", current, exc)
