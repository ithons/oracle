from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import Engine, create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.migrations import migrate_schema


def create_db_engine(url: str, *, echo: bool = False) -> Engine:
    _ensure_sqlite_parent(url)
    engine = create_engine(url, echo=echo, future=True)
    _configure_sqlite_foreign_keys(engine)
    return engine


def create_schema(engine: Engine) -> None:
    _configure_sqlite_foreign_keys(engine)
    with engine.begin() as connection:
        if engine.dialect.name == "sqlite":
            connection.exec_driver_sql("PRAGMA foreign_keys=ON")
        migrate_schema(connection)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    _configure_sqlite_foreign_keys(engine)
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


def _ensure_sqlite_parent(url: str) -> None:
    parsed = make_url(url)
    if not parsed.drivername.startswith("sqlite"):
        return
    database = parsed.database
    if database is None or database in {"", ":memory:"}:
        return
    Path(database).parent.mkdir(parents=True, exist_ok=True)


def _configure_sqlite_foreign_keys(engine: Engine) -> None:
    if engine.dialect.name != "sqlite":
        return
    if event.contains(engine, "connect", _enable_sqlite_foreign_keys):
        return
    event.listen(engine, "connect", _enable_sqlite_foreign_keys)


def _enable_sqlite_foreign_keys(
    dbapi_connection: DBAPIConnection,
    _: object,
) -> None:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute("PRAGMA foreign_keys=ON")
    finally:
        cursor.close()
