from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from sqlalchemy import Connection, inspect, text

from oracle.persistence import migrations
from oracle.persistence.migrations import (
    MIGRATIONS,
    Migration,
    SchemaMigrationError,
    current_schema_version,
)
from oracle.persistence.session import SQLITE_BUSY_TIMEOUT_MS, create_db_engine, create_schema


def _database_url(path: Path) -> str:
    return f"sqlite+pysqlite:///{path}"


def _failing_migration(connection: Connection) -> None:
    connection.exec_driver_sql("CREATE TABLE half_applied (id INTEGER PRIMARY KEY)")
    raise RuntimeError("migration failed after DDL")


def _with_failing_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    failing = Migration(MIGRATIONS[-1].version + 1, "failing_test_migration", _failing_migration)
    monkeypatch.setattr(migrations, "MIGRATIONS", (*MIGRATIONS, failing))


def test_file_engines_use_wal_and_a_long_busy_timeout(tmp_path: Path) -> None:
    engine = create_db_engine(_database_url(tmp_path / "oracle.sqlite3"))
    with engine.connect() as connection:
        journal_mode = connection.exec_driver_sql("PRAGMA journal_mode").scalar_one()
        busy_timeout = connection.exec_driver_sql("PRAGMA busy_timeout").scalar_one()
        foreign_keys = connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one()
    engine.dispose()

    assert journal_mode == "wal"
    assert busy_timeout == SQLITE_BUSY_TIMEOUT_MS
    assert foreign_keys == 1


def test_open_read_snapshot_does_not_block_writer(tmp_path: Path) -> None:
    database = tmp_path / "oracle.sqlite3"
    engine = create_db_engine(_database_url(database))
    with engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE t (id INTEGER PRIMARY KEY)")
    reader = sqlite3.connect(database, isolation_level=None)
    try:
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM t").fetchone()
        with engine.begin() as connection:
            connection.exec_driver_sql("INSERT INTO t (id) VALUES (1)")
        assert reader.execute("SELECT count(*) FROM t").fetchone() == (0,)
        reader.execute("COMMIT")
    finally:
        reader.close()
        engine.dispose()


def test_failing_migration_on_fresh_store_leaves_no_tables(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _with_failing_migration(monkeypatch)
    engine = create_db_engine(_database_url(tmp_path / "oracle.sqlite3"))

    with pytest.raises(RuntimeError, match="migration failed after DDL"):
        create_schema(engine)

    with engine.connect() as connection:
        assert inspect(connection).get_table_names() == []
        assert connection.exec_driver_sql("PRAGMA foreign_keys").scalar_one() == 1
    engine.dispose()


def test_failing_migration_on_current_store_leaves_schema_unchanged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_db_engine(_database_url(tmp_path / "oracle.sqlite3"))
    create_schema(engine)
    with engine.connect() as connection:
        before = connection.execute(
            text("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
        ).all()

    _with_failing_migration(monkeypatch)
    with pytest.raises(RuntimeError, match="migration failed after DDL"):
        create_schema(engine)

    with engine.connect() as connection:
        after = connection.execute(
            text("SELECT type, name, sql FROM sqlite_master ORDER BY type, name")
        ).all()
        assert current_schema_version(connection) == MIGRATIONS[-1].version
    engine.dispose()
    assert after == before


def test_current_store_still_rejects_unknown_recorded_versions(tmp_path: Path) -> None:
    engine = create_db_engine(_database_url(tmp_path / "oracle.sqlite3"))
    create_schema(engine)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "INSERT INTO schema_migrations (version, name, applied_at) "
            "VALUES (999, 'from_the_future', '2026-10-22 00:00:00')"
        )

    with pytest.raises(SchemaMigrationError, match="unknown schema versions"):
        create_schema(engine)
    engine.dispose()
