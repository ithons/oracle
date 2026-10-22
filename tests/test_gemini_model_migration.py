from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, HISTORICAL_GEMINI_MODELS
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderName,
    ProviderOperation,
    RedactedProviderStartMetadata,
    build_crash_recovery_receipt,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.models import OperationKind, ProviderAttemptRow
from oracle.persistence.provider_receipts import (
    ProviderAttemptReceiptRepository,
    ProviderPaidWorkAuthorizationError,
    _start_values,
)
from oracle.persistence.repositories import ForecastRunRepository, OperationRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)

_RETIRED_MODEL = "gemini-3.6-flash"
_BASE_TIME = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
_V22_SHAPE = (
    "AND model IN ('gemini-3.6-flash', 'gemini-3.8-flash') "
    "AND authorized_firecrawl_credit_estimate IS NULL "
    "AND authorized_firecrawl_credit_limit IS NULL) OR "
    "(provider = 'firecrawl' AND model IS NULL "
    "AND authorized_request_limit = 1 "
    "AND provider_operation IN ('search', 'scrape') "
    "AND authorized_firecrawl_credit_estimate >= 1 "
    "AND authorized_firecrawl_credit_limit >= authorized_firecrawl_credit_estimate)"
)
_V21_SHAPE = (
    "AND model = 'gemini-3.6-flash' "
    "AND authorized_firecrawl_credit_estimate IS NULL "
    "AND authorized_firecrawl_credit_limit IS NULL) OR "
    "(provider = 'firecrawl' AND model IS NULL "
    "AND authorized_request_limit = 1 AND ("
    "(provider_operation = 'search' "
    "AND authorized_firecrawl_credit_estimate = 2 "
    "AND authorized_firecrawl_credit_limit = 2) OR "
    "(provider_operation = 'scrape' "
    "AND authorized_firecrawl_credit_estimate = 1 "
    "AND authorized_firecrawl_credit_limit = 1)))"
)


def test_current_model_is_authorized_and_retired_model_stays_historical() -> None:
    assert GEMINI_MODEL == "gemini-3.8-flash"
    assert set(HISTORICAL_GEMINI_MODELS) == {_RETIRED_MODEL, GEMINI_MODEL}


def test_version_twenty_one_store_upgrades_and_keeps_historical_attempts(
    tmp_path: Path,
) -> None:
    database = tmp_path / "oracle.sqlite3"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    factory = create_session_factory(engine)
    _downgrade_provider_attempts_to_v21(engine, database)
    historical = _vertex_start("historical-3.6", model=_RETIRED_MODEL)
    _authorize(factory, historical, model=_RETIRED_MODEL)
    with session_scope(factory) as session:
        session.add(ProviderAttemptRow(**_start_values(historical)))
    _assert_v21_check_rejects_current_model(database)

    create_schema(engine)

    with engine.connect() as connection:
        assert current_schema_version(connection) == MIGRATIONS[-1].version
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        assert repository.list_open_starts() == (historical,)
        repository.append_terminal(
            build_crash_recovery_receipt(
                historical,
                detected_at=historical.recorded_at + timedelta(minutes=1),
            )
        )
        OperationRepository(session).mark_failed(
            historical.owner_operation_id,
            error_type="WorkerCrash",
            error_message="worker restarted before the provider attempt finished",
            failed_at=historical.recorded_at + timedelta(minutes=1),
        )
    current = _vertex_start("current-3.8", model=GEMINI_MODEL, offset_seconds=60)
    _authorize(factory, current, model=GEMINI_MODEL)
    with session_scope(factory) as session:
        repository = ProviderAttemptReceiptRepository(session)
        assert repository.reserve_start(current).created
        records = repository.list_records(snapshot_at=_BASE_TIME + timedelta(hours=1))
    assert {record.start.model for record in records} == {_RETIRED_MODEL, GEMINI_MODEL}
    audit = audit_store(
        engine,
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    engine.dispose()
    assert audit.ok, audit.findings


def test_new_starts_cannot_use_the_retired_model() -> None:
    engine = create_db_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    retired = _vertex_start("retired-reservation", model=_RETIRED_MODEL)
    _authorize(factory, retired, model=_RETIRED_MODEL)

    with (
        pytest.raises(
            ProviderPaidWorkAuthorizationError,
            match=r"must be authorized for gemini-3\.8-flash",
        ),
        session_scope(factory) as session,
    ):
        ProviderAttemptReceiptRepository(session).reserve_start(retired)


def _downgrade_provider_attempts_to_v21(engine: Engine, database: Path) -> None:
    engine.dispose()
    connection = sqlite3.connect(database, isolation_level=None)
    try:
        current = connection.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'provider_attempts'"
        ).fetchone()[0]
        assert _V22_SHAPE in current
        dependents = connection.execute(
            "SELECT type, name, sql FROM sqlite_master WHERE tbl_name = 'provider_attempts' "
            "AND type IN ('index', 'trigger') AND sql IS NOT NULL"
        ).fetchall()
        connection.execute("PRAGMA foreign_keys=OFF")
        connection.execute("BEGIN IMMEDIATE")
        for kind, name, _ in dependents:
            connection.execute(f'DROP {kind.upper()} "{name}"')
        connection.execute("PRAGMA legacy_alter_table=ON")
        connection.execute("ALTER TABLE provider_attempts RENAME TO provider_attempts_v22")
        connection.execute(current.replace(_V22_SHAPE, _V21_SHAPE))
        connection.execute("INSERT INTO provider_attempts SELECT * FROM provider_attempts_v22")
        connection.execute("DROP TABLE provider_attempts_v22")
        for _, _, sql in dependents:
            connection.execute(sql)
        connection.execute("DELETE FROM schema_migrations WHERE version >= 23")
        connection.execute("COMMIT")
    finally:
        connection.close()


def _assert_v21_check_rejects_current_model(database: Path) -> None:
    connection = sqlite3.connect(database, isolation_level=None)
    try:
        connection.execute("BEGIN")
        # Duplicate-guard triggers would fire first; drop them inside a rolled-back probe.
        connection.execute('DROP TRIGGER "trg_provider_attempts_duplicate_conflict"')
        connection.execute('DROP TRIGGER "trg_provider_attempts_duplicate_identical"')
        columns = [
            str(row[1]) for row in connection.execute("PRAGMA table_info(provider_attempts)")
        ]
        selected = ", ".join(
            f"'{GEMINI_MODEL}'" if column == "model" else column for column in columns
        )
        with pytest.raises(sqlite3.IntegrityError, match="ck_provider_attempt_provider_shape"):
            connection.execute(
                f"INSERT INTO provider_attempts SELECT {selected} FROM provider_attempts"
            )
    finally:
        connection.execute("ROLLBACK")
        connection.close()


def _vertex_start(
    idempotency_key: str,
    *,
    model: str,
    offset_seconds: int = 0,
) -> ProviderAttemptStart:
    authorized_at = _BASE_TIME + timedelta(seconds=offset_seconds)
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    return ProviderAttemptStart(
        identity=identity,
        owner_operation_id=f"op_{identity.idempotency_key_hash[:40]}",
        run_id=f"run_{identity.idempotency_key_hash[:40]}",
        provider=ProviderName.VERTEX,
        model=model,
        provider_operation=ProviderOperation.GENERATE_CONTENT,
        authorization=ProviderAuthorization(
            scope_hash=sha256_json({"authorization": idempotency_key}),
            request_limit=3,
        ),
        authorized_at=authorized_at,
        started_at=authorized_at,
        recorded_at=authorized_at,
        metadata=RedactedProviderStartMetadata(region="global", thinking_level="high"),
    )


def _authorize(
    factory: sessionmaker[Session],
    start: ProviderAttemptStart,
    *,
    model: str,
) -> None:
    market_ticker = "KXAUTH-26DEC31-T1"
    request: dict[str, JsonValue] = {
        "market": market_ticker,
        "authorization_fingerprint": start.authorization.scope_hash,
        "provider": "vertex",
        "model": model,
        "thinking_level": "high",
        "max_retries": start.authorization.request_limit - 1,
        "gemini_call_ceiling": 26,
        "gemini_provider_request_ceiling": 100,
        "firecrawl_search_request_ceiling": 4,
        "firecrawl_scrape_request_ceiling": 6,
        "firecrawl_credit_ceiling": 14,
        "uses_live_gemini": True,
        "uses_firecrawl": True,
        "uses_network": True,
        "live_cost_confirmed": True,
        "confirmation_generation": 1,
    }
    with session_scope(factory) as session:
        ForecastRunRepository(session).start_run(
            run_id=start.run_id,
            requested_market=market_ticker,
            config_hash="a" * 64,
            started_at=start.authorized_at,
        )
        operations = OperationRepository(session)
        operations.submit(
            operation_id=start.owner_operation_id,
            kind=OperationKind.FORECAST,
            idempotency_key=f"authorize-{start.identity.idempotency_key_hash}",
            request=request,
            run_id=start.run_id,
            created_at=start.authorized_at,
        )
        claimed = operations.claim_next(started_at=start.authorized_at)
        assert claimed is not None
