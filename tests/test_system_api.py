from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import Engine, create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

import oracle.api.system_routes as system_routes
from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import GEMINI_MODEL, DatabaseSettings, Settings, load_settings
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderErrorCode,
    ProviderFinishReason,
    ProviderName,
    ProviderObservedUsage,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderStartMetadata,
    RedactedProviderTerminalMetadata,
    provider_attempt_start_hash,
)
from oracle.persistence.models import OperationKind
from oracle.persistence.provider_receipts import ProviderAttemptReceiptRepository
from oracle.persistence.repositories import ForecastRunRepository, OperationRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)

_CSRF_TOKEN = "system-api-test-csrf"


def test_provider_attempts_are_filterable_paginated_and_summarized(
    tmp_path: Path,
) -> None:
    engine, factory = _memory_store()
    settings = _settings(database_url="sqlite+pysqlite:///:memory:", tmp_path=tmp_path)

    with _client(factory, settings) as client:
        base_time = utc_now() - timedelta(hours=1)
        vertex = _vertex_start("system-vertex", base_time=base_time)
        estimated = _firecrawl_start(
            "system-estimated",
            base_time=base_time + timedelta(minutes=1),
            owner=vertex,
        )
        opened = _firecrawl_start(
            "system-open",
            base_time=base_time + timedelta(minutes=2),
            owner=vertex,
        )
        _authorize_attempts(factory, vertex)
        with session_scope(factory) as session:
            repository = ProviderAttemptReceiptRepository(session)
            repository.reserve_start(vertex)
            repository.append_terminal(_vertex_terminal(vertex))
            repository.reserve_start(estimated)
            repository.append_terminal(_estimated_firecrawl_terminal(estimated))
            repository.reserve_start(opened)

        first = client.get("/api/v1/providers/attempts", params={"limit": 2})

        assert first.status_code == 200
        first_payload = first.json()
        assert first_payload["total"] == 3
        assert first_payload["limit"] == 2
        assert [item["id"] for item in first_payload["attempts"]] == [
            opened.identity.attempt_id,
            estimated.identity.attempt_id,
        ]
        snapshot_at = first_payload["snapshot_at"]

        late = _firecrawl_start(
            "system-late",
            base_time=datetime.fromisoformat(snapshot_at) + timedelta(seconds=1),
            owner=vertex,
        )
        with session_scope(factory) as session:
            ProviderAttemptReceiptRepository(session).reserve_start(late)

        second = client.get(
            "/api/v1/providers/attempts",
            params={"limit": 2, "offset": 2, "snapshot_at": snapshot_at},
        )
        firecrawl = client.get(
            "/api/v1/providers/attempts",
            params={"provider": "firecrawl", "snapshot_at": snapshot_at},
        )
        open_only = client.get(
            "/api/v1/providers/attempts",
            params={"terminal_status": "open", "snapshot_at": snapshot_at},
        )
        estimated_only = client.get(
            "/api/v1/providers/attempts",
            params={"usage_status": "estimated", "snapshot_at": snapshot_at},
        )
        possible_breach = client.get(
            "/api/v1/providers/attempts",
            params={"breach_status": "possible", "snapshot_at": snapshot_at},
        )
        correlated = client.get(
            "/api/v1/providers/attempts",
            params={
                "operation_id": vertex.owner_operation_id,
                "run_id": vertex.run_id,
                "snapshot_at": snapshot_at,
            },
        )
        summary = client.get("/api/v1/providers/summary")

    assert second.status_code == 200
    assert second.json()["total"] == 3
    assert [item["id"] for item in second.json()["attempts"]] == [
        vertex.identity.attempt_id
    ]
    assert second.json()["attempts"][0]["served_model"] == GEMINI_MODEL
    assert firecrawl.status_code == 200
    assert firecrawl.json()["total"] == 2
    assert all(item["served_model"] is None for item in firecrawl.json()["attempts"])
    assert open_only.status_code == 200
    assert [item["id"] for item in open_only.json()["attempts"]] == [
        opened.identity.attempt_id
    ]
    assert estimated_only.status_code == 200
    assert estimated_only.json()["attempts"][0]["usage_status"] == "estimated"
    assert possible_breach.status_code == 200
    assert [item["id"] for item in possible_breach.json()["attempts"]] == [
        opened.identity.attempt_id
    ]
    assert correlated.status_code == 200
    assert correlated.json()["total"] == 3

    assert summary.status_code == 200
    payload = summary.json()
    assert payload["total_attempts"] == 3
    assert payload["open_attempts"] == 1
    assert payload["terminal_attempts"] == 2
    assert payload["usage"] == {"exact": 1, "estimated": 1, "incomplete": 0}
    assert payload["breaches"] == {"possible": 1, "confirmed": 0}
    assert payload["requests"] == {"minimum": 3, "maximum": None}
    assert payload["gemini_total_tokens"] == 140
    assert payload["firecrawl"] == {
        "reported_credits": 0,
        "estimated_credits": 1,
        "unresolved_credits_min": 1,
        "unresolved_credits_max": None,
    }
    response_text = first.text
    assert "authorization_scope_hash" not in response_text
    assert "idempotency_key_hash" not in response_text
    assert "metadata_json" not in response_text
    engine.dispose()


def test_provider_attempt_api_rejects_corrupt_journal_rows(tmp_path: Path) -> None:
    engine, factory = _memory_store()
    settings = _settings(database_url="sqlite+pysqlite:///:memory:", tmp_path=tmp_path)

    with _client(factory, settings) as client:
        attempt = _vertex_start(
            "system-corruption",
            base_time=utc_now() - timedelta(hours=1),
        )
        _authorize_attempts(factory, attempt)
        with session_scope(factory) as session:
            ProviderAttemptReceiptRepository(session).reserve_start(attempt)
        with engine.begin() as connection:
            connection.exec_driver_sql("DROP TRIGGER trg_provider_attempts_no_update")
            connection.exec_driver_sql(
                "UPDATE provider_attempts SET start_hash = ? WHERE attempt_id = ?",
                ("0" * 64, attempt.identity.attempt_id),
            )

        listed = client.get("/api/v1/providers/attempts")
        summary = client.get("/api/v1/providers/summary")

    assert listed.status_code == 409
    assert listed.json() == {
        "detail": "Stored provider attempt records failed integrity validation."
    }
    assert summary.status_code == 409
    assert summary.json() == {
        "detail": "Provider usage could not be verified from the attempt journal."
    }
    engine.dispose()


def test_historical_provider_snapshot_ignores_a_future_corrupt_terminal(
    tmp_path: Path,
) -> None:
    engine, factory = _memory_store()
    settings = _settings(database_url="sqlite+pysqlite:///:memory:", tmp_path=tmp_path)

    with _client(factory, settings) as client:
        snapshot_at = utc_now()
        attempt = _vertex_start(
            "system-future-terminal",
            base_time=snapshot_at - timedelta(hours=1),
        )
        _authorize_attempts(factory, attempt)
        with session_scope(factory) as session:
            repository = ProviderAttemptReceiptRepository(session)
            repository.reserve_start(attempt)
            repository.append_terminal(
                _vertex_terminal(
                    attempt,
                    recorded_at=snapshot_at + timedelta(hours=1),
                )
            )
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "DROP TRIGGER trg_provider_attempt_receipts_no_update"
            )
            connection.exec_driver_sql(
                "UPDATE provider_attempt_receipts SET receipt_hash = ? "
                "WHERE attempt_id = ?",
                ("0" * 64, attempt.identity.attempt_id),
            )

        response = client.get(
            "/api/v1/providers/attempts",
            params={"snapshot_at": snapshot_at.isoformat()},
        )

    assert response.status_code == 200
    assert response.json()["total"] == 1
    payload = response.json()["attempts"][0]
    assert payload["terminal_status"] is None
    assert payload["usage_status"] is None
    assert payload["served_model"] is None
    assert payload["breach_status"] == "possible"
    engine.dispose()


def test_provider_summary_does_not_fold_incomplete_tokens_into_known_total(
    tmp_path: Path,
) -> None:
    engine, factory = _memory_store()
    settings = _settings(database_url="sqlite+pysqlite:///:memory:", tmp_path=tmp_path)

    with _client(factory, settings) as client:
        attempt = _vertex_start(
            "system-incomplete-tokens",
            base_time=utc_now() - timedelta(hours=1),
        )
        _authorize_attempts(factory, attempt)
        with session_scope(factory) as session:
            repository = ProviderAttemptReceiptRepository(session)
            repository.reserve_start(attempt)
            repository.append_terminal(_incomplete_vertex_terminal(attempt))

        response = client.get("/api/v1/providers/summary")

    assert response.status_code == 200
    payload = response.json()
    assert payload["usage"] == {"exact": 0, "estimated": 0, "incomplete": 1}
    assert payload["gemini_total_tokens"] == 0
    assert payload["requests"] == {"minimum": 1, "maximum": 3}
    engine.dispose()


def test_custody_audits_and_backup_mutations_are_verified_and_protected(
    tmp_path: Path,
) -> None:
    database = tmp_path / "oracle.sqlite3"
    blob_root = tmp_path / "blobs"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    factory = create_session_factory(engine)
    settings = _settings(
        database_url=f"sqlite+pysqlite:///{database}",
        tmp_path=tmp_path,
        blob_root=blob_root,
    )

    with _client(factory, settings) as client:
        audit = client.get("/api/v1/system/custody")
        empty = client.get("/api/v1/system/backups")
        blocked = client.post("/api/v1/system/backups", json={})
        created = client.post(
            "/api/v1/system/backups",
            json={},
            headers=_mutation_headers(),
        )
        listed = client.get("/api/v1/system/backups")

        backup_name = created.json()["backup"]["name"]
        backup_path = database.parent / "backups" / backup_name
        backup_path.write_bytes(b"not a backup")
        corrupt = client.get("/api/v1/system/backups")

    assert audit.status_code == 200
    audit_payload = audit.json()
    assert audit_payload["ok"]
    assert audit_payload["database"]["schema_version"] is not None
    assert audit_payload["database"]["byte_count"] == database.stat().st_size
    assert audit_payload["database"]["table_count"] > 0
    assert "hash.provider-attempt-journal.v2" in audit_payload["integrity_checks"]
    assert str(tmp_path) not in audit.text

    assert empty.status_code == 200
    assert empty.json() == {"backups": [], "total": 0}
    assert blocked.status_code == 403
    assert created.status_code == 201
    created_backup = created.json()["backup"]
    assert created_backup["name"].endswith(".oracle-backup")
    assert created_backup["audit_ok"]
    assert created_backup["artifact_count"] == 0
    assert str(tmp_path) not in created.text

    assert listed.status_code == 200
    assert listed.json()["total"] == 1
    assert listed.json()["backups"][0]["name"] == created_backup["name"]
    assert listed.json()["backups"][0]["database_sha256"] == (
        created_backup["database_sha256"]
    )
    assert corrupt.status_code == 409
    assert corrupt.json() == {"detail": "Local backup verification failed."}
    engine.dispose()


def test_backup_directory_limit_returns_a_safe_conflict(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    database = tmp_path / "oracle.sqlite3"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    factory = create_session_factory(engine)
    settings = _settings(
        database_url=f"sqlite+pysqlite:///{database}",
        tmp_path=tmp_path,
    )
    backup_directory = database.parent / "backups"
    backup_directory.mkdir()
    (backup_directory / "one.txt").write_text("one", encoding="utf-8")
    (backup_directory / "two.txt").write_text("two", encoding="utf-8")
    monkeypatch.setattr(system_routes, "MAX_BACKUP_DIRECTORY_ENTRIES", 1)

    with _client(factory, settings) as client:
        response = client.get("/api/v1/system/backups")

    assert response.status_code == 409
    assert response.json() == {"detail": "Local backup verification failed."}
    assert str(tmp_path) not in response.text
    engine.dispose()


def test_backup_creation_refuses_to_publish_past_the_listing_cap(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    database = tmp_path / "oracle.sqlite3"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    factory = create_session_factory(engine)
    settings = _settings(
        database_url=f"sqlite+pysqlite:///{database}",
        tmp_path=tmp_path,
    )
    monkeypatch.setattr(system_routes, "MAX_LOCAL_BACKUPS", 1)

    with _client(factory, settings) as client:
        first = client.post(
            "/api/v1/system/backups",
            json={},
            headers=_mutation_headers(),
        )
        blocked = client.post(
            "/api/v1/system/backups",
            json={},
            headers=_mutation_headers(),
        )
        listed = client.get("/api/v1/system/backups")

    assert first.status_code == 201
    assert blocked.status_code == 409
    assert blocked.json() == {
        "detail": "A verified local backup could not be created."
    }
    assert listed.status_code == 200
    assert listed.json()["total"] == 1
    assert len(tuple((database.parent / "backups").glob("*.oracle-backup"))) == 1
    engine.dispose()


def test_backup_mutation_requires_same_origin_json_and_csrf(tmp_path: Path) -> None:
    database = tmp_path / "oracle.sqlite3"
    engine = create_db_engine(f"sqlite+pysqlite:///{database}")
    create_schema(engine)
    factory = create_session_factory(engine)
    settings = _settings(
        database_url=f"sqlite+pysqlite:///{database}",
        tmp_path=tmp_path,
    )

    with _client(factory, settings) as client:
        wrong_type = client.post(
            "/api/v1/system/backups",
            content="{}",
            headers={**_mutation_headers(), "Content-Type": "text/plain"},
        )
        wrong_origin = client.post(
            "/api/v1/system/backups",
            json={},
            headers={**_mutation_headers(), "Origin": "http://attacker.example"},
        )
        wrong_token = client.post(
            "/api/v1/system/backups",
            json={},
            headers={**_mutation_headers(), "X-CSRF-Token": "wrong"},
        )

    assert wrong_type.status_code == 403
    assert wrong_origin.status_code == 403
    assert wrong_token.status_code == 403
    assert not (database.parent / "backups").exists()
    engine.dispose()


def _client(
    factory: sessionmaker[Session],
    settings: Settings,
) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=settings,
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token=_CSRF_TOKEN,
            ),
        ),
        base_url="http://testserver",
    )


def _memory_store() -> tuple[Engine, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return engine, create_session_factory(engine)


def _settings(
    *,
    database_url: str,
    tmp_path: Path,
    blob_root: Path | None = None,
) -> Settings:
    settings = load_settings()
    return settings.model_copy(
        update={
            "database": DatabaseSettings(url=database_url),
            "storage": settings.storage.model_copy(
                update={"blob_dir": blob_root or tmp_path / "blobs"}
            ),
            "tools": settings.tools.model_copy(
                update={"live_api_enabled": False, "live_web_enabled": False}
            ),
            "llm": settings.llm.model_copy(update={"vertex_project": None}),
        }
    )


def _mutation_headers() -> dict[str, str]:
    return {
        "Origin": "http://testserver",
        "Sec-Fetch-Site": "same-origin",
        "X-CSRF-Token": _CSRF_TOKEN,
    }


def _vertex_start(
    idempotency_key: str,
    *,
    base_time: datetime,
) -> ProviderAttemptStart:
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    return ProviderAttemptStart(
        identity=identity,
        owner_operation_id=f"op_{identity.idempotency_key_hash[:40]}",
        run_id=f"run_{identity.idempotency_key_hash[:40]}",
        provider=ProviderName.VERTEX,
        model=GEMINI_MODEL,
        provider_operation=ProviderOperation.GENERATE_CONTENT,
        authorization=ProviderAuthorization(
            scope_hash=sha256_json({"authorization": idempotency_key}),
            request_limit=3,
        ),
        authorized_at=base_time,
        started_at=base_time + timedelta(seconds=1),
        recorded_at=base_time + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(
            region="global",
            thinking_level="high",
        ),
    )


def _firecrawl_start(
    idempotency_key: str,
    *,
    base_time: datetime,
    owner: ProviderAttemptStart,
) -> ProviderAttemptStart:
    identity = ProviderAttemptIdentity.from_idempotency_key(idempotency_key)
    return ProviderAttemptStart(
        identity=identity,
        owner_operation_id=owner.owner_operation_id,
        run_id=owner.run_id,
        provider=ProviderName.FIRECRAWL,
        model=None,
        provider_operation=ProviderOperation.SCRAPE,
        authorization=ProviderAuthorization(
            scope_hash=owner.authorization.scope_hash,
            request_limit=1,
            firecrawl_credit_estimate=1,
            firecrawl_credit_limit=1,
        ),
        authorized_at=base_time,
        started_at=base_time + timedelta(seconds=1),
        recorded_at=base_time + timedelta(seconds=2),
        metadata=RedactedProviderStartMetadata(tool_id="web_fetch"),
    )


def _authorize_attempts(
    factory: sessionmaker[Session],
    start: ProviderAttemptStart,
) -> None:
    market_ticker = "KXSYSTEM-26DEC31-T1"
    request = _authorization_request(start, market_ticker=market_ticker)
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
        assert operations.claim_next(started_at=start.authorized_at) is not None


def _authorization_request(
    start: ProviderAttemptStart,
    *,
    market_ticker: str,
) -> dict[str, JsonValue]:
    return {
        "market": market_ticker,
        "authorization_fingerprint": start.authorization.scope_hash,
        "provider": "vertex",
        "model": GEMINI_MODEL,
        "thinking_level": "high",
        "max_retries": 2,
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


def _vertex_terminal(
    start: ProviderAttemptStart,
    *,
    recorded_at: datetime | None = None,
) -> ProviderAttemptReceipt:
    terminal_recorded_at = recorded_at or start.recorded_at + timedelta(seconds=2)
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=ProviderUsageStatus.EXACT,
        observed_usage=ProviderObservedUsage(
            request_count_min=2,
            request_count_max=2,
            gemini_prompt_tokens=100,
            gemini_thought_tokens=30,
            gemini_output_tokens=10,
            gemini_total_tokens=140,
            gemini_cache_tokens=0,
            gemini_tool_tokens=0,
        ),
        finished_at=terminal_recorded_at - timedelta(seconds=1),
        recorded_at=terminal_recorded_at,
        metadata=RedactedProviderTerminalMetadata(
            http_status=200,
            retry_count=1,
            finish_reason=ProviderFinishReason.STOP,
            provider_response_id_hash=sha256_json({"response": "system-test"}),
            provider_model_version=GEMINI_MODEL,
        ),
    )


def _incomplete_vertex_terminal(start: ProviderAttemptStart) -> ProviderAttemptReceipt:
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.ERROR,
        usage_status=ProviderUsageStatus.INCOMPLETE,
        observed_usage=ProviderObservedUsage(
            request_count_min=1,
            request_count_max=3,
            gemini_prompt_tokens=500,
            gemini_total_tokens=999,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
        terminal_error_code=ProviderErrorCode.INTERNAL,
        metadata=RedactedProviderTerminalMetadata(retry_count=2),
    )


def _estimated_firecrawl_terminal(
    start: ProviderAttemptStart,
) -> ProviderAttemptReceipt:
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.SUCCEEDED,
        usage_status=ProviderUsageStatus.ESTIMATED,
        observed_usage=ProviderObservedUsage(
            request_count_min=1,
            request_count_max=1,
            firecrawl_estimated_credits=1,
            firecrawl_unresolved_credits_min=1,
            firecrawl_unresolved_credits_max=1,
        ),
        finished_at=start.recorded_at + timedelta(seconds=1),
        recorded_at=start.recorded_at + timedelta(seconds=2),
        metadata=RedactedProviderTerminalMetadata(http_status=200),
    )
