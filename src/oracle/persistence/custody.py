from __future__ import annotations

import base64
import csv
import errno
import hashlib
import json
import math
import os
import shutil
import sqlite3
import stat
import struct
import tempfile
import zipfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from pathlib import Path, PurePosixPath
from typing import BinaryIO, TextIO, cast

from sqlalchemy import (
    CheckConstraint,
    Connection,
    Engine,
    MetaData,
    Table,
    UniqueConstraint,
    inspect,
    select,
)
from sqlalchemy.engine import URL, RowMapping, create_engine
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.orm import Session

from oracle.core.hashing import canonical_json, sha256_json
from oracle.core.time import normalize_utc, utc_iso, utc_now
from oracle.core.types import JsonValue
from oracle.observability.provider_receipts import (
    ProviderAttemptReceipt,
    ProviderAttemptStart,
)
from oracle.persistence.blob_store import BlobIntegrityError, BlobStore
from oracle.persistence.integrity import build_operation_event_hash
from oracle.persistence.migrations import (
    MIGRATIONS,
    core_integrity_sqlite_trigger_definitions,
    normalize_sqlite_ddl,
    provider_journal_sqlite_trigger_definitions,
    provider_rate_card_sqlite_trigger_definitions,
    terminal_forecast_run_graph_sqlite_trigger_definitions,
    trading_browser_event_sqlite_trigger_definitions,
    trading_promotion_sqlite_trigger_definitions,
)
from oracle.persistence.models import (
    ArtifactRow,
    ConfigSnapshotRow,
    ForecastRunRow,
    LedgerPostingRow,
    LedgerTransactionRow,
    LLMCallRow,
    OperationEventRow,
    OperationRow,
    OperationStatus,
    OrderEventRow,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
    ToolCallRow,
    TradingEventRow,
)
from oracle.persistence.provider_receipts import (
    ProviderPaidWorkAuthorizationError,
    ProviderReceiptIntegrityError,
    validate_provider_operation_ceiling,
    validate_provider_paid_work_scope,
    validate_provider_receipt_mapping,
    validate_provider_start_mapping,
)
from oracle.persistence.repositories import OperationRepository, OperationStateError
from oracle.persistence.session import create_schema
from oracle.trading.schemas import LedgerTransaction, OrderEvent

_BACKUP_SCHEMA = "oracle.custody.backup.v1"
_BACKUP_DATABASE_NAME = "database.sqlite3"
_BACKUP_RECEIPT_NAME = "receipt.json"
_EXPORT_ROW_SCHEMA = "oracle.custody.export-row.v1"
_SHA256_LENGTH = 64
_HEX_DIGITS = frozenset("0123456789abcdef")
_MEBIBYTE = 1024 * 1024
_GIBIBYTE = 1024 * _MEBIBYTE
_ZIP_EOCD = struct.Struct("<4s4H2LH")
_ZIP64_LOCATOR = struct.Struct("<4sLQL")
_ZIP64_EOCD = struct.Struct("<4sQ2H2L4Q")
_ZIP_EOCD_SIGNATURE = b"PK\x05\x06"
_ZIP64_LOCATOR_SIGNATURE = b"PK\x06\x07"
_ZIP64_EOCD_SIGNATURE = b"PK\x06\x06"
_ZIP_MAX_COMMENT_BYTES = (1 << 16) - 1
_CORE_INTEGRITY_CHECKS = frozenset(
    {
        "artifact.closure",
        "blob.physical-layout",
        "hash.config-snapshots",
        "hash.operation-events",
        "hash.operations",
        "ledger.conservation",
        "schema.columns",
        "schema.keys",
        "schema.migrations",
        "schema.triggers",
        "sqlite.foreign-keys",
        "sqlite.integrity",
    }
)
_PROVIDER_JOURNAL_CHECK_ID = "hash.provider-attempt-journal.v2"


class CustodyError(RuntimeError):
    """Raised when a custody operation cannot complete safely."""


class BackupValidationError(CustodyError):
    """Raised when a backup bundle does not prove a valid store snapshot."""


class BackupRestoreError(CustodyError):
    """Raised after validation when a restore destination cannot be completed."""

    def __init__(
        self,
        message: str,
        *,
        published_blobs: tuple[str, ...] = (),
        database_published: bool = False,
    ) -> None:
        super().__init__(message)
        self.published_blobs = published_blobs
        self.database_published = database_published


class FindingSeverity(StrEnum):
    ERROR = "error"
    WARNING = "warning"


@dataclass(frozen=True, slots=True)
class BackupValidationLimits:
    max_archive_bytes: int = 8 * _GIBIBYTE
    max_receipt_bytes: int = 4 * _MEBIBYTE
    max_database_bytes: int = 4 * _GIBIBYTE
    max_artifact_bytes: int = 512 * _MEBIBYTE
    max_total_uncompressed_bytes: int = 8 * _GIBIBYTE
    max_central_directory_bytes: int = 64 * _MEBIBYTE
    max_members: int = 50_000
    max_compression_ratio: float = 10_000.0

    def __post_init__(self) -> None:
        integer_limits = (
            self.max_archive_bytes,
            self.max_receipt_bytes,
            self.max_database_bytes,
            self.max_artifact_bytes,
            self.max_total_uncompressed_bytes,
            self.max_central_directory_bytes,
            self.max_members,
        )
        if any(type(value) is not int or value <= 0 for value in integer_limits):
            raise ValueError("backup validation limits must be positive integers")
        if (
            isinstance(self.max_compression_ratio, bool)
            or not math.isfinite(self.max_compression_ratio)
            or self.max_compression_ratio < 1.0
        ):
            raise ValueError("backup compression ratio limit must be finite and at least one")


_DEFAULT_BACKUP_VALIDATION_LIMITS = BackupValidationLimits()


@dataclass(frozen=True, slots=True)
class AuditFinding:
    code: str
    severity: FindingSeverity
    subject: str
    detail: str

    def as_json(self) -> dict[str, JsonValue]:
        return {
            "code": self.code,
            "severity": self.severity.value,
            "subject": self.subject,
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class TableCount:
    table: str
    rows: int

    def as_json(self) -> dict[str, JsonValue]:
        return {"table": self.table, "rows": self.rows}


@dataclass(frozen=True, slots=True)
class TriggerRequirement:
    name: str
    fragments: tuple[str, ...] = ()
    exact_sql: str | None = None

    def __post_init__(self) -> None:
        if (
            not self.name
            or self.name != self.name.strip()
            or any(not item.strip() for item in self.fragments)
        ):
            raise ValueError("trigger requirements must have a name and valid SQL")
        if bool(self.fragments) == (self.exact_sql is not None):
            raise ValueError("trigger requirements need either fragments or exact SQL")
        object.__setattr__(
            self,
            "fragments",
            tuple(" ".join(item.casefold().split()) for item in self.fragments),
        )
        if self.exact_sql is not None:
            if not self.exact_sql.strip():
                raise ValueError("exact trigger SQL must be nonempty")
            object.__setattr__(
                self,
                "exact_sql",
                normalize_sqlite_ddl(self.exact_sql),
            )


@dataclass(frozen=True, slots=True)
class RowIntegrityAdapter:
    """Versioned extension check. Change check_id when validation semantics change."""

    check_id: str
    table: str
    identity_column: str
    finding_code: str
    validate: Callable[[Mapping[str, object]], str | None]
    required_triggers: tuple[TriggerRequirement, ...] = ()

    def __post_init__(self) -> None:
        fields = (self.check_id, self.table, self.identity_column, self.finding_code)
        if any(not item or item != item.strip() for item in fields):
            raise ValueError("row integrity adapter fields must be nonempty and trimmed")


@dataclass(frozen=True, slots=True)
class SnapshotIntegrityAdapter:
    """Versioned read-only check spanning multiple rows or tables."""

    check_id: str
    validate: Callable[[Connection], Sequence[AuditFinding]]
    required_triggers: tuple[TriggerRequirement, ...] = ()

    def __post_init__(self) -> None:
        if not self.check_id or self.check_id != self.check_id.strip():
            raise ValueError("snapshot integrity adapter check_id must be nonempty and trimmed")


type IntegrityAdapter = RowIntegrityAdapter | SnapshotIntegrityAdapter

_PROVIDER_TRIGGER_REQUIREMENTS = tuple(
    TriggerRequirement(name=definition.name, exact_sql=definition.sql)
    for definition in provider_journal_sqlite_trigger_definitions()
)


@dataclass(frozen=True, slots=True)
class StoreAudit:
    schema_version: int | None
    integrity_checks: tuple[str, ...]
    table_counts: tuple[TableCount, ...]
    artifact_records: int
    referenced_blobs: int
    verified_blobs: int
    physical_blobs: int
    findings: tuple[AuditFinding, ...]

    @property
    def ok(self) -> bool:
        return not any(finding.severity is FindingSeverity.ERROR for finding in self.findings)

    @property
    def error_count(self) -> int:
        return sum(finding.severity is FindingSeverity.ERROR for finding in self.findings)

    @property
    def warning_count(self) -> int:
        return sum(finding.severity is FindingSeverity.WARNING for finding in self.findings)

    def as_json(self) -> dict[str, JsonValue]:
        return {
            "schema_version": self.schema_version,
            "integrity_checks": list(self.integrity_checks),
            "table_counts": [count.as_json() for count in self.table_counts],
            "artifact_records": self.artifact_records,
            "referenced_blobs": self.referenced_blobs,
            "verified_blobs": self.verified_blobs,
            "physical_blobs": self.physical_blobs,
            "ok": self.ok,
            "error_count": self.error_count,
            "warning_count": self.warning_count,
            "findings": [finding.as_json() for finding in self.findings],
        }


@dataclass(frozen=True, slots=True)
class BackupArtifact:
    sha256: str
    byte_count: int

    @property
    def archive_name(self) -> str:
        return f"blobs/{self.sha256[:2]}/{self.sha256[2:4]}/{self.sha256}"

    def as_json(self) -> dict[str, JsonValue]:
        return {"sha256": self.sha256, "byte_count": self.byte_count}


@dataclass(frozen=True, slots=True)
class BackupReceipt:
    created_at: datetime
    database_sha256: str
    database_byte_count: int
    artifacts: tuple[BackupArtifact, ...]
    audit: StoreAudit

    def as_json(self) -> dict[str, JsonValue]:
        return {
            "schema": _BACKUP_SCHEMA,
            "created_at": utc_iso(self.created_at),
            "database": {
                "name": _BACKUP_DATABASE_NAME,
                "sha256": self.database_sha256,
                "byte_count": self.database_byte_count,
            },
            "artifacts": [artifact.as_json() for artifact in self.artifacts],
            "audit": self.audit.as_json(),
        }


@dataclass(frozen=True, slots=True)
class RestoreResult:
    receipt: BackupReceipt
    database: Path
    blob_root: Path
    audit: StoreAudit


@dataclass(frozen=True, slots=True)
class ExportSummary:
    tables: tuple[TableCount, ...]

    @property
    def row_count(self) -> int:
        return sum(table.rows for table in self.tables)


@dataclass(frozen=True, slots=True)
class _ArtifactRecord:
    sha256: str
    content_type: str
    byte_count: int


@dataclass(frozen=True, slots=True)
class _ArtifactReference:
    table: str
    column: str


_ARTIFACT_REFERENCES = (
    _ArtifactReference("market_snapshots", "raw_artifact_hash"),
    _ArtifactReference("market_snapshots", "orderbook_artifact_hash"),
    _ArtifactReference("source_fetches", "raw_artifact_hash"),
    _ArtifactReference("research_tasks", "result_artifact_hash"),
    _ArtifactReference("llm_calls", "raw_artifact_hash"),
    _ArtifactReference("tool_calls", "output_hash"),
    _ArtifactReference("cache_entries", "artifact_hash"),
    _ArtifactReference("outcome_observations", "payload_artifact_hash"),
)
_SOURCE_ONLY_BLOB_FINDINGS = frozenset(
    {"stale_blob_temporary", "unknown_blob_file", "unregistered_blob"}
)


def provider_journal_integrity_adapter() -> SnapshotIntegrityAdapter:
    return SnapshotIntegrityAdapter(
        check_id=_PROVIDER_JOURNAL_CHECK_ID,
        validate=_provider_journal_findings,
        required_triggers=_PROVIDER_TRIGGER_REQUIREMENTS,
    )


@dataclass(frozen=True, slots=True)
class CustodyHealth:
    """Cheap readiness signal; the full audit_store remains the authority."""

    quick_check_ok: bool
    untraced_terminal_attempt_ids: tuple[str, ...]

    @property
    def ok(self) -> bool:
        return self.quick_check_ok and not self.untraced_terminal_attempt_ids


def custody_health(engine: Engine) -> CustodyHealth:
    """Check page structure and finished runs for billed attempts with no trace."""

    if engine.dialect.name != "sqlite":
        raise CustodyError("custody health supports SQLite stores only")
    with _sqlite_read_snapshot(engine) as connection:
        quick_check = connection.exec_driver_sql("PRAGMA quick_check").scalars().all()
        untraced = (
            connection.exec_driver_sql(
                "SELECT receipts.attempt_id FROM provider_attempt_receipts AS receipts "
                "JOIN provider_attempts AS attempts ON attempts.attempt_id = receipts.attempt_id "
                "JOIN forecast_runs AS runs ON runs.id = attempts.run_id "
                "WHERE receipts.terminal_status IN ('succeeded', 'error') "
                "AND runs.status IN ('completed', 'failed', 'invalidated') "
                "AND NOT (runs.status = 'failed' AND COALESCE(runs.error_type, '') IN "
                f"({', '.join(repr(value) for value in _INTERRUPTED_RUN_ERROR_TYPES)})) "
                "AND NOT EXISTS (SELECT 1 FROM llm_calls "
                "WHERE llm_calls.provider_attempt_id = receipts.attempt_id) "
                "AND NOT EXISTS (SELECT 1 FROM tool_calls "
                "WHERE tool_calls.provider_attempt_id = receipts.attempt_id) "
                "ORDER BY receipts.attempt_id"
            )
            .scalars()
            .all()
        )
    return CustodyHealth(
        quick_check_ok=list(quick_check) == ["ok"],
        untraced_terminal_attempt_ids=tuple(str(attempt_id) for attempt_id in untraced),
    )


def audit_store(
    engine: Engine,
    blob_store: BlobStore,
    *,
    integrity_adapters: Sequence[IntegrityAdapter] = (),
) -> StoreAudit:
    """Read every SQLite table and verify database, hash, and blob invariants."""
    if engine.dialect.name != "sqlite":
        raise CustodyError("custody audit supports SQLite stores only")
    adapters = _validated_adapters(integrity_adapters)

    try:
        with _sqlite_read_snapshot(engine) as connection:
            return _audit_connection(connection, blob_store, adapters)
    except (DBAPIError, OSError, SQLAlchemyError) as exc:
        raise CustodyError(f"could not complete the store audit: {exc}") from exc


def create_backup_bundle(
    source_database: Path,
    blob_store: BlobStore,
    destination: Path,
    *,
    created_at: datetime | None = None,
    integrity_adapters: Sequence[IntegrityAdapter] = (),
    validation_limits: BackupValidationLimits = _DEFAULT_BACKUP_VALIDATION_LIMITS,
) -> BackupReceipt:
    """Create one validated, no-overwrite archive from a live SQLite store."""
    source = _require_regular_source_database(source_database)
    adapters = _validated_adapters(integrity_adapters)
    target = destination.absolute()
    _require_absent_file(target, label="backup destination")
    _prepare_destination_parent(
        target.parent,
        label="backup directory",
        error_type=CustodyError,
    )

    raw_timestamp = created_at or utc_now()
    if raw_timestamp.tzinfo is None or raw_timestamp.utcoffset() is None:
        raise CustodyError("backup timestamp must include a UTC offset")
    timestamp = normalize_utc(raw_timestamp)

    with tempfile.TemporaryDirectory(prefix=".oracle-custody-", dir=target.parent) as work:
        work_root = Path(work)
        snapshot = work_root / _BACKUP_DATABASE_NAME
        _online_sqlite_backup(source, snapshot)
        engine = create_engine(URL.create("sqlite+pysqlite", database=str(snapshot)))
        try:
            audit = audit_store(
                engine,
                blob_store,
                integrity_adapters=adapters,
            )
            if not audit.ok:
                details = "; ".join(
                    finding.detail
                    for finding in audit.findings
                    if finding.severity is FindingSeverity.ERROR
                )
                raise BackupValidationError(
                    f"store audit failed before backup publication: {details}"
                )
            with engine.connect() as connection:
                records = _artifact_inventory(connection)
        finally:
            engine.dispose()

        artifacts = tuple(
            BackupArtifact(sha256=record.sha256, byte_count=record.byte_count) for record in records
        )
        database_byte_count = snapshot.stat().st_size
        receipt = BackupReceipt(
            created_at=timestamp,
            database_sha256=_hash_file(snapshot),
            database_byte_count=database_byte_count,
            artifacts=artifacts,
            audit=audit,
        )
        temporary = _temporary_file(target.parent, prefix=".oracle-backup-")
        try:
            _write_backup_archive(
                temporary,
                database=snapshot,
                artifacts=artifacts,
                blob_store=blob_store,
                receipt=receipt,
            )
            validated = validate_backup_bundle(
                temporary,
                integrity_adapters=adapters,
                validation_limits=validation_limits,
            )
            if validated != receipt:
                raise BackupValidationError("backup receipt changed during independent validation")
            _publish_file_without_replacement(temporary, target)
        finally:
            _remove_file(temporary)
    return receipt


def validate_backup_bundle(
    bundle: Path,
    *,
    integrity_adapters: Sequence[IntegrityAdapter] = (),
    validation_limits: BackupValidationLimits = _DEFAULT_BACKUP_VALIDATION_LIMITS,
) -> BackupReceipt:
    """Validate archive membership, digests, SQLite integrity, and blob closure."""
    path = _require_regular_file(bundle, label="backup bundle")
    adapters = _validated_adapters(integrity_adapters)
    try:
        with _open_regular_binary(path) as bundle_file:
            _preflight_zip_container(bundle_file, validation_limits)
            with zipfile.ZipFile(bundle_file, mode="r") as archive:
                receipt = _read_backup_receipt(archive, validation_limits)
                _validate_archive_members(archive, receipt, validation_limits)
                with tempfile.TemporaryDirectory(prefix="oracle-backup-validation-") as work:
                    root = Path(work)
                    _require_staging_capacity(
                        root,
                        receipt.database_byte_count
                        + sum(artifact.byte_count for artifact in receipt.artifacts),
                        label="backup validation",
                    )
                    database = root / _BACKUP_DATABASE_NAME
                    _extract_archive_member(
                        archive,
                        _BACKUP_DATABASE_NAME,
                        database,
                        expected_bytes=receipt.database_byte_count,
                    )
                    blob_root = root / "blobs"
                    for artifact in receipt.artifacts:
                        target = (
                            blob_root / artifact.sha256[:2] / artifact.sha256[2:4] / artifact.sha256
                        )
                        _extract_archive_member(
                            archive,
                            artifact.archive_name,
                            target,
                            expected_bytes=artifact.byte_count,
                        )
                    blob_store = BlobStore(blob_root)
                    engine = create_engine(URL.create("sqlite+pysqlite", database=str(database)))
                    try:
                        audit = audit_store(
                            engine,
                            blob_store,
                            integrity_adapters=adapters,
                        )
                        with engine.connect() as connection:
                            inventory = _artifact_inventory(connection)
                    finally:
                        engine.dispose()
                    if not audit.ok:
                        raise BackupValidationError("backup store failed its integrity audit")
                    _validate_materialized_backup_audit(receipt, audit)
                    expected_inventory = tuple(
                        (artifact.sha256, artifact.byte_count) for artifact in receipt.artifacts
                    )
                    actual_inventory = tuple(
                        (artifact.sha256, artifact.byte_count) for artifact in inventory
                    )
                    if actual_inventory != expected_inventory:
                        raise BackupValidationError(
                            "backup receipt does not match the database artifact inventory"
                        )
    except (zipfile.BadZipFile, RuntimeError, OSError, sqlite3.Error) as exc:
        if isinstance(exc, BackupValidationError):
            raise
        raise BackupValidationError(f"could not validate backup bundle: {exc}") from exc
    return receipt


def restore_backup_bundle(
    bundle: Path,
    destination_database: Path,
    destination_blob_store: BlobStore,
    *,
    integrity_adapters: Sequence[IntegrityAdapter] = (),
    validation_limits: BackupValidationLimits = _DEFAULT_BACKUP_VALIDATION_LIMITS,
) -> RestoreResult:
    """Restore into empty targets without replacing any existing file.

    Publication is atomic per file, not across the complete store. Blobs are linked
    first and the database is linked last as a completion marker. A process or
    filesystem failure can leave a prefix of published blobs with no database. The
    raised BackupRestoreError reports that prefix and whether the database appeared.
    Callers must inspect or remove such a partial destination before retrying.
    """
    adapters = _validated_adapters(integrity_adapters)
    source = _require_regular_file(bundle, label="backup bundle")
    receipt = validate_backup_bundle(
        source,
        integrity_adapters=adapters,
        validation_limits=validation_limits,
    )
    database = destination_database.absolute()
    blob_root = destination_blob_store.root.absolute()
    _validate_restore_layout(database, blob_root)
    _preflight_restore_targets(database, blob_root)

    published_blobs: list[str] = []
    database_published = False
    try:
        _prepare_destination_parent(
            database.parent,
            label="restore database parent",
            error_type=BackupRestoreError,
        )
        _prepare_destination_parent(
            blob_root.parent,
            label="restore blob parent",
            error_type=BackupRestoreError,
        )
        with (
            tempfile.TemporaryDirectory(
                prefix=".oracle-restore-database-",
                dir=database.parent,
            ) as database_work,
            tempfile.TemporaryDirectory(
                prefix=".oracle-restore-blobs-",
                dir=blob_root.parent,
            ) as blob_work,
        ):
            staged_database = Path(database_work) / _BACKUP_DATABASE_NAME
            staged_blob_root = Path(blob_work) / "blobs"
            _extract_restore_staging(
                source,
                receipt,
                database=staged_database,
                blob_root=staged_blob_root,
                validation_limits=validation_limits,
            )
            staged_audit = _audit_restored_store(
                staged_database,
                staged_blob_root,
                adapters,
            )
            _validate_materialized_backup_audit(receipt, staged_audit)

            _preflight_restore_targets(database, blob_root)
            _ensure_empty_blob_root(blob_root)
            for artifact in receipt.artifacts:
                staged_blob = (
                    staged_blob_root / artifact.sha256[:2] / artifact.sha256[2:4] / artifact.sha256
                )
                target_blob = _restore_blob_target(blob_root, artifact.sha256)
                _publish_file_without_replacement(
                    staged_blob,
                    target_blob,
                    label=f"restore blob {artifact.sha256}",
                )
                published_blobs.append(artifact.sha256)
            _fsync_restore_blob_tree(blob_root, receipt.artifacts)
            _publish_file_without_replacement(
                staged_database,
                database,
                label="restore database",
            )
            database_published = True

        restored_audit = _audit_restored_store(database, blob_root, adapters)
        _validate_materialized_backup_audit(receipt, restored_audit)
    except BackupRestoreError as exc:
        observed_blobs, observed_database = _restore_publication_state(
            database,
            blob_root,
            receipt.artifacts,
        )
        raise BackupRestoreError(
            str(exc),
            published_blobs=observed_blobs or tuple(published_blobs),
            database_published=observed_database or database_published,
        ) from exc
    except (
        CustodyError,
        OSError,
        SQLAlchemyError,
        sqlite3.Error,
        zipfile.BadZipFile,
    ) as exc:
        observed_blobs, observed_database = _restore_publication_state(
            database,
            blob_root,
            receipt.artifacts,
        )
        raise BackupRestoreError(
            f"restore did not complete: {exc}",
            published_blobs=observed_blobs or tuple(published_blobs),
            database_published=observed_database or database_published,
        ) from exc

    return RestoreResult(
        receipt=receipt,
        database=database,
        blob_root=blob_root,
        audit=restored_audit,
    )


def _validate_receipt_audit(claimed: StoreAudit, actual: StoreAudit) -> None:
    if (
        claimed.schema_version != actual.schema_version
        or claimed.integrity_checks != actual.integrity_checks
        or claimed.table_counts != actual.table_counts
        or claimed.artifact_records != actual.artifact_records
        or claimed.referenced_blobs != actual.referenced_blobs
        or claimed.verified_blobs != actual.verified_blobs
    ):
        raise BackupValidationError("backup receipt audit does not match the archived database")


def _validate_materialized_backup_audit(
    receipt: BackupReceipt,
    actual: StoreAudit,
) -> None:
    if not actual.ok:
        raise BackupValidationError("materialized backup failed its integrity audit")
    _validate_receipt_audit(receipt.audit, actual)
    expected_findings = tuple(
        finding
        for finding in receipt.audit.findings
        if finding.code not in _SOURCE_ONLY_BLOB_FINDINGS
    )
    if actual.findings != expected_findings:
        raise BackupValidationError(
            "materialized backup findings do not match the durable backup contents"
        )
    if actual.physical_blobs != len(receipt.artifacts):
        raise BackupValidationError("materialized backup contains blobs outside the backup receipt")
    if receipt.audit.physical_blobs < len(receipt.artifacts):
        raise BackupValidationError(
            "backup receipt physical blob count is smaller than its inventory"
        )


def write_jsonl_export(engine: Engine, output: TextIO) -> ExportSummary:
    """Write all application tables in stable table and primary-key order."""
    if engine.dialect.name != "sqlite":
        raise CustodyError("custody export supports SQLite stores only")
    tables: list[TableCount] = []
    try:
        with _sqlite_read_snapshot(engine) as connection:
            for table_name in _table_names(connection):
                table = _reflect_table(connection, table_name)
                row_count = 0
                for row in _ordered_rows(connection, table):
                    record: dict[str, JsonValue] = {
                        "schema": _EXPORT_ROW_SCHEMA,
                        "table": table_name,
                        "row": {
                            column.name: _export_value(row[column.name]) for column in table.columns
                        },
                    }
                    output.write(canonical_json(record))
                    output.write("\n")
                    row_count += 1
                tables.append(TableCount(table=table_name, rows=row_count))
    except (DBAPIError, OSError, SQLAlchemyError, UnicodeError) as exc:
        raise CustodyError(f"could not write JSONL export: {exc}") from exc
    return ExportSummary(tables=tuple(tables))


def write_table_csv_export(engine: Engine, table_name: str, output: TextIO) -> TableCount:
    """Write one schema-defined table with a fixed, ordered header."""
    if engine.dialect.name != "sqlite":
        raise CustodyError("custody export supports SQLite stores only")
    try:
        with _sqlite_read_snapshot(engine) as connection:
            available = set(_table_names(connection))
            if table_name not in available:
                raise CustodyError(f"unknown export table: {table_name}")
            table = _reflect_table(connection, table_name)
            writer = csv.writer(output, lineterminator="\n")
            columns = tuple(column.name for column in table.columns)
            writer.writerow(columns)
            row_count = 0
            for row in _ordered_rows(connection, table):
                writer.writerow(_csv_value(row[column]) for column in columns)
                row_count += 1
    except CustodyError:
        raise
    except (DBAPIError, OSError, SQLAlchemyError, UnicodeError, csv.Error) as exc:
        raise CustodyError(f"could not write CSV export: {exc}") from exc
    return TableCount(table=table_name, rows=row_count)


def _audit_connection(
    connection: Connection,
    blob_store: BlobStore,
    integrity_adapters: Sequence[IntegrityAdapter],
) -> StoreAudit:
    findings: list[AuditFinding] = []
    findings.extend(_database_integrity_findings(connection))
    table_counts = _table_counts(connection)
    schema_version, schema_findings = _schema_findings(
        connection,
        integrity_adapters,
    )
    findings.extend(schema_findings)
    findings.extend(_stored_hash_findings(connection))
    findings.extend(_trading_ledger_findings(connection))
    findings.extend(_trading_hash_findings(connection))
    findings.extend(_adapter_findings(connection, integrity_adapters))

    records = _artifact_inventory(connection)
    artifacts = {record.sha256: record for record in records}
    references, reference_findings = _artifact_reference_findings(connection, artifacts)
    findings.extend(reference_findings)

    verified = 0
    for record in records:
        issue = _verify_artifact(blob_store, record)
        if issue is None:
            verified += 1
        else:
            findings.append(issue)
    for digest in sorted(set(artifacts) - references):
        findings.append(
            AuditFinding(
                code="unreferenced_artifact",
                severity=FindingSeverity.WARNING,
                subject=f"artifact/{digest}",
                detail="registered artifact is not referenced by a durable row",
            )
        )

    physical, physical_findings = _physical_blob_inventory(blob_store.root)
    findings.extend(physical_findings)
    for digest in sorted(physical - set(artifacts)):
        findings.append(
            AuditFinding(
                code="unregistered_blob",
                severity=FindingSeverity.WARNING,
                subject=f"blob/{digest}",
                detail="blob bytes exist without an artifact inventory row",
            )
        )

    return StoreAudit(
        schema_version=schema_version,
        integrity_checks=tuple(
            sorted(_CORE_INTEGRITY_CHECKS | {adapter.check_id for adapter in integrity_adapters})
        ),
        table_counts=table_counts,
        artifact_records=len(records),
        referenced_blobs=len(references),
        verified_blobs=verified,
        physical_blobs=len(physical),
        findings=tuple(sorted(findings, key=_finding_sort_key)),
    )


@contextmanager
def _sqlite_read_snapshot(engine: Engine) -> Iterator[Connection]:
    with engine.connect() as connection:
        connection.exec_driver_sql("BEGIN")
        try:
            yield connection
        finally:
            connection.rollback()


def _database_integrity_findings(connection: Connection) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    integrity_rows = connection.exec_driver_sql("PRAGMA integrity_check").all()
    for row in integrity_rows:
        detail = str(row[0])
        if detail.lower() != "ok":
            findings.append(
                AuditFinding(
                    code="sqlite_integrity_error",
                    severity=FindingSeverity.ERROR,
                    subject="database",
                    detail=detail,
                )
            )
    for table, row_id, parent, foreign_key in connection.exec_driver_sql(
        "PRAGMA foreign_key_check"
    ):
        findings.append(
            AuditFinding(
                code="foreign_key_violation",
                severity=FindingSeverity.ERROR,
                subject=f"{table}/rowid/{row_id}",
                detail=f"foreign key {foreign_key} does not resolve in {parent}",
            )
        )
    return findings


def _schema_findings(
    connection: Connection,
    integrity_adapters: Sequence[IntegrityAdapter],
) -> tuple[int | None, list[AuditFinding]]:
    findings: list[AuditFinding] = []
    table_names = set(inspect(connection).get_table_names())
    schema_version: int | None = None
    if "schema_migrations" not in table_names:
        findings.append(
            AuditFinding(
                code="missing_schema_history",
                severity=FindingSeverity.ERROR,
                subject="database/schema_migrations",
                detail="database has no migration history",
            )
        )
    else:
        migration_columns = _column_names(connection, "schema_migrations")
        if {"version", "name"} <= migration_columns:
            rows = connection.exec_driver_sql(
                "SELECT version, name FROM schema_migrations ORDER BY version"
            ).all()
            applied = tuple((row[0], row[1]) for row in rows)
            expected = tuple((migration.version, migration.name) for migration in MIGRATIONS)
            if applied != expected:
                findings.append(
                    AuditFinding(
                        code="schema_history_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject="database/schema_migrations",
                        detail="migration history does not match this Oracle build",
                    )
                )
            versions = [version for version, _ in applied if type(version) is int]
            schema_version = max(versions, default=0)
        else:
            findings.append(
                AuditFinding(
                    code="schema_history_shape_invalid",
                    severity=FindingSeverity.ERROR,
                    subject="database/schema_migrations",
                    detail="migration history lacks its version or name column",
                )
            )
    expected_tables = set(ArtifactRow.metadata.tables)
    missing = sorted(expected_tables - table_names)
    for table in missing:
        findings.append(
            AuditFinding(
                code="missing_table",
                severity=FindingSeverity.ERROR,
                subject=f"database/{table}",
                detail="required application table is missing",
            )
        )
    known_tables = expected_tables | {"schema_migrations"}
    for table in sorted(table_names - known_tables):
        findings.append(
            AuditFinding(
                code="unexpected_table",
                severity=FindingSeverity.ERROR,
                subject=f"database/{table}",
                detail="table is not known to this Oracle build",
            )
        )
    for view in sorted(inspect(connection).get_view_names()):
        findings.append(
            AuditFinding(
                code="unexpected_executable_schema",
                severity=FindingSeverity.ERROR,
                subject=f"database/view/{view}",
                detail="view is not owned by this Oracle build",
            )
        )
    findings.extend(_exact_schema_ddl_findings(connection))
    findings.extend(_schema_column_findings(connection, table_names))
    findings.extend(_schema_key_findings(connection, table_names))
    findings.extend(_trigger_findings(connection, integrity_adapters))
    return schema_version, findings


@lru_cache(maxsize=1)
def _reference_sqlite_schema_ddl() -> tuple[tuple[str, str, str], ...]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    try:
        create_schema(engine)
        with engine.connect() as connection:
            rows = connection.exec_driver_sql(
                "SELECT type, name, sql FROM sqlite_master "
                "WHERE type IN ('table', 'index') "
                "AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL "
                "ORDER BY type, name"
            ).all()
    finally:
        engine.dispose()
    return tuple((str(kind), str(name), str(sql)) for kind, name, sql in rows)


def _exact_schema_ddl_findings(connection: Connection) -> list[AuditFinding]:
    expected = {
        (kind, name): normalize_sqlite_ddl(sql)
        for kind, name, sql in _reference_sqlite_schema_ddl()
    }
    actual = {
        (str(kind), str(name)): normalize_sqlite_ddl(str(sql))
        for kind, name, sql in connection.exec_driver_sql(
            "SELECT type, name, sql FROM sqlite_master "
            "WHERE type IN ('table', 'index') "
            "AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL "
            "ORDER BY type, name"
        ).all()
    }
    findings: list[AuditFinding] = []
    for kind, name in sorted(set(expected) - set(actual)):
        if kind != "index":
            continue
        findings.append(
            AuditFinding(
                code="missing_index",
                severity=FindingSeverity.ERROR,
                subject=f"database/index/{name}",
                detail="required index is missing",
            )
        )
    for kind, name in sorted(set(actual) - set(expected)):
        if kind != "index":
            continue
        findings.append(
            AuditFinding(
                code="unexpected_index",
                severity=FindingSeverity.ERROR,
                subject=f"database/index/{name}",
                detail="index is not owned by this Oracle build",
            )
        )
    for kind, name in sorted(set(expected) & set(actual)):
        if _sqlite_schema_definition_matches(
            kind=kind,
            name=name,
            expected=expected[(kind, name)],
            actual=actual[(kind, name)],
        ):
            continue
        findings.append(
            AuditFinding(
                code=f"{kind}_definition_mismatch",
                severity=FindingSeverity.ERROR,
                subject=f"database/{kind}/{name}",
                detail=f"{kind} definition does not match this Oracle build",
            )
        )
    return findings


def _sqlite_schema_definition_matches(
    *,
    kind: str,
    name: str,
    expected: str,
    actual: str,
) -> bool:
    if expected == actual:
        return True
    if kind != "table" or name not in {"llm_calls", "tool_calls"}:
        return False
    return _provider_trace_table_definitions_equivalent(expected, actual)


def _provider_trace_table_definitions_equivalent(
    expected: str,
    actual: str,
) -> bool:
    expected_definition = _sqlite_table_definition(expected)
    actual_definition = _sqlite_table_definition(actual)
    if expected_definition is None or actual_definition is None:
        return False
    expected_prefix, expected_clauses, expected_suffix = expected_definition
    actual_prefix, actual_clauses, actual_suffix = actual_definition
    if expected_prefix != actual_prefix or expected_suffix != actual_suffix:
        return False

    expected_correlation = tuple(
        clause for clause in expected_clauses if "provider_attempt_id" in clause
    )
    actual_correlation = tuple(
        clause for clause in actual_clauses if "provider_attempt_id" in clause
    )
    if set(expected_correlation) != {
        "provider_attempt_id varchar(44)",
        "foreign key(provider_attempt_id) references provider_attempts (attempt_id)",
    }:
        return False
    if actual_correlation != (
        "provider_attempt_id varchar(44) references provider_attempts (attempt_id)",
    ):
        return False
    return tuple(
        clause for clause in expected_clauses if "provider_attempt_id" not in clause
    ) == tuple(clause for clause in actual_clauses if "provider_attempt_id" not in clause)


def _sqlite_table_definition(
    sql: str,
) -> tuple[str, tuple[str, ...], str] | None:
    opening = sql.find("(")
    if opening < 0:
        return None
    closing = _matching_sql_parenthesis(sql, opening)
    if closing is None:
        return None
    clauses = _split_sql_clauses(sql[opening + 1 : closing])
    if clauses is None:
        return None
    return sql[: opening + 1], clauses, sql[closing:]


def _matching_sql_parenthesis(sql: str, opening: int) -> int | None:
    depth = 0
    quote: str | None = None
    index = opening
    while index < len(sql):
        character = sql[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(sql) and sql[index + 1] == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if character in {"'", '"', "`"}:
            quote = character
        elif character == "[":
            quote = "]"
        elif character == "(":
            depth += 1
        elif character == ")":
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return None


def _split_sql_clauses(body: str) -> tuple[str, ...] | None:
    clauses: list[str] = []
    start = 0
    depth = 0
    quote: str | None = None
    index = 0
    while index < len(body):
        character = body[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(body) and body[index + 1] == quote:
                    index += 2
                    continue
                quote = None
            index += 1
            continue
        if character in {"'", '"', "`"}:
            quote = character
        elif character == "[":
            quote = "]"
        elif character == "(":
            depth += 1
        elif character == ")":
            if depth == 0:
                return None
            depth -= 1
        elif character == "," and depth == 0:
            clause = body[start:index].strip()
            if not clause:
                return None
            clauses.append(clause)
            start = index + 1
        index += 1
    final_clause = body[start:].strip()
    if quote is not None or depth != 0 or not final_clause:
        return None
    clauses.append(final_clause)
    return tuple(clauses)


def _schema_column_findings(
    connection: Connection,
    table_names: set[str],
) -> list[AuditFinding]:
    inspector = inspect(connection)
    findings: list[AuditFinding] = []
    for table_name, expected_table in sorted(ArtifactRow.metadata.tables.items()):
        if table_name not in table_names:
            continue
        actual_columns = {
            str(column["name"]): column for column in inspector.get_columns(table_name)
        }
        actual = set(actual_columns)
        expected = {column.name for column in expected_table.columns}
        for column_name in sorted(expected - actual):
            findings.append(
                AuditFinding(
                    code="missing_column",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/{table_name}/{column_name}",
                    detail="required application column is missing",
                )
            )
        for column_name in sorted(actual - expected):
            findings.append(
                AuditFinding(
                    code="unexpected_column",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/{table_name}/{column_name}",
                    detail="column is not known to this Oracle build",
                )
            )
        for model_column in expected_table.columns:
            actual_column = actual_columns.get(model_column.name)
            if actual_column is None:
                continue
            if bool(actual_column["nullable"]) != model_column.nullable:
                findings.append(
                    AuditFinding(
                        code="column_nullability_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=f"database/{table_name}/{model_column.name}",
                        detail="stored column nullability does not match this Oracle build",
                    )
                )
            if str(actual_column["type"]).upper() != str(model_column.type).upper():
                findings.append(
                    AuditFinding(
                        code="column_type_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=f"database/{table_name}/{model_column.name}",
                        detail="stored column type does not match this Oracle build",
                    )
                )
    return findings


def _schema_key_findings(
    connection: Connection,
    table_names: set[str],
) -> list[AuditFinding]:
    inspector = inspect(connection)
    findings: list[AuditFinding] = []
    for table_name, expected in sorted(ArtifactRow.metadata.tables.items()):
        if table_name not in table_names:
            continue
        actual_primary = _string_tuple(
            inspector.get_pk_constraint(table_name).get("constrained_columns")
        )
        expected_primary = tuple(column.name for column in expected.primary_key.columns)
        if actual_primary != expected_primary:
            findings.append(
                _schema_shape_finding(table_name, "primary key", "primary_key_mismatch")
            )
        if _actual_foreign_keys(inspector.get_foreign_keys(table_name)) != (
            _expected_foreign_keys(expected)
        ):
            findings.append(
                _schema_shape_finding(
                    table_name,
                    "foreign keys",
                    "foreign_keys_mismatch",
                )
            )
        actual_unique = _actual_unique_columns(
            inspector.get_unique_constraints(table_name),
            inspector.get_indexes(table_name),
        )
        if actual_unique != _expected_unique_columns(expected):
            findings.append(
                _schema_shape_finding(
                    table_name,
                    "unique constraints",
                    "unique_constraints_mismatch",
                )
            )
        actual_checks = {
            str(item["name"]): str(item["sqltext"])
            for item in inspector.get_check_constraints(table_name)
            if item.get("name") is not None
        }
        expected_checks = {
            constraint.name: str(constraint.sqltext)
            for constraint in expected.constraints
            if isinstance(constraint, CheckConstraint) and constraint.name is not None
        }
        if actual_checks != expected_checks:
            findings.append(
                _schema_shape_finding(
                    table_name,
                    "check constraints",
                    "check_constraints_mismatch",
                )
            )
    return findings


def _schema_shape_finding(table: str, shape: str, code: str) -> AuditFinding:
    return AuditFinding(
        code=code,
        severity=FindingSeverity.ERROR,
        subject=f"database/{table}",
        detail=f"stored {shape} do not match this Oracle build",
    )


def _expected_foreign_keys(table: Table) -> set[tuple[tuple[str, ...], str, tuple[str, ...]]]:
    return {
        (
            tuple(element.parent.name for element in constraint.elements),
            constraint.elements[0].column.table.name,
            tuple(element.column.name for element in constraint.elements),
        )
        for constraint in table.foreign_key_constraints
    }


def _actual_foreign_keys(
    foreign_keys: Sequence[Mapping[str, object]],
) -> set[tuple[tuple[str, ...], str, tuple[str, ...]]]:
    return {
        (
            _string_tuple(item.get("constrained_columns")),
            str(item.get("referred_table")),
            _string_tuple(item.get("referred_columns")),
        )
        for item in foreign_keys
    }


def _expected_unique_columns(table: Table) -> set[tuple[str, ...]]:
    constraints = {
        tuple(column.name for column in constraint.columns)
        for constraint in table.constraints
        if isinstance(constraint, UniqueConstraint)
    }
    indexes = {
        tuple(column.name for column in index.columns) for index in table.indexes if index.unique
    }
    return constraints | indexes


def _actual_unique_columns(
    constraints: Sequence[Mapping[str, object]],
    indexes: Sequence[Mapping[str, object]],
) -> set[tuple[str, ...]]:
    columns = {_string_tuple(constraint.get("column_names")) for constraint in constraints}
    columns.update(
        _string_tuple(index.get("column_names")) for index in indexes if index.get("unique")
    )
    return columns


def _string_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        return ()
    return tuple(str(item) for item in value)


def _trigger_findings(
    connection: Connection,
    integrity_adapters: Sequence[IntegrityAdapter],
) -> list[AuditFinding]:
    rows = connection.exec_driver_sql(
        "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' ORDER BY name"
    ).all()
    definitions = {str(name): str(sql or "") for name, sql in rows}
    requirements: dict[str, TriggerRequirement] = {}
    exact_definitions = (
        *core_integrity_sqlite_trigger_definitions(),
        *provider_journal_sqlite_trigger_definitions(),
        *terminal_forecast_run_graph_sqlite_trigger_definitions(connection),
        *trading_browser_event_sqlite_trigger_definitions(),
        *trading_promotion_sqlite_trigger_definitions(),
        *provider_rate_card_sqlite_trigger_definitions(),
    )
    for expected_definition in exact_definitions:
        _merge_trigger_requirement(
            requirements,
            TriggerRequirement(
                name=expected_definition.name,
                exact_sql=expected_definition.sql,
            ),
        )
    for adapter in integrity_adapters:
        for requirement in adapter.required_triggers:
            _merge_trigger_requirement(requirements, requirement)
    findings: list[AuditFinding] = []
    for name in sorted(set(definitions) - set(requirements)):
        findings.append(
            AuditFinding(
                code="unexpected_integrity_trigger",
                severity=FindingSeverity.ERROR,
                subject=f"database/trigger/{name}",
                detail="trigger is not owned by this Oracle build",
            )
        )
    for name, requirement in requirements.items():
        actual_sql = definitions.get(name)
        if actual_sql is None:
            findings.append(
                AuditFinding(
                    code="missing_integrity_trigger",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/trigger/{name}",
                    detail="required append-only integrity trigger is missing",
                )
            )
            continue
        normalized = normalize_sqlite_ddl(actual_sql)
        mismatch = (
            normalized != requirement.exact_sql
            if requirement.exact_sql is not None
            else any(fragment not in normalized for fragment in requirement.fragments)
        )
        if mismatch:
            findings.append(
                AuditFinding(
                    code="integrity_trigger_mismatch",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/trigger/{name}",
                    detail="integrity trigger definition does not match its invariant",
                )
            )
    return findings


def _merge_trigger_requirement(
    requirements: dict[str, TriggerRequirement],
    requirement: TriggerRequirement,
) -> None:
    existing = requirements.get(requirement.name)
    if existing is not None and existing != requirement:
        raise CustodyError(f"integrity checks disagree about trigger {requirement.name!r}")
    requirements[requirement.name] = requirement


def _trading_ledger_findings(connection: Connection) -> list[AuditFinding]:
    tables = set(inspect(connection).get_table_names())
    if not {"ledger_transactions", "ledger_postings"} <= tables:
        return []
    rows = connection.exec_driver_sql(
        "SELECT transactions.id, transactions.portfolio_id, transactions.sequence, "
        "transactions.previous_hash, transactions.transaction_hash, "
        "COUNT(postings.posting_index), COALESCE(SUM(postings.amount_microdollars), 0) "
        "FROM ledger_transactions AS transactions "
        "LEFT JOIN ledger_postings AS postings ON postings.transaction_id = transactions.id "
        "GROUP BY transactions.id ORDER BY transactions.portfolio_id, transactions.sequence"
    ).all()
    findings: list[AuditFinding] = []
    prior_by_portfolio: dict[str, tuple[int, str]] = {}
    for transaction_id, portfolio_id, sequence, previous_hash, digest, count, total in rows:
        subject = f"ledger_transaction/{transaction_id}"
        if count < 2 or total != 0:
            findings.append(
                AuditFinding(
                    code="ledger_transaction_unbalanced",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="ledger transaction does not contain balanced postings",
                )
            )
        prior = prior_by_portfolio.get(str(portfolio_id))
        expected_sequence = 1 if prior is None else prior[0] + 1
        expected_previous = None if prior is None else prior[1]
        if sequence != expected_sequence or previous_hash != expected_previous:
            findings.append(
                AuditFinding(
                    code="ledger_chain_invalid",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="ledger transaction sequence or previous hash is invalid",
                )
            )
        prior_by_portfolio[str(portfolio_id)] = (int(sequence), str(digest))
    return findings


def _trading_hash_findings(connection: Connection) -> list[AuditFinding]:
    tables = set(inspect(connection).get_table_names())
    findings: list[AuditFinding] = []
    if {"ledger_transactions", "ledger_postings"} <= tables:
        findings.extend(_ledger_hash_findings(connection))
    if "order_events" in tables:
        findings.extend(_order_event_hash_findings(connection))
    if "trading_events" in tables:
        findings.extend(_trading_event_chain_findings(connection))
    return findings


def _ledger_hash_findings(connection: Connection) -> list[AuditFinding]:
    postings: dict[str, list[dict[str, object]]] = {}
    for row in connection.execute(
        select(LedgerPostingRow.__table__).order_by(
            LedgerPostingRow.transaction_id, LedgerPostingRow.posting_index
        )
    ).mappings():
        postings.setdefault(str(row["transaction_id"]), []).append(
            {
                key: row[key]
                for key in ("account", "amount_microdollars", "reference_type", "reference_id")
            }
        )
    findings: list[AuditFinding] = []
    for row in connection.execute(select(LedgerTransactionRow.__table__)).mappings():
        try:
            LedgerTransaction.model_validate(
                {
                    **dict(row),
                    "postings": postings.get(str(row["id"]), []),
                }
            )
        except ValueError:
            findings.append(
                AuditFinding(
                    code="ledger_transaction_hash_mismatch",
                    severity=FindingSeverity.ERROR,
                    subject=f"ledger_transaction/{row['id']}",
                    detail="ledger transaction content does not match its stored hash",
                )
            )
    return findings


def _order_event_hash_findings(connection: Connection) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    prior: dict[str, tuple[int, str]] = {}
    for row in connection.execute(
        select(OrderEventRow.__table__).order_by(
            OrderEventRow.order_intent_id, OrderEventRow.sequence
        )
    ).mappings():
        intent_id = str(row["order_intent_id"])
        subject = f"order_event/{intent_id}/{row['sequence']}"
        try:
            OrderEvent.model_validate(dict(row))
        except ValueError:
            findings.append(_trading_finding("order_event_hash_mismatch", subject))
        previous = prior.get(intent_id)
        expected = (1, None) if previous is None else (previous[0] + 1, previous[1])
        if (row["sequence"], row["previous_hash"]) != expected:
            findings.append(_trading_finding("order_event_chain_invalid", subject))
        prior[intent_id] = (int(row["sequence"]), str(row["event_hash"]))
    return findings


def _trading_event_chain_findings(connection: Connection) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    previous_hash: str | None = None
    for row in connection.execute(
        select(TradingEventRow.__table__).order_by(TradingEventRow.sequence)
    ).mappings():
        subject = f"trading_event/{row['sequence']}"
        expected_hash = sha256_json(
            {
                "topic": row["topic"],
                "resource_type": row["resource_type"],
                "resource_id": row["resource_id"],
                "resource_version": row["resource_version"],
                "payload": cast(JsonValue, row["payload"]),
                "created_at": utc_iso(row["created_at"]),
                "previous_hash": row["previous_hash"],
            }
        )
        if row["event_hash"] != expected_hash:
            findings.append(_trading_finding("trading_event_hash_mismatch", subject))
        if row["previous_hash"] != previous_hash:
            findings.append(_trading_finding("trading_event_chain_invalid", subject))
        previous_hash = str(row["event_hash"])
    return findings


def _trading_finding(code: str, subject: str) -> AuditFinding:
    return AuditFinding(
        code=code,
        severity=FindingSeverity.ERROR,
        subject=subject,
        detail="trading evidence does not match its hash chain",
    )


def _stored_hash_findings(connection: Connection) -> list[AuditFinding]:
    table_names = set(inspect(connection).get_table_names())
    findings: list[AuditFinding] = []
    if "config_snapshots" in table_names and _has_columns(
        connection,
        "config_snapshots",
        {"hash", "payload"},
    ):
        for digest, payload in connection.execute(
            select(ConfigSnapshotRow.hash, ConfigSnapshotRow.payload).order_by(
                ConfigSnapshotRow.hash
            )
        ):
            if not isinstance(payload, dict) or sha256_json(cast(JsonValue, payload)) != digest:
                findings.append(
                    AuditFinding(
                        code="config_hash_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=f"config_snapshot/{digest}",
                        detail="stored configuration does not match its digest",
                    )
                )
    if "operations" in table_names and _has_columns(
        connection,
        "operations",
        {
            "id",
            "status",
            "request_hash",
            "request_payload",
            "result_hash",
            "result_payload",
        },
    ):
        findings.extend(_operation_hash_findings(connection))
    if "operation_events" in table_names and _has_columns(
        connection,
        "operation_events",
        {
            "operation_id",
            "sequence",
            "event_kind",
            "operation_status",
            "stage_name",
            "stage_status",
            "payload",
            "created_at",
            "previous_hash",
            "event_hash",
        },
    ):
        findings.extend(_operation_event_findings(connection))
        if "operations" in table_names:
            findings.extend(_operation_projection_findings(connection))
    return findings


def _operation_hash_findings(connection: Connection) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    statement = select(
        OperationRow.id,
        OperationRow.status,
        OperationRow.request_hash,
        OperationRow.request_payload,
        OperationRow.result_hash,
        OperationRow.result_payload,
    ).order_by(OperationRow.id)
    for (
        operation_id,
        status,
        request_hash,
        request_payload,
        result_hash,
        result_payload,
    ) in connection.execute(statement):
        subject = f"operation/{operation_id}"
        if (
            not isinstance(request_payload, dict)
            or sha256_json(cast(JsonValue, request_payload)) != request_hash
        ):
            findings.append(
                AuditFinding(
                    code="operation_request_hash_mismatch",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="stored operation request does not match its digest",
                )
            )
        result_matches = (result_payload is None and result_hash is None) or (
            isinstance(result_payload, dict)
            and sha256_json(cast(JsonValue, result_payload)) == result_hash
        )
        if not result_matches:
            findings.append(
                AuditFinding(
                    code="operation_result_hash_mismatch",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="stored operation result does not match its digest",
                )
            )
        try:
            parsed_status = OperationStatus(status)
        except ValueError:
            parsed_status = None
            findings.append(
                AuditFinding(
                    code="operation_status_invalid",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail=f"stored operation status is invalid: {status!r}",
                )
            )
        if (
            parsed_status is not None
            and not parsed_status.is_terminal
            and (result_payload is not None or result_hash is not None)
        ):
            findings.append(
                AuditFinding(
                    code="nonterminal_operation_result",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="nonterminal operation has a stored result",
                )
            )
    return findings


def _operation_event_findings(connection: Connection) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    statement = select(
        OperationEventRow.operation_id,
        OperationEventRow.sequence,
        OperationEventRow.event_kind,
        OperationEventRow.operation_status,
        OperationEventRow.stage_name,
        OperationEventRow.stage_status,
        OperationEventRow.payload,
        OperationEventRow.created_at,
        OperationEventRow.previous_hash,
        OperationEventRow.event_hash,
    ).order_by(
        OperationEventRow.operation_id,
        OperationEventRow.sequence,
    )
    previous_by_operation: dict[str, str | None] = {}
    sequence_by_operation: dict[str, int] = {}
    for row in connection.execute(statement).mappings():
        operation_id = cast(str, row["operation_id"])
        sequence = cast(int, row["sequence"])
        expected_sequence = sequence_by_operation.get(operation_id, 0) + 1
        previous_hash = previous_by_operation.get(operation_id)
        subject = f"operation/{operation_id}/event/{sequence}"
        if sequence != expected_sequence:
            findings.append(
                AuditFinding(
                    code="operation_event_sequence_gap",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail=f"expected event sequence {expected_sequence}",
                )
            )
        raw_payload: object = row["payload"]
        if not isinstance(raw_payload, dict):
            findings.append(
                AuditFinding(
                    code="operation_event_payload_invalid",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail="event payload is not a JSON object",
                )
            )
        else:
            expected_hash = build_operation_event_hash(
                operation_id=operation_id,
                sequence=sequence,
                event_kind=cast(str, row["event_kind"]),
                operation_status=cast(str | None, row["operation_status"]),
                stage_name=cast(str | None, row["stage_name"]),
                stage_status=cast(str | None, row["stage_status"]),
                payload=cast(dict[str, JsonValue], raw_payload),
                created_at=cast(datetime, row["created_at"]),
                previous_hash=previous_hash,
            )
            if row["previous_hash"] != previous_hash or row["event_hash"] != expected_hash:
                findings.append(
                    AuditFinding(
                        code="operation_event_hash_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail="event does not match its hash-chain position",
                    )
                )
        sequence_by_operation[operation_id] = sequence
        previous_by_operation[operation_id] = cast(str, row["event_hash"])
    return findings


def _operation_projection_findings(connection: Connection) -> list[AuditFinding]:
    operation_ids = tuple(
        str(operation_id)
        for operation_id in connection.execute(
            select(OperationRow.id).order_by(OperationRow.id)
        ).scalars()
    )
    findings: list[AuditFinding] = []
    with Session(bind=connection) as session:
        repository = OperationRepository(session)
        for operation_id in operation_ids:
            try:
                record = repository.get(operation_id)
            except (OperationStateError, TypeError, ValueError):
                findings.append(
                    AuditFinding(
                        code="operation_projection_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=f"operation/{operation_id}",
                        detail=(
                            "hash-chained events do not reproduce the stored operation projection"
                        ),
                    )
                )
                continue
            if record is None:
                findings.append(
                    AuditFinding(
                        code="operation_projection_missing",
                        severity=FindingSeverity.ERROR,
                        subject=f"operation/{operation_id}",
                        detail="stored operation could not be read from its event history",
                    )
                )
    return findings


def _adapter_findings(
    connection: Connection,
    integrity_adapters: Sequence[IntegrityAdapter],
) -> list[AuditFinding]:
    table_names = set(inspect(connection).get_table_names())
    findings: list[AuditFinding] = []
    check_ids = {adapter.check_id for adapter in integrity_adapters}
    provider_tables = {"provider_attempts", "provider_attempt_receipts"}
    if provider_tables <= table_names and _PROVIDER_JOURNAL_CHECK_ID not in check_ids:
        findings.append(
            AuditFinding(
                code="required_integrity_adapter_missing",
                severity=FindingSeverity.ERROR,
                subject="database/provider_attempt_journal",
                detail="provider attempt journal validation was not supplied",
            )
        )
    for adapter in integrity_adapters:
        if isinstance(adapter, SnapshotIntegrityAdapter):
            findings.extend(_snapshot_adapter_findings(connection, adapter))
            continue
        if adapter.table not in table_names:
            findings.append(
                AuditFinding(
                    code="integrity_adapter_table_missing",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/{adapter.table}",
                    detail=f"integrity check {adapter.check_id!r} requires this table",
                )
            )
            continue
        metadata_table = ArtifactRow.metadata.tables.get(adapter.table)
        table = (
            metadata_table
            if metadata_table is not None
            else _reflect_table(connection, adapter.table)
        )
        if adapter.identity_column not in table.c:
            findings.append(
                AuditFinding(
                    code="integrity_adapter_identity_missing",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/{adapter.table}/{adapter.identity_column}",
                    detail=f"integrity check {adapter.check_id!r} cannot identify rows",
                )
            )
            continue
        identity = table.c[adapter.identity_column]
        statement = select(table).order_by(identity)
        for row in connection.execute(statement).mappings():
            detail = adapter.validate(cast(Mapping[str, object], row))
            if detail is None:
                continue
            if not isinstance(detail, str) or not detail:
                raise CustodyError(
                    f"integrity check {adapter.check_id!r} returned an invalid finding"
                )
            findings.append(
                AuditFinding(
                    code=adapter.finding_code,
                    severity=FindingSeverity.ERROR,
                    subject=f"{adapter.table}/{row[adapter.identity_column]}",
                    detail=detail,
                )
            )
    return findings


def _snapshot_adapter_findings(
    connection: Connection,
    adapter: SnapshotIntegrityAdapter,
) -> tuple[AuditFinding, ...]:
    findings = tuple(adapter.validate(connection))
    for finding in findings:
        if not all((finding.code, finding.subject, finding.detail)):
            raise CustodyError(f"integrity check {adapter.check_id!r} returned an invalid finding")
    return findings


def _provider_journal_findings(connection: Connection) -> tuple[AuditFinding, ...]:
    findings: list[AuditFinding] = []
    starts: dict[str, ProviderAttemptStart] = {}
    receipts: dict[str, ProviderAttemptReceipt] = {}
    table_names = set(inspect(connection).get_table_names())
    start_columns = {column.name for column in ProviderAttemptRow.__table__.columns}
    if "provider_attempts" in table_names and _has_columns(
        connection,
        "provider_attempts",
        start_columns,
    ):
        start_statement = select(ProviderAttemptRow.__table__).order_by(
            ProviderAttemptRow.attempt_id
        )
        for row in connection.execute(start_statement).mappings():
            attempt_id = str(row["attempt_id"])
            try:
                start = validate_provider_start_mapping(cast(Mapping[str, object], row))
            except ProviderReceiptIntegrityError as exc:
                findings.append(
                    AuditFinding(
                        code="provider_start_integrity_error",
                        severity=FindingSeverity.ERROR,
                        subject=f"provider_attempt/{attempt_id}",
                        detail=str(exc),
                    )
                )
                continue
            starts[attempt_id] = start

    receipt_columns = {column.name for column in ProviderAttemptReceiptRow.__table__.columns}
    if "provider_attempt_receipts" in table_names and _has_columns(
        connection,
        "provider_attempt_receipts",
        receipt_columns,
    ):
        receipt_statement = select(ProviderAttemptReceiptRow.__table__).order_by(
            ProviderAttemptReceiptRow.attempt_id
        )
        for row in connection.execute(receipt_statement).mappings():
            attempt_id = str(row["attempt_id"])
            terminal_start = starts.get(attempt_id)
            if terminal_start is None:
                findings.append(
                    AuditFinding(
                        code="provider_terminal_start_invalid",
                        severity=FindingSeverity.ERROR,
                        subject=f"provider_attempt/{attempt_id}/terminal",
                        detail="terminal receipt has no integrity-validated start row",
                    )
                )
                continue
            try:
                receipt = validate_provider_receipt_mapping(
                    cast(Mapping[str, object], row),
                    start=terminal_start,
                )
            except ProviderReceiptIntegrityError as exc:
                findings.append(
                    AuditFinding(
                        code="provider_terminal_integrity_error",
                        severity=FindingSeverity.ERROR,
                        subject=f"provider_attempt/{attempt_id}/terminal",
                        detail=str(exc),
                    )
                )
                continue
            receipts[attempt_id] = receipt
    findings.extend(_provider_authorization_findings(connection, starts=starts))
    findings.extend(
        _provider_trace_correlation_findings(
            connection,
            starts=starts,
            receipts=receipts,
        )
    )
    return tuple(findings)


def _provider_authorization_findings(
    connection: Connection,
    *,
    starts: Mapping[str, ProviderAttemptStart],
) -> list[AuditFinding]:
    if not starts:
        return []

    required_tables = {
        "forecast_runs": {column.name for column in ForecastRunRow.__table__.columns},
        "operation_events": {column.name for column in OperationEventRow.__table__.columns},
        "operations": {column.name for column in OperationRow.__table__.columns},
    }
    if any(
        table_name not in inspect(connection).get_table_names()
        or not _has_columns(connection, table_name, columns)
        for table_name, columns in required_tables.items()
    ):
        return [
            AuditFinding(
                code="provider_start_authorization_error",
                severity=FindingSeverity.ERROR,
                subject=f"provider_attempt/{attempt_id}",
                detail="provider authorization history is unavailable",
            )
            for attempt_id in sorted(starts)
        ]

    findings: list[AuditFinding] = []
    requests: dict[str, Mapping[str, object]] = {}
    starts_by_owner: dict[str, list[ProviderAttemptStart]] = {}
    with Session(bind=connection) as session:
        operations = OperationRepository(session)
        for attempt_id, start in sorted(starts.items()):
            starts_by_owner.setdefault(start.owner_operation_id, []).append(start)
            try:
                operation = operations.get(start.owner_operation_id)
                if operation is None:
                    raise ProviderPaidWorkAuthorizationError(
                        "provider attempt owner operation does not exist"
                    )
                run = session.get(ForecastRunRow, start.run_id)
                if run is None:
                    raise ProviderPaidWorkAuthorizationError(
                        "provider attempt forecast run does not exist"
                    )
                validated_request = validate_provider_paid_work_scope(
                    operation,
                    run,
                    start,
                )
            except (
                OperationStateError,
                ProviderPaidWorkAuthorizationError,
                TypeError,
                ValueError,
            ) as exc:
                findings.append(
                    AuditFinding(
                        code="provider_start_authorization_error",
                        severity=FindingSeverity.ERROR,
                        subject=f"provider_attempt/{attempt_id}",
                        detail=str(exc),
                    )
                )
                continue
            requests[start.owner_operation_id] = validated_request

    for owner_operation_id, owner_starts in sorted(starts_by_owner.items()):
        owner_request = requests.get(owner_operation_id)
        if owner_request is None:
            continue
        try:
            validate_provider_operation_ceiling(owner_request, owner_starts)
        except ProviderPaidWorkAuthorizationError as exc:
            findings.append(
                AuditFinding(
                    code="provider_operation_ceiling_error",
                    severity=FindingSeverity.ERROR,
                    subject=f"operation/{owner_operation_id}",
                    detail=str(exc),
                )
            )
    return findings


def _provider_trace_correlation_findings(
    connection: Connection,
    *,
    starts: Mapping[str, ProviderAttemptStart],
    receipts: Mapping[str, ProviderAttemptReceipt],
) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    references: dict[str, int] = {}
    table_names = set(inspect(connection).get_table_names())

    llm_columns = {
        "run_id",
        "sequence",
        "provider_attempt_id",
        "provider",
        "model",
        "input_tokens",
        "output_tokens",
        "retry_count",
        "provider_request_count",
        "status",
    }
    if "llm_calls" in table_names and _has_columns(
        connection,
        "llm_calls",
        llm_columns,
    ):
        llm_statement = select(
            LLMCallRow.run_id,
            LLMCallRow.sequence,
            LLMCallRow.provider_attempt_id,
            LLMCallRow.provider,
            LLMCallRow.model,
            LLMCallRow.input_tokens,
            LLMCallRow.output_tokens,
            LLMCallRow.retry_count,
            LLMCallRow.provider_request_count,
            LLMCallRow.status,
        ).where(LLMCallRow.provider_attempt_id.is_not(None))
        for row in connection.execute(llm_statement).mappings():
            attempt_id = str(row["provider_attempt_id"])
            references[attempt_id] = references.get(attempt_id, 0) + 1
            subject = f"llm_call/{row['run_id']}/{row['sequence']}"
            start = starts.get(attempt_id)
            if start is None:
                findings.append(
                    AuditFinding(
                        code="provider_trace_start_invalid",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail="trace has no integrity-validated provider start",
                    )
                )
                continue
            if (
                str(row["run_id"]) != start.run_id
                or start.provider.value != "vertex"
                or start.provider_operation.value != "generate_content"
                or row["provider"] != "vertex-gemini"
                or row["model"] != start.model
            ):
                findings.append(
                    AuditFinding(
                        code="provider_trace_shape_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail=("LLM trace does not match its Vertex generate_content start"),
                    )
                )
            receipt = receipts.get(attempt_id)
            if receipt is not None:
                findings.extend(
                    _llm_receipt_correlation_findings(
                        row=cast(Mapping[str, object], row),
                        receipt=receipt,
                        subject=subject,
                    )
                )

    tool_columns = {
        "id",
        "run_id",
        "provider_attempt_id",
        "tool_id",
        "cached",
        "succeeded",
    }
    if "tool_calls" in table_names and _has_columns(
        connection,
        "tool_calls",
        tool_columns,
    ):
        tool_statement = select(
            ToolCallRow.id,
            ToolCallRow.run_id,
            ToolCallRow.provider_attempt_id,
            ToolCallRow.tool_id,
            ToolCallRow.cached,
            ToolCallRow.succeeded,
        ).where(ToolCallRow.provider_attempt_id.is_not(None))
        for row in connection.execute(tool_statement).mappings():
            attempt_id = str(row["provider_attempt_id"])
            references[attempt_id] = references.get(attempt_id, 0) + 1
            subject = f"tool_call/{row['id']}"
            start = starts.get(attempt_id)
            if start is None:
                findings.append(
                    AuditFinding(
                        code="provider_trace_start_invalid",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail="trace has no integrity-validated provider start",
                    )
                )
                continue
            expected_operation = {
                "web_search": "search",
                "web_fetch": "scrape",
            }.get(str(row["tool_id"]))
            if (
                bool(row["cached"])
                or str(row["run_id"]) != start.run_id
                or start.provider.value != "firecrawl"
                or start.provider_operation.value != expected_operation
            ):
                findings.append(
                    AuditFinding(
                        code="provider_trace_shape_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail="tool trace does not match its Firecrawl provider start",
                    )
                )
            receipt = receipts.get(attempt_id)
            if (
                receipt is not None
                and bool(row["succeeded"])
                and receipt.terminal_status.value != "succeeded"
            ):
                findings.append(
                    AuditFinding(
                        code="provider_trace_terminal_mismatch",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail=("successful tool trace disagrees with provider terminal status"),
                    )
                )

    for attempt_id, count in sorted(references.items()):
        if count > 1:
            findings.append(
                AuditFinding(
                    code="provider_trace_reused",
                    severity=FindingSeverity.ERROR,
                    subject=f"provider_attempt/{attempt_id}",
                    detail=f"provider attempt is referenced by {count} traces",
                )
            )
        if attempt_id in starts and attempt_id not in receipts:
            findings.append(
                AuditFinding(
                    code="provider_trace_terminal_missing",
                    severity=FindingSeverity.ERROR,
                    subject=f"provider_attempt/{attempt_id}",
                    detail="terminal trace references an open provider attempt",
                )
            )

    interrupted_runs = _interrupted_run_completions(connection, table_names)
    for attempt_id, receipt in sorted(receipts.items()):
        status = receipt.terminal_status.value
        if status not in {"succeeded", "error"} or references.get(attempt_id, 0) != 0:
            continue
        start = starts.get(attempt_id)
        interrupted_at = interrupted_runs.get(start.run_id) if start is not None else None
        if interrupted_at is not None and receipt.finished_at <= interrupted_at:
            findings.append(
                AuditFinding(
                    code="provider_terminal_trace_interrupted",
                    severity=FindingSeverity.WARNING,
                    subject=f"provider_attempt/{attempt_id}/terminal",
                    detail=(
                        "terminal provider attempt finished before its run was interrupted, "
                        "so no execution trace was written"
                    ),
                )
            )
            continue
        findings.append(
            AuditFinding(
                code="provider_terminal_trace_missing",
                severity=FindingSeverity.ERROR,
                subject=f"provider_attempt/{attempt_id}/terminal",
                detail="terminal provider attempt has no execution trace",
            )
        )
    return findings


# Run traces are written only when a run ends, so a run stopped by a process
# exit or cancellation keeps billed receipts without traces. Its failed run row
# is the durable crash record that accounts for them.
_INTERRUPTED_RUN_ERROR_TYPES = ("ProcessInterrupted", "CancelledError")


def _interrupted_run_completions(
    connection: Connection,
    table_names: set[str],
) -> dict[str, datetime]:
    if "forecast_runs" not in table_names or not _has_columns(
        connection,
        "forecast_runs",
        {"id", "status", "error_type", "completed_at"},
    ):
        return {}
    statement = select(ForecastRunRow.id, ForecastRunRow.completed_at).where(
        ForecastRunRow.status == "failed",
        ForecastRunRow.error_type.in_(_INTERRUPTED_RUN_ERROR_TYPES),
        ForecastRunRow.completed_at.is_not(None),
    )
    return {
        str(run_id): normalize_utc(completed_at)
        for run_id, completed_at in connection.execute(statement)
        if completed_at is not None
    }


def _llm_receipt_correlation_findings(
    *,
    row: Mapping[str, object],
    receipt: ProviderAttemptReceipt,
    subject: str,
) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    trace_status = row["status"]
    terminal_status = receipt.terminal_status.value
    if (
        trace_status not in {"completed", "failed"}
        or (trace_status == "completed" and terminal_status != "succeeded")
        or (trace_status == "failed" and terminal_status == "succeeded")
    ):
        findings.append(
            AuditFinding(
                code="provider_trace_terminal_mismatch",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail="LLM trace status disagrees with provider terminal status",
            )
        )

    usage = receipt.observed_usage
    request_count = row["provider_request_count"]
    request_count_valid = (
        isinstance(request_count, int)
        and not isinstance(request_count, bool)
        and request_count >= usage.request_count_min
        and (usage.request_count_max is None or request_count <= usage.request_count_max)
    )
    if not request_count_valid:
        findings.append(
            AuditFinding(
                code="provider_trace_usage_mismatch",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail="LLM request count falls outside the provider receipt range",
            )
        )

    metadata_retry_count = receipt.metadata.retry_count
    if metadata_retry_count is not None and row["retry_count"] != metadata_retry_count:
        findings.append(
            AuditFinding(
                code="provider_trace_usage_mismatch",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail="LLM retry count disagrees with the provider receipt",
            )
        )

    token_pairs = (
        ("input", row["input_tokens"], usage.gemini_prompt_tokens),
        ("output", row["output_tokens"], usage.gemini_output_tokens),
    )
    for label, trace_tokens, receipt_tokens in token_pairs:
        if receipt_tokens is not None and trace_tokens != receipt_tokens:
            findings.append(
                AuditFinding(
                    code="provider_trace_usage_mismatch",
                    severity=FindingSeverity.ERROR,
                    subject=subject,
                    detail=f"LLM {label} tokens disagree with the provider receipt",
                )
            )
    return findings


def _validated_adapters(
    integrity_adapters: Sequence[IntegrityAdapter],
) -> tuple[IntegrityAdapter, ...]:
    adapters = tuple(integrity_adapters)
    for adapter in adapters:
        if (
            adapter.check_id == _PROVIDER_JOURNAL_CHECK_ID
            and adapter != provider_journal_integrity_adapter()
        ):
            raise CustodyError(
                "provider journal validation requires the built-in integrity adapter"
            )
    check_ids = [adapter.check_id for adapter in adapters]
    if len(set(check_ids)) != len(check_ids):
        raise CustodyError("integrity adapter check IDs must be unique")
    return tuple(sorted(adapters, key=lambda adapter: adapter.check_id))


def _artifact_inventory(connection: Connection) -> tuple[_ArtifactRecord, ...]:
    if "artifacts" not in inspect(connection).get_table_names() or not _has_columns(
        connection,
        "artifacts",
        {"sha256", "content_type", "byte_count"},
    ):
        return ()
    rows = connection.execute(
        select(
            ArtifactRow.sha256,
            ArtifactRow.content_type,
            ArtifactRow.byte_count,
        ).order_by(ArtifactRow.sha256)
    )
    return tuple(
        _ArtifactRecord(
            sha256=str(digest),
            content_type=str(content_type),
            byte_count=int(byte_count),
        )
        for digest, content_type, byte_count in rows
    )


def _artifact_reference_findings(
    connection: Connection,
    artifacts: Mapping[str, _ArtifactRecord],
) -> tuple[set[str], list[AuditFinding]]:
    references: set[str] = set()
    findings: list[AuditFinding] = []
    inspector = inspect(connection)
    table_names = set(inspector.get_table_names())
    metadata = MetaData()
    for reference in _ARTIFACT_REFERENCES:
        if reference.table not in table_names:
            continue
        table = Table(reference.table, metadata, autoload_with=connection)
        if reference.column not in table.c:
            findings.append(
                AuditFinding(
                    code="missing_artifact_reference_column",
                    severity=FindingSeverity.ERROR,
                    subject=f"database/{reference.table}/{reference.column}",
                    detail="expected artifact reference column is missing",
                )
            )
            continue
        digest_column = table.c[reference.column]
        primary_keys = tuple(table.primary_key.columns)
        columns = (*primary_keys, digest_column)
        statement = select(*columns).where(digest_column.is_not(None))
        if primary_keys:
            statement = statement.order_by(*primary_keys)
        for row in connection.execute(statement).mappings():
            value = row[reference.column]
            subject = _reference_subject(
                reference.table,
                tuple(column.name for column in primary_keys),
                row,
            )
            if not isinstance(value, str) or not _is_sha256(value):
                findings.append(
                    AuditFinding(
                        code="invalid_blob_reference",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail=f"{reference.column} is not a lowercase SHA-256 digest",
                    )
                )
                continue
            references.add(value)
            if value not in artifacts:
                findings.append(
                    AuditFinding(
                        code="unregistered_blob_reference",
                        severity=FindingSeverity.ERROR,
                        subject=subject,
                        detail=(f"{reference.column} points to {value}, which has no artifact row"),
                    )
                )
    return references, findings


def _reference_subject(
    table: str,
    primary_keys: Sequence[str],
    row: RowMapping,
) -> str:
    identity = ",".join(f"{column}={row[column]!r}" for column in primary_keys)
    return f"{table}[{identity}]" if identity else table


def _verify_artifact(
    blob_store: BlobStore,
    record: _ArtifactRecord,
) -> AuditFinding | None:
    subject = f"artifact/{record.sha256}"
    if not _is_sha256(record.sha256):
        return AuditFinding(
            code="invalid_artifact_digest",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail="artifact key is not a lowercase SHA-256 digest",
        )
    if record.byte_count < 0:
        return AuditFinding(
            code="invalid_artifact_byte_count",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail="artifact byte count is negative",
        )
    if not record.content_type:
        return AuditFinding(
            code="invalid_artifact_content_type",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail="artifact content type is empty",
        )
    try:
        content = blob_store.get_bytes(record.sha256)
    except FileNotFoundError:
        return AuditFinding(
            code="missing_blob",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail="registered artifact bytes are missing from the blob store",
        )
    except BlobIntegrityError as exc:
        return AuditFinding(
            code="blob_integrity_error",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail=str(exc),
        )
    except OSError as exc:
        return AuditFinding(
            code="blob_unreadable",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail=f"registered artifact bytes could not be read: {exc}",
        )
    if len(content) != record.byte_count:
        return AuditFinding(
            code="blob_byte_count_mismatch",
            severity=FindingSeverity.ERROR,
            subject=subject,
            detail=(f"artifact row records {record.byte_count} bytes, but blob has {len(content)}"),
        )
    return None


def _physical_blob_inventory(root: Path) -> tuple[set[str], list[AuditFinding]]:
    if not root.exists() and not root.is_symlink():
        return set(), []
    root_issue = _blob_root_issue(root)
    if root_issue is not None:
        return set(), [root_issue]

    digests: set[str] = set()
    findings: list[AuditFinding] = []
    stack = [root]
    while stack:
        directory = stack.pop()
        entries, issue = _blob_directory_entries(root, directory)
        if issue is not None:
            findings.append(issue)
            continue
        for entry in entries:
            directory_entry, digest, entry_issue = _inspect_blob_entry(root, entry)
            if directory_entry is not None:
                stack.append(directory_entry)
            if digest is not None:
                digests.add(digest)
            if entry_issue is not None:
                findings.append(entry_issue)
    return digests, findings


def _blob_root_issue(root: Path) -> AuditFinding | None:
    try:
        status = root.lstat()
    except OSError as exc:
        return AuditFinding(
            code="blob_root_unreadable",
            severity=FindingSeverity.ERROR,
            subject="blob_store",
            detail=f"blob root could not be inspected: {exc}",
        )
    if stat.S_ISDIR(status.st_mode):
        return None
    return AuditFinding(
        code="invalid_blob_root",
        severity=FindingSeverity.ERROR,
        subject="blob_store",
        detail="blob root is not a directory",
    )


def _blob_directory_entries(
    root: Path,
    directory: Path,
) -> tuple[list[os.DirEntry[str]], AuditFinding | None]:
    try:
        entries = sorted(os.scandir(directory), key=lambda entry: entry.name)
    except OSError as exc:
        return [], AuditFinding(
            code="blob_directory_unreadable",
            severity=FindingSeverity.ERROR,
            subject=str(directory.relative_to(root)),
            detail=f"blob directory could not be read: {exc}",
        )
    return entries, None


def _inspect_blob_entry(
    root: Path,
    entry: os.DirEntry[str],
) -> tuple[Path | None, str | None, AuditFinding | None]:
    path = Path(entry.path)
    relative = path.relative_to(root)
    subject = f"blob_store/{relative.as_posix()}"
    try:
        status = entry.stat(follow_symlinks=False)
    except OSError as exc:
        return (
            None,
            None,
            AuditFinding(
                code="blob_entry_unreadable",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail=f"blob entry could not be inspected: {exc}",
            ),
        )
    if stat.S_ISLNK(status.st_mode):
        return (
            None,
            None,
            AuditFinding(
                code="blob_symlink",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail="blob store contains a symbolic link",
            ),
        )
    if stat.S_ISDIR(status.st_mode):
        return path, None, None
    if not stat.S_ISREG(status.st_mode):
        return (
            None,
            None,
            AuditFinding(
                code="invalid_blob_entry",
                severity=FindingSeverity.ERROR,
                subject=subject,
                detail="blob entry is not a regular file",
            ),
        )
    digest = _digest_from_blob_path(relative)
    if digest is not None:
        return None, digest, None
    code = "stale_blob_temporary" if entry.name.endswith(".tmp") else "unknown_blob_file"
    return (
        None,
        None,
        AuditFinding(
            code=code,
            severity=FindingSeverity.WARNING,
            subject=subject,
            detail="file is outside the content-addressed blob layout",
        ),
    )


def _digest_from_blob_path(path: Path) -> str | None:
    parts = path.parts
    if len(parts) != 3:
        return None
    first, second, digest = parts
    if not _is_sha256(digest) or first != digest[:2] or second != digest[2:4]:
        return None
    return digest


def _table_names(connection: Connection) -> tuple[str, ...]:
    return tuple(
        sorted(
            table
            for table in inspect(connection).get_table_names()
            if not table.startswith("sqlite_")
        )
    )


def _column_names(connection: Connection, table_name: str) -> set[str]:
    return {str(column["name"]) for column in inspect(connection).get_columns(table_name)}


def _has_columns(
    connection: Connection,
    table_name: str,
    required: set[str],
) -> bool:
    return required <= _column_names(connection, table_name)


def _table_counts(connection: Connection) -> tuple[TableCount, ...]:
    counts: list[TableCount] = []
    quote = connection.dialect.identifier_preparer.quote
    for table in _table_names(connection):
        count = connection.exec_driver_sql(f"SELECT COUNT(*) FROM {quote(table)}").scalar_one()
        counts.append(TableCount(table=table, rows=int(count)))
    return tuple(counts)


def _reflect_table(connection: Connection, table_name: str) -> Table:
    return Table(table_name, MetaData(), autoload_with=connection)


def _ordered_rows(connection: Connection, table: Table) -> Iterable[RowMapping]:
    statement = select(table)
    order = tuple(table.primary_key.columns) or tuple(table.columns)
    if order:
        statement = statement.order_by(*order)
    return connection.execute(statement).mappings()


def _export_value(value: object) -> JsonValue:
    if isinstance(value, Mapping):
        return _export_mapping(value)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_export_value(item) for item in value]
    return _export_scalar(value)


def _export_mapping(value: Mapping[object, object]) -> dict[str, JsonValue]:
    if not all(isinstance(key, str) for key in value):
        raise CustodyError("cannot export a mapping with non-string keys")
    typed = cast(Mapping[str, object], value)
    return {key: _export_value(typed[key]) for key in sorted(typed)}


def _export_scalar(value: object) -> JsonValue:
    if value is None or isinstance(value, (str, int, bool)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise CustodyError("cannot export a non-finite floating-point value")
        return value
    if isinstance(value, datetime):
        return utc_iso(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return {"encoding": "base64", "data": base64.b64encode(value).decode("ascii")}
    raise CustodyError(f"cannot export value of type {type(value).__name__}")


def _csv_value(value: object) -> str:
    exported = _export_value(value)
    if exported is None:
        return ""
    if isinstance(exported, bool):
        return "true" if exported else "false"
    if isinstance(exported, (dict, list)):
        return canonical_json(exported)
    if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
        return f"'{value}"
    return str(exported)


def _online_sqlite_backup(source: Path, destination: Path) -> None:
    source_uri = f"{source.as_uri()}?mode=ro"
    try:
        with (
            sqlite3.connect(source_uri, uri=True) as source_connection,
            sqlite3.connect(destination) as destination_connection,
        ):
            source_connection.execute("PRAGMA query_only=ON")
            source_connection.backup(destination_connection)
            # The bundle must be one self-contained file even when the live store uses WAL.
            destination_connection.execute("PRAGMA journal_mode=DELETE")
            destination_connection.execute("PRAGMA foreign_keys=ON")
            destination_connection.commit()
    except sqlite3.Error as exc:
        raise CustodyError(f"could not create SQLite online backup: {exc}") from exc
    _fsync_file(destination)


def _extract_restore_staging(
    source: Path,
    receipt: BackupReceipt,
    *,
    database: Path,
    blob_root: Path,
    validation_limits: BackupValidationLimits,
) -> None:
    with _open_regular_binary(source) as bundle_file:
        _preflight_zip_container(bundle_file, validation_limits)
        with zipfile.ZipFile(bundle_file, mode="r") as archive:
            staged_receipt = _read_backup_receipt(archive, validation_limits)
            if staged_receipt != receipt:
                raise BackupValidationError("backup changed after initial validation")
            _validate_archive_members(archive, receipt, validation_limits)
            _require_staging_capacity(
                database.parent,
                receipt.database_byte_count,
                label="restore database staging",
            )
            _require_staging_capacity(
                blob_root.parent,
                sum(artifact.byte_count for artifact in receipt.artifacts),
                label="restore blob staging",
            )
            _extract_archive_member(
                archive,
                _BACKUP_DATABASE_NAME,
                database,
                expected_bytes=receipt.database_byte_count,
            )
            for artifact in receipt.artifacts:
                target = blob_root / artifact.sha256[:2] / artifact.sha256[2:4] / artifact.sha256
                _extract_archive_member(
                    archive,
                    artifact.archive_name,
                    target,
                    expected_bytes=artifact.byte_count,
                )


def _audit_restored_store(
    database: Path,
    blob_root: Path,
    adapters: Sequence[IntegrityAdapter],
) -> StoreAudit:
    engine = create_engine(URL.create("sqlite+pysqlite", database=str(database)))
    try:
        return audit_store(
            engine,
            BlobStore(blob_root),
            integrity_adapters=adapters,
        )
    finally:
        engine.dispose()


def _write_backup_archive(
    path: Path,
    *,
    database: Path,
    artifacts: Sequence[BackupArtifact],
    blob_store: BlobStore,
    receipt: BackupReceipt,
) -> None:
    try:
        with zipfile.ZipFile(
            path,
            mode="w",
            compression=zipfile.ZIP_DEFLATED,
            compresslevel=9,
            strict_timestamps=True,
        ) as archive:
            _write_zip_file(archive, _BACKUP_DATABASE_NAME, database)
            for artifact in artifacts:
                content = blob_store.get_bytes(artifact.sha256)
                if len(content) != artifact.byte_count:
                    raise BackupValidationError(
                        f"blob {artifact.sha256!r} changed while backup was written"
                    )
                _write_zip_bytes(archive, artifact.archive_name, content)
            receipt_bytes = canonical_json(receipt.as_json()).encode("utf-8")
            _write_zip_bytes(archive, _BACKUP_RECEIPT_NAME, receipt_bytes)
    except (OSError, zipfile.BadZipFile, BlobIntegrityError) as exc:
        raise CustodyError(f"could not write backup bundle: {exc}") from exc
    _fsync_file(path)


def _write_zip_bytes(archive: zipfile.ZipFile, name: str, content: bytes) -> None:
    info = zipfile.ZipInfo(filename=name, date_time=(1980, 1, 1, 0, 0, 0))
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = 0o600 << 16
    archive.writestr(info, content, compresslevel=9)


def _write_zip_file(archive: zipfile.ZipFile, name: str, source: Path) -> None:
    info = zipfile.ZipInfo(filename=name, date_time=(1980, 1, 1, 0, 0, 0))
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = 0o600 << 16
    with source.open("rb") as input_file, archive.open(info, mode="w") as output_file:
        shutil.copyfileobj(input_file, output_file, length=1024 * 1024)


@contextmanager
def _open_regular_binary(path: Path) -> Iterator[BinaryIO]:
    flags = os.O_RDONLY | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
    descriptor = -1
    try:
        descriptor = os.open(path, flags)
        status = os.fstat(descriptor)
        if not stat.S_ISREG(status.st_mode):
            raise BackupValidationError("backup bundle must be a regular file")
        opened = os.fdopen(descriptor, mode="rb")
        descriptor = -1
        with opened:
            yield cast(BinaryIO, opened)
    except OSError as exc:
        raise BackupValidationError(f"could not open backup bundle: {exc}") from exc
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _preflight_zip_container(
    source: BinaryIO,
    limits: BackupValidationLimits,
) -> None:
    archive_size = os.fstat(source.fileno()).st_size
    if archive_size > limits.max_archive_bytes:
        raise BackupValidationError("backup exceeds its compressed archive byte limit")
    if archive_size < _ZIP_EOCD.size:
        raise BackupValidationError("backup has no valid ZIP end record")

    tail_size = min(archive_size, _ZIP_EOCD.size + _ZIP_MAX_COMMENT_BYTES)
    source.seek(archive_size - tail_size)
    tail = source.read(tail_size)
    if len(tail) != tail_size:
        raise BackupValidationError("backup ZIP end record could not be read")
    relative_offset = tail.rfind(_ZIP_EOCD_SIGNATURE)
    if relative_offset < 0 or len(tail) - relative_offset < _ZIP_EOCD.size:
        raise BackupValidationError("backup has no valid ZIP end record")
    try:
        (
            signature,
            disk_number,
            central_disk,
            entries_on_disk,
            total_entries,
            central_size,
            central_offset,
            comment_size,
        ) = _ZIP_EOCD.unpack_from(tail, relative_offset)
    except struct.error as exc:
        raise BackupValidationError("backup ZIP end record is malformed") from exc
    if signature != _ZIP_EOCD_SIGNATURE or relative_offset + _ZIP_EOCD.size + comment_size != len(
        tail
    ):
        raise BackupValidationError("backup ZIP end record is malformed")
    eocd_offset = archive_size - tail_size + relative_offset
    uses_zip64 = (
        entries_on_disk == 0xFFFF
        or total_entries == 0xFFFF
        or central_size == 0xFFFFFFFF
        or central_offset == 0xFFFFFFFF
    )
    central_end = eocd_offset
    if uses_zip64:
        locator_offset = eocd_offset - _ZIP64_LOCATOR.size
        locator = _read_file_range(source, locator_offset, _ZIP64_LOCATOR.size)
        try:
            locator_signature, locator_disk, zip64_offset, disk_count = _ZIP64_LOCATOR.unpack(
                locator
            )
        except struct.error as exc:
            raise BackupValidationError("backup ZIP64 locator is malformed") from exc
        if locator_signature != _ZIP64_LOCATOR_SIGNATURE or locator_disk != 0 or disk_count != 1:
            raise BackupValidationError("backup ZIP64 locator is invalid")
        zip64_record = _read_file_range(source, zip64_offset, _ZIP64_EOCD.size)
        try:
            (
                zip64_signature,
                zip64_record_size,
                _version_made,
                _version_needed,
                disk_number,
                central_disk,
                entries_on_disk,
                total_entries,
                central_size,
                central_offset,
            ) = _ZIP64_EOCD.unpack(zip64_record)
        except struct.error as exc:
            raise BackupValidationError("backup ZIP64 end record is malformed") from exc
        if (
            zip64_signature != _ZIP64_EOCD_SIGNATURE
            or zip64_record_size < _ZIP64_EOCD.size - 12
            or zip64_offset + 12 + zip64_record_size != locator_offset
        ):
            raise BackupValidationError("backup ZIP64 end record is invalid")
        central_end = zip64_offset

    if disk_number != 0 or central_disk != 0 or entries_on_disk != total_entries:
        raise BackupValidationError("multi-disk backup archives are not supported")
    if total_entries > limits.max_members:
        raise BackupValidationError("backup exceeds its archive member limit")
    if central_size > limits.max_central_directory_bytes:
        raise BackupValidationError("backup central directory exceeds its byte limit")
    if central_offset + central_size != central_end:
        raise BackupValidationError("backup central directory bounds are invalid")


def _read_file_range(source: BinaryIO, offset: int, byte_count: int) -> bytes:
    if offset < 0:
        raise BackupValidationError("backup ZIP structure has a negative offset")
    source.seek(offset)
    content = source.read(byte_count)
    if len(content) != byte_count:
        raise BackupValidationError("backup ZIP structure is truncated")
    return content


def _require_staging_capacity(path: Path, byte_count: int, *, label: str) -> None:
    try:
        available = shutil.disk_usage(path).free
    except OSError as exc:
        raise BackupValidationError(f"could not inspect {label} capacity") from exc
    if byte_count > available:
        raise BackupValidationError(f"insufficient free space for {label}")


def _read_backup_receipt(
    archive: zipfile.ZipFile,
    limits: BackupValidationLimits,
) -> BackupReceipt:
    receipt_infos = [info for info in archive.infolist() if info.filename == _BACKUP_RECEIPT_NAME]
    if len(receipt_infos) != 1:
        raise BackupValidationError("backup must contain exactly one receipt")
    info = receipt_infos[0]
    _validate_archive_member_info(info)
    _validate_member_budget(
        info,
        max_bytes=limits.max_receipt_bytes,
        max_compression_ratio=limits.max_compression_ratio,
    )
    try:
        raw = _read_archive_member_bytes(
            archive,
            info,
            max_bytes=limits.max_receipt_bytes,
        )
        parsed: object = json.loads(raw.decode("utf-8"))
    except (KeyError, UnicodeError, json.JSONDecodeError) as exc:
        raise BackupValidationError("backup receipt is not valid UTF-8 JSON") from exc
    return _parse_backup_receipt(parsed)


def _parse_backup_receipt(value: object) -> BackupReceipt:
    payload = _required_object(value, label="backup receipt")
    _require_keys(
        payload,
        {"schema", "created_at", "database", "artifacts", "audit"},
        label="backup receipt",
    )
    if payload["schema"] != _BACKUP_SCHEMA:
        raise BackupValidationError("backup receipt has an unsupported schema")
    created_at = _required_datetime(payload["created_at"], label="backup created_at")
    database = _required_object(payload["database"], label="backup database")
    _require_keys(database, {"name", "sha256", "byte_count"}, label="backup database")
    if database["name"] != _BACKUP_DATABASE_NAME:
        raise BackupValidationError("backup database entry name is invalid")
    database_sha256 = _required_digest(database["sha256"], label="backup database digest")
    database_byte_count = _required_nonnegative_int(
        database["byte_count"], label="backup database byte count"
    )

    raw_artifacts = payload["artifacts"]
    if not isinstance(raw_artifacts, list):
        raise BackupValidationError("backup artifacts must be a list")
    artifacts: list[BackupArtifact] = []
    for index, raw_artifact in enumerate(raw_artifacts):
        artifact = _required_object(raw_artifact, label=f"backup artifact {index}")
        _require_keys(
            artifact,
            {"sha256", "byte_count"},
            label=f"backup artifact {index}",
        )
        artifacts.append(
            BackupArtifact(
                sha256=_required_digest(
                    artifact["sha256"], label=f"backup artifact {index} digest"
                ),
                byte_count=_required_nonnegative_int(
                    artifact["byte_count"],
                    label=f"backup artifact {index} byte count",
                ),
            )
        )
    if tuple(artifacts) != tuple(sorted(artifacts, key=lambda artifact: artifact.sha256)):
        raise BackupValidationError("backup artifacts are not in canonical order")
    if len({artifact.sha256 for artifact in artifacts}) != len(artifacts):
        raise BackupValidationError("backup receipt repeats an artifact digest")
    audit = _parse_store_audit(payload["audit"])
    if not audit.ok:
        raise BackupValidationError("backup receipt records a failed source audit")
    if audit.artifact_records != len(artifacts) or audit.verified_blobs != len(artifacts):
        raise BackupValidationError(
            "backup receipt artifact list is inconsistent with its source audit"
        )
    return BackupReceipt(
        created_at=created_at,
        database_sha256=database_sha256,
        database_byte_count=database_byte_count,
        artifacts=tuple(artifacts),
        audit=audit,
    )


def _parse_store_audit(value: object) -> StoreAudit:
    payload = _required_object(value, label="backup audit")
    _require_keys(
        payload,
        {
            "schema_version",
            "integrity_checks",
            "table_counts",
            "artifact_records",
            "referenced_blobs",
            "verified_blobs",
            "physical_blobs",
            "ok",
            "error_count",
            "warning_count",
            "findings",
        },
        label="backup audit",
    )
    schema_version = payload["schema_version"]
    if schema_version is not None:
        schema_version = _required_nonnegative_int(
            schema_version, label="backup audit schema version"
        )
    integrity_checks = _parse_integrity_checks(payload["integrity_checks"])
    counts = _parse_table_counts(payload["table_counts"])
    findings = _parse_audit_findings(payload["findings"])
    audit = StoreAudit(
        schema_version=schema_version,
        integrity_checks=integrity_checks,
        table_counts=tuple(counts),
        artifact_records=_required_nonnegative_int(
            payload["artifact_records"], label="backup audit artifact count"
        ),
        referenced_blobs=_required_nonnegative_int(
            payload["referenced_blobs"], label="backup audit reference count"
        ),
        verified_blobs=_required_nonnegative_int(
            payload["verified_blobs"], label="backup audit verified count"
        ),
        physical_blobs=_required_nonnegative_int(
            payload["physical_blobs"], label="backup audit physical count"
        ),
        findings=tuple(findings),
    )
    claimed_ok = payload["ok"]
    if not isinstance(claimed_ok, bool) or claimed_ok != audit.ok:
        raise BackupValidationError("backup audit ok flag is inconsistent")
    claimed_error_count = _required_nonnegative_int(
        payload["error_count"], label="backup audit error count"
    )
    if claimed_error_count != audit.error_count:
        raise BackupValidationError("backup audit error count is inconsistent")
    claimed_warning_count = _required_nonnegative_int(
        payload["warning_count"], label="backup audit warning count"
    )
    if claimed_warning_count != audit.warning_count:
        raise BackupValidationError("backup audit warning count is inconsistent")
    return audit


def _parse_integrity_checks(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise BackupValidationError("backup audit integrity checks must be a list")
    checks = tuple(_required_string(item, label="backup audit integrity check") for item in value)
    if checks != tuple(sorted(set(checks))):
        raise BackupValidationError("backup audit integrity checks are not unique and canonical")
    return checks


def _parse_table_counts(value: object) -> tuple[TableCount, ...]:
    if not isinstance(value, list):
        raise BackupValidationError("backup audit table counts must be a list")
    counts = tuple(_parse_table_count(item, index) for index, item in enumerate(value))
    if counts != tuple(sorted(counts, key=lambda count: count.table)):
        raise BackupValidationError("backup audit table counts are not in canonical order")
    if len({count.table for count in counts}) != len(counts):
        raise BackupValidationError("backup audit repeats a table count")
    return counts


def _parse_table_count(value: object, index: int) -> TableCount:
    payload = _required_object(value, label=f"backup table count {index}")
    _require_keys(payload, {"table", "rows"}, label=f"backup table count {index}")
    return TableCount(
        table=_required_string(payload["table"], label="backup table name"),
        rows=_required_nonnegative_int(payload["rows"], label="backup table rows"),
    )


def _parse_audit_findings(value: object) -> tuple[AuditFinding, ...]:
    if not isinstance(value, list):
        raise BackupValidationError("backup audit findings must be a list")
    findings = tuple(_parse_audit_finding(item, index) for index, item in enumerate(value))
    if findings != tuple(sorted(findings, key=_finding_sort_key)):
        raise BackupValidationError("backup audit findings are not in canonical order")
    return findings


def _parse_audit_finding(value: object, index: int) -> AuditFinding:
    payload = _required_object(value, label=f"backup finding {index}")
    _require_keys(
        payload,
        {"code", "severity", "subject", "detail"},
        label=f"backup finding {index}",
    )
    raw_severity = _required_string(payload["severity"], label="backup finding severity")
    try:
        severity = FindingSeverity(raw_severity)
    except ValueError as exc:
        raise BackupValidationError("backup finding severity is invalid") from exc
    return AuditFinding(
        code=_required_string(payload["code"], label="backup finding code"),
        severity=severity,
        subject=_required_string(payload["subject"], label="backup finding subject"),
        detail=_required_string(payload["detail"], label="backup finding detail"),
    )


def _validate_archive_members(
    archive: zipfile.ZipFile,
    receipt: BackupReceipt,
    limits: BackupValidationLimits,
) -> None:
    infos = archive.infolist()
    if len(infos) > limits.max_members:
        raise BackupValidationError("backup exceeds its archive member limit")
    for info in infos:
        _validate_archive_member_info(info)
    names = [info.filename for info in infos]
    if len(names) != len(set(names)):
        raise BackupValidationError("backup contains duplicate archive members")
    expected = {
        _BACKUP_DATABASE_NAME,
        _BACKUP_RECEIPT_NAME,
        *(artifact.archive_name for artifact in receipt.artifacts),
    }
    if set(names) != expected:
        raise BackupValidationError("backup members do not match its receipt")
    info_by_name = {info.filename: info for info in infos}
    database_info = info_by_name[_BACKUP_DATABASE_NAME]
    _validate_member_budget(
        database_info,
        max_bytes=limits.max_database_bytes,
        max_compression_ratio=limits.max_compression_ratio,
    )
    receipt_info = info_by_name[_BACKUP_RECEIPT_NAME]
    _validate_member_budget(
        receipt_info,
        max_bytes=limits.max_receipt_bytes,
        max_compression_ratio=limits.max_compression_ratio,
    )
    total_bytes = sum(info.file_size for info in infos)
    if total_bytes > limits.max_total_uncompressed_bytes:
        raise BackupValidationError("backup exceeds its total uncompressed byte limit")
    if database_info.file_size != receipt.database_byte_count:
        raise BackupValidationError("backup database byte count does not match its receipt")
    if (
        _hash_archive_member(
            archive,
            _BACKUP_DATABASE_NAME,
            expected_bytes=receipt.database_byte_count,
        )
        != receipt.database_sha256
    ):
        raise BackupValidationError("backup database digest does not match its receipt")
    for artifact in receipt.artifacts:
        info = info_by_name[artifact.archive_name]
        _validate_member_budget(
            info,
            max_bytes=limits.max_artifact_bytes,
            max_compression_ratio=limits.max_compression_ratio,
        )
        if info.file_size != artifact.byte_count:
            raise BackupValidationError(
                f"backup blob {artifact.sha256!r} byte count does not match its receipt"
            )
        if (
            _hash_archive_member(
                archive,
                artifact.archive_name,
                expected_bytes=artifact.byte_count,
            )
            != artifact.sha256
        ):
            raise BackupValidationError(
                f"backup blob {artifact.sha256!r} digest does not match its receipt"
            )


def _validate_archive_member_info(info: zipfile.ZipInfo) -> None:
    name = info.filename
    path = PurePosixPath(name)
    if (
        not name
        or "\\" in name
        or path.is_absolute()
        or ".." in path.parts
        or info.is_dir()
        or info.file_size < 0
        or info.compress_size < 0
    ):
        raise BackupValidationError("backup contains an unsafe archive member path")
    if info.flag_bits & 0x1:
        raise BackupValidationError("backup contains an encrypted archive member")
    if info.compress_type not in {zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED}:
        raise BackupValidationError("backup contains an unsupported compression method")
    mode = (info.external_attr >> 16) & 0xFFFF
    file_type = stat.S_IFMT(mode)
    if file_type not in {0, stat.S_IFREG}:
        raise BackupValidationError("backup contains a non-regular archive member")


def _validate_member_budget(
    info: zipfile.ZipInfo,
    *,
    max_bytes: int,
    max_compression_ratio: float,
) -> None:
    if info.file_size > max_bytes:
        raise BackupValidationError(
            f"backup member {info.filename!r} exceeds its uncompressed byte limit"
        )
    if info.file_size == 0:
        return
    if info.compress_size == 0:
        raise BackupValidationError(
            f"backup member {info.filename!r} has an invalid compressed size"
        )
    if info.file_size / info.compress_size > max_compression_ratio:
        raise BackupValidationError(
            f"backup member {info.filename!r} exceeds its compression ratio limit"
        )


def _read_archive_member_bytes(
    archive: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    *,
    max_bytes: int,
) -> bytes:
    with archive.open(info, mode="r") as source:
        content = source.read(max_bytes + 1)
        if len(content) > max_bytes or source.read(1):
            raise BackupValidationError(
                f"backup member {info.filename!r} exceeded its declared byte limit"
            )
    if len(content) != info.file_size:
        raise BackupValidationError(
            f"backup member {info.filename!r} did not match its declared size"
        )
    return content


def _hash_archive_member(
    archive: zipfile.ZipFile,
    name: str,
    *,
    expected_bytes: int,
) -> str:
    digest = hashlib.sha256()
    byte_count = 0
    with archive.open(name, mode="r") as source:
        while chunk := source.read(1024 * 1024):
            byte_count += len(chunk)
            if byte_count > expected_bytes:
                raise BackupValidationError(
                    f"backup member {name!r} exceeded its declared byte count"
                )
            digest.update(chunk)
    if byte_count != expected_bytes:
        raise BackupValidationError(f"backup member {name!r} did not match its declared byte count")
    return digest.hexdigest()


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _extract_archive_member(
    archive: zipfile.ZipFile,
    name: str,
    target: Path,
    *,
    expected_bytes: int,
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    close_on_exec = getattr(os, "O_CLOEXEC", 0)
    descriptor = os.open(target, flags | close_on_exec, 0o600)
    byte_count = 0
    try:
        with (
            archive.open(name, mode="r") as source,
            os.fdopen(
                descriptor,
                mode="wb",
            ) as destination,
        ):
            descriptor = -1
            while chunk := source.read(1024 * 1024):
                byte_count += len(chunk)
                if byte_count > expected_bytes:
                    raise BackupValidationError(
                        f"backup member {name!r} exceeded its declared byte count"
                    )
                destination.write(chunk)
            if byte_count != expected_bytes:
                raise BackupValidationError(
                    f"backup member {name!r} did not match its declared byte count"
                )
            destination.flush()
            os.fsync(destination.fileno())
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def _validate_restore_layout(database: Path, blob_root: Path) -> None:
    if database == blob_root or blob_root in database.parents or database in blob_root.parents:
        raise BackupRestoreError("restore database and blob root must be separate paths")


def _preflight_restore_targets(database: Path, blob_root: Path) -> None:
    if database.exists() or database.is_symlink():
        raise BackupRestoreError("restore database destination already exists")
    if not blob_root.exists() and not blob_root.is_symlink():
        return
    _require_empty_blob_root(blob_root)


def _require_empty_blob_root(blob_root: Path) -> None:
    try:
        status = blob_root.lstat()
    except OSError as exc:
        raise BackupRestoreError("restore blob destination cannot be inspected") from exc
    if stat.S_ISLNK(status.st_mode) or not stat.S_ISDIR(status.st_mode):
        raise BackupRestoreError("restore blob destination must be an empty directory, not a link")
    try:
        with os.scandir(blob_root) as entries:
            has_entries = next(entries, None) is not None
    except OSError as exc:
        raise BackupRestoreError("restore blob destination cannot be read") from exc
    if has_entries:
        raise BackupRestoreError("restore blob destination must be empty")


def _prepare_destination_parent(
    parent: Path,
    *,
    label: str,
    error_type: type[CustodyError],
) -> None:
    for component in (parent, *parent.parents):
        if component.is_symlink():
            raise error_type(f"destination {label} has a symbolic-link path component")
    missing: list[Path] = []
    cursor = parent
    while not cursor.exists():
        missing.append(cursor)
        if cursor == cursor.parent:
            break
        cursor = cursor.parent
    try:
        parent.mkdir(parents=True, exist_ok=True)
        status = parent.lstat()
    except OSError as exc:
        raise error_type(f"could not prepare destination {label}") from exc
    if stat.S_ISLNK(status.st_mode) or not stat.S_ISDIR(status.st_mode):
        raise error_type(f"destination {label} must be a directory, not a link")
    for directory in reversed(missing):
        _fsync_directory(directory)
        _fsync_directory(directory.parent)
    if not missing:
        _fsync_directory(parent)


def _ensure_empty_blob_root(blob_root: Path) -> None:
    if blob_root.exists() or blob_root.is_symlink():
        _require_empty_blob_root(blob_root)
        return
    try:
        blob_root.mkdir()
    except FileExistsError:
        _require_empty_blob_root(blob_root)
        return
    except OSError as exc:
        raise BackupRestoreError("could not create restore blob destination") from exc
    _fsync_directory(blob_root.parent)


def _restore_blob_target(blob_root: Path, digest: str) -> Path:
    directories = (blob_root / digest[:2], blob_root / digest[:2] / digest[2:4])
    for directory in directories:
        try:
            directory.mkdir()
        except FileExistsError as exc:
            try:
                status = directory.lstat()
            except OSError as inspection_error:
                raise BackupRestoreError(
                    f"restore blob directory cannot be inspected: {directory}"
                ) from inspection_error
            if stat.S_ISLNK(status.st_mode) or not stat.S_ISDIR(status.st_mode):
                raise BackupRestoreError(
                    f"restore blob directory is not safe: {directory}"
                ) from exc
        except OSError as exc:
            raise BackupRestoreError(
                f"could not create restore blob directory: {directory}"
            ) from exc
        else:
            _fsync_directory(directory.parent)
    return directories[-1] / digest


def _fsync_restore_blob_tree(
    blob_root: Path,
    artifacts: Sequence[BackupArtifact],
) -> None:
    directories = {blob_root}
    for artifact in artifacts:
        first = blob_root / artifact.sha256[:2]
        directories.update((first, first / artifact.sha256[2:4]))
    for directory in sorted(directories, key=lambda path: len(path.parts), reverse=True):
        _fsync_directory(directory)
    _fsync_directory(blob_root.parent)


def _restore_publication_state(
    database: Path,
    blob_root: Path,
    artifacts: Sequence[BackupArtifact],
) -> tuple[tuple[str, ...], bool]:
    blobs = tuple(
        artifact.sha256
        for artifact in artifacts
        if _is_regular_path(
            blob_root / artifact.sha256[:2] / artifact.sha256[2:4] / artifact.sha256
        )
    )
    return blobs, _is_regular_path(database)


def _is_regular_path(path: Path) -> bool:
    try:
        status = path.lstat()
    except OSError:
        return False
    return stat.S_ISREG(status.st_mode)


def _require_regular_source_database(path: Path) -> Path:
    source = path.absolute()
    status = _lstat(source, label="source database")
    if stat.S_ISLNK(status.st_mode) or not stat.S_ISREG(status.st_mode):
        raise CustodyError("source database must be a regular file, not a link")
    return source


def _require_regular_file(path: Path, *, label: str) -> Path:
    target = path.absolute()
    status = _lstat(target, label=label)
    if stat.S_ISLNK(status.st_mode) or not stat.S_ISREG(status.st_mode):
        raise BackupValidationError(f"{label} must be a regular file, not a link")
    return target


def _lstat(path: Path, *, label: str) -> os.stat_result:
    try:
        return path.lstat()
    except FileNotFoundError as exc:
        raise CustodyError(f"{label} does not exist: {path}") from exc
    except OSError as exc:
        raise CustodyError(f"could not inspect {label}: {exc}") from exc


def _require_absent_file(path: Path, *, label: str) -> None:
    if path.exists() or path.is_symlink():
        raise CustodyError(f"{label} already exists: {path}")


def _temporary_file(parent: Path, *, prefix: str) -> Path:
    descriptor, name = tempfile.mkstemp(prefix=prefix, suffix=".tmp", dir=parent)
    os.close(descriptor)
    return Path(name)


def _publish_file_without_replacement(
    source: Path,
    destination: Path,
    *,
    label: str = "backup destination",
) -> None:
    try:
        os.link(source, destination)
    except FileExistsError as exc:
        raise CustodyError(f"{label} already exists: {destination}") from exc
    except OSError as exc:
        raise CustodyError(f"could not publish {label}: {exc}") from exc
    _fsync_directory(destination.parent)


def _remove_file(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        return


def _fsync_file(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _fsync_directory(path: Path) -> None:
    directory_flag = getattr(os, "O_DIRECTORY", None)
    if directory_flag is None:
        return
    descriptor = os.open(path, os.O_RDONLY | directory_flag)
    try:
        os.fsync(descriptor)
    except OSError as exc:
        unsupported = {errno.EINVAL}
        for name in ("ENOTSUP", "EOPNOTSUPP"):
            value = getattr(errno, name, None)
            if value is not None:
                unsupported.add(value)
        if exc.errno not in unsupported:
            raise
    finally:
        os.close(descriptor)


def _required_object(value: object, *, label: str) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise BackupValidationError(f"{label} must be a JSON object")
    return cast(dict[str, object], value)


def _require_keys(value: Mapping[str, object], expected: set[str], *, label: str) -> None:
    if set(value) != expected:
        raise BackupValidationError(f"{label} has unexpected fields")


def _required_string(value: object, *, label: str) -> str:
    if not isinstance(value, str) or not value:
        raise BackupValidationError(f"{label} must be a nonempty string")
    return value


def _required_nonnegative_int(value: object, *, label: str) -> int:
    if type(value) is not int or value < 0:
        raise BackupValidationError(f"{label} must be a nonnegative integer")
    return value


def _required_digest(value: object, *, label: str) -> str:
    digest = _required_string(value, label=label)
    if not _is_sha256(digest):
        raise BackupValidationError(f"{label} must be a lowercase SHA-256 digest")
    return digest


def _required_datetime(value: object, *, label: str) -> datetime:
    raw = _required_string(value, label=label)
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise BackupValidationError(f"{label} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise BackupValidationError(f"{label} must include a UTC offset")
    return parsed.astimezone(UTC)


def _is_sha256(value: str) -> bool:
    return len(value) == _SHA256_LENGTH and set(value) <= _HEX_DIGITS


def _finding_sort_key(finding: AuditFinding) -> tuple[int, str, str, str]:
    severity = 0 if finding.severity is FindingSeverity.ERROR else 1
    return severity, finding.code, finding.subject, finding.detail
