from __future__ import annotations

import os
import secrets
import stat
from collections.abc import Callable
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal, cast

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import AwareDatetime, Field
from sqlalchemy import Engine
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import Settings
from oracle.core.time import utc_now
from oracle.core.types import OracleModel
from oracle.observability.provider_receipts import (
    AuthorizationBreachStatus,
    ProviderAttemptRecord,
    ProviderName,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import (
    AuditFinding,
    BackupReceipt,
    BackupValidationError,
    CustodyError,
    StoreAudit,
    audit_store,
    create_backup_bundle,
    provider_journal_integrity_adapter,
    validate_backup_bundle,
)
from oracle.persistence.provider_receipts import (
    ProviderAttemptReceiptRepository,
    ProviderReceiptIntegrityError,
)
from oracle.persistence.session import session_scope
from oracle.workspace import RuntimeLayout

MAX_PROVIDER_ATTEMPTS_PER_PAGE = 200
MAX_PROVIDER_ATTEMPT_OFFSET = 1_000_000
MAX_PROVIDER_SUMMARY_ATTEMPTS = 50_000
MAX_BACKUP_DIRECTORY_ENTRIES = 2_000
MAX_LOCAL_BACKUPS = 200
MAX_AUDIT_FINDINGS = 500


class ProviderTerminalFilter(StrEnum):
    OPEN = "open"
    SUCCEEDED = "succeeded"
    ERROR = "error"
    CANCELLED = "cancelled"
    CRASHED = "crashed"


class ProviderAttemptPayload(OracleModel):
    id: str
    operation_id: str
    run_id: str
    provider: ProviderName
    model: str | None
    served_model: str | None
    provider_operation: ProviderOperation
    started_at: AwareDatetime
    terminal_status: ProviderTerminalStatus | None
    finished_at: AwareDatetime | None
    usage_status: ProviderUsageStatus | None
    breach_status: AuthorizationBreachStatus
    request_count_min: int = Field(ge=0)
    request_count_max: int | None = Field(default=None, ge=0)
    gemini_total_tokens: int | None = Field(default=None, ge=0)
    firecrawl_reported_credits: int | None = Field(default=None, ge=0)
    firecrawl_estimated_credits: int | None = Field(default=None, ge=0)
    firecrawl_unresolved_credits_min: int | None = Field(default=None, ge=0)
    firecrawl_unresolved_credits_max: int | None = Field(default=None, ge=0)
    terminal_error_code: str | None


class ProviderAttemptListPayload(OracleModel):
    attempts: tuple[ProviderAttemptPayload, ...]
    total: int = Field(ge=0)
    limit: int = Field(ge=1, le=MAX_PROVIDER_ATTEMPTS_PER_PAGE)
    offset: int = Field(ge=0, le=MAX_PROVIDER_ATTEMPT_OFFSET)
    snapshot_at: AwareDatetime


class ProviderUsageCountPayload(OracleModel):
    exact: int = Field(ge=0)
    estimated: int = Field(ge=0)
    incomplete: int = Field(ge=0)


class ProviderBreachCountPayload(OracleModel):
    possible: int = Field(ge=0)
    confirmed: int = Field(ge=0)


class BoundedRequestCountPayload(OracleModel):
    minimum: int = Field(ge=0)
    maximum: int | None = Field(default=None, ge=0)


class FirecrawlUsageSummaryPayload(OracleModel):
    reported_credits: int = Field(ge=0)
    estimated_credits: int = Field(ge=0)
    unresolved_credits_min: int = Field(ge=0)
    unresolved_credits_max: int | None = Field(default=None, ge=0)


class ProviderSummaryPayload(OracleModel):
    generated_at: AwareDatetime
    total_attempts: int = Field(ge=0)
    open_attempts: int = Field(ge=0)
    terminal_attempts: int = Field(ge=0)
    usage: ProviderUsageCountPayload
    breaches: ProviderBreachCountPayload
    requests: BoundedRequestCountPayload
    gemini_total_tokens: int = Field(ge=0)
    firecrawl: FirecrawlUsageSummaryPayload


class CustodyDatabasePayload(OracleModel):
    schema_version: int | None = Field(default=None, ge=0)
    byte_count: int = Field(ge=0)
    table_count: int = Field(ge=0)
    row_count: int = Field(ge=0)


class CustodyBlobPayload(OracleModel):
    artifact_records: int = Field(ge=0)
    referenced: int = Field(ge=0)
    verified: int = Field(ge=0)
    physical: int = Field(ge=0)


class CustodyFindingPayload(OracleModel):
    code: str
    severity: Literal["error", "warning"]
    subject: str
    detail: str


class CustodyPayload(OracleModel):
    audited_at: AwareDatetime
    database: CustodyDatabasePayload
    blobs: CustodyBlobPayload
    integrity_checks: tuple[str, ...]
    ok: bool
    error_count: int = Field(ge=0)
    warning_count: int = Field(ge=0)
    findings: tuple[CustodyFindingPayload, ...]


class BackupPayload(OracleModel):
    name: str
    created_at: AwareDatetime
    archive_byte_count: int = Field(ge=0)
    database_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    database_byte_count: int = Field(ge=0)
    artifact_count: int = Field(ge=0)
    verified_at: AwareDatetime
    audit_ok: bool


class BackupListPayload(OracleModel):
    backups: tuple[BackupPayload, ...]
    total: int = Field(ge=0)


class BackupCreateRequest(OracleModel):
    pass


class BackupCreatePayload(OracleModel):
    backup: BackupPayload


class SystemInspectionLimitError(RuntimeError):
    pass


class SystemCustodyService:
    def __init__(
        self,
        *,
        session_factory_provider: Callable[[], sessionmaker[Session]],
        settings_provider: Callable[[], Settings],
        runtime_layout: RuntimeLayout | None,
    ) -> None:
        self._session_factory_provider = session_factory_provider
        self._settings_provider = settings_provider
        self._runtime_layout = runtime_layout
        self._backup_lock = Lock()

    def list_provider_attempts(
        self,
        *,
        snapshot_at: datetime,
        provider: ProviderName | None,
        provider_operation: ProviderOperation | None,
        terminal_filter: ProviderTerminalFilter | None,
        usage_status: ProviderUsageStatus | None,
        breach_status: AuthorizationBreachStatus | None,
        operation_id: str | None,
        run_id: str | None,
        limit: int,
        offset: int,
    ) -> ProviderAttemptListPayload:
        terminal_status, open_only = _terminal_query(terminal_filter)
        with session_scope(self._session_factory_provider()) as session:
            repository = ProviderAttemptReceiptRepository(session)
            total = repository.count_records(
                snapshot_at=snapshot_at,
                provider=provider,
                provider_operation=provider_operation,
                terminal_status=terminal_status,
                open_only=open_only,
                usage_status=usage_status,
                authorization_breach_status=breach_status,
                owner_operation_id=operation_id,
                run_id=run_id,
            )
            records = repository.list_records(
                snapshot_at=snapshot_at,
                provider=provider,
                provider_operation=provider_operation,
                terminal_status=terminal_status,
                open_only=open_only,
                usage_status=usage_status,
                authorization_breach_status=breach_status,
                owner_operation_id=operation_id,
                run_id=run_id,
                limit=limit,
                offset=offset,
            )
        return ProviderAttemptListPayload(
            attempts=tuple(_provider_attempt_payload(record) for record in records),
            total=total,
            limit=limit,
            offset=offset,
            snapshot_at=snapshot_at,
        )

    def provider_summary(self, *, generated_at: datetime) -> ProviderSummaryPayload:
        with session_scope(self._session_factory_provider()) as session:
            repository = ProviderAttemptReceiptRepository(session)
            total = repository.count_records(snapshot_at=generated_at)
            if total > MAX_PROVIDER_SUMMARY_ATTEMPTS:
                raise SystemInspectionLimitError(
                    "provider attempt summary exceeds its inspection limit"
                )
            records: list[ProviderAttemptRecord] = []
            for offset in range(0, total, 500):
                records.extend(
                    repository.list_records(
                        snapshot_at=generated_at,
                        limit=500,
                        offset=offset,
                    )
                )
        return _provider_summary_payload(tuple(records), generated_at=generated_at)

    def audit_custody(self, *, audited_at: datetime) -> CustodyPayload:
        settings = self._settings_provider()
        database = _database_path(settings)
        status_result = database.lstat()
        if stat.S_ISLNK(status_result.st_mode) or not stat.S_ISREG(status_result.st_mode):
            raise CustodyError("configured database is not a regular file")
        audit = audit_store(
            _bound_engine(self._session_factory_provider()),
            BlobStore(settings.storage.blob_dir),
            integrity_adapters=(provider_journal_integrity_adapter(),),
        )
        replacements = _redaction_replacements(
            settings=settings,
            database=database,
            runtime_layout=self._runtime_layout,
        )
        return _custody_payload(
            audit,
            audited_at=audited_at,
            database_byte_count=status_result.st_size,
            replacements=replacements,
        )

    def list_backups(self, *, verified_at: datetime) -> BackupListPayload:
        settings = self._settings_provider()
        backup_directory = _backup_directory(settings, self._runtime_layout)
        backups = tuple(
            _verified_backup_payload(path, verified_at=verified_at)
            for path in _backup_paths(backup_directory)
        )
        ordered = tuple(
            sorted(backups, key=lambda item: (item.created_at, item.name), reverse=True)
        )
        return BackupListPayload(backups=ordered, total=len(ordered))

    def create_backup(self, *, created_at: datetime) -> BackupCreatePayload:
        with self._backup_lock:
            settings = self._settings_provider()
            database = _database_path(settings)
            existing = self.list_backups(verified_at=created_at)
            if existing.total >= MAX_LOCAL_BACKUPS:
                raise SystemInspectionLimitError(
                    "local backup count has reached its safe limit"
                )
            backup_directory = _backup_directory(settings, self._runtime_layout)
            name = _new_backup_name(created_at)
            destination = backup_directory / name
            receipt = create_backup_bundle(
                database,
                BlobStore(settings.storage.blob_dir),
                destination,
                created_at=created_at,
                integrity_adapters=(provider_journal_integrity_adapter(),),
            )
            verified_at = utc_now()
            payload = _verified_backup_payload(destination, verified_at=verified_at)
            if (
                payload.created_at != receipt.created_at
                or payload.database_sha256 != receipt.database_sha256
                or payload.database_byte_count != receipt.database_byte_count
                or payload.artifact_count != len(receipt.artifacts)
                or not payload.audit_ok
            ):
                raise BackupValidationError(
                    "published backup does not match its creation receipt"
                )
            return BackupCreatePayload(backup=payload)


def create_system_router(
    *,
    session_factory_provider: Callable[[], sessionmaker[Session]],
    settings_provider: Callable[[], Settings],
    runtime_layout: RuntimeLayout | None,
) -> APIRouter:
    router = APIRouter(tags=["system"])
    service = SystemCustodyService(
        session_factory_provider=session_factory_provider,
        settings_provider=settings_provider,
        runtime_layout=runtime_layout,
    )

    @router.get("/api/v1/providers/attempts")
    def list_provider_attempts(
        provider: ProviderName | None = None,
        provider_operation: ProviderOperation | None = None,
        terminal_status: ProviderTerminalFilter | None = None,
        usage_status: ProviderUsageStatus | None = None,
        breach_status: AuthorizationBreachStatus | None = None,
        operation_id: Annotated[
            str | None,
            Query(min_length=1, max_length=64),
        ] = None,
        run_id: Annotated[
            str | None,
            Query(min_length=1, max_length=64),
        ] = None,
        limit: Annotated[
            int,
            Query(ge=1, le=MAX_PROVIDER_ATTEMPTS_PER_PAGE),
        ] = 100,
        offset: Annotated[
            int,
            Query(ge=0, le=MAX_PROVIDER_ATTEMPT_OFFSET),
        ] = 0,
        snapshot_at: Annotated[AwareDatetime | None, Query()] = None,
    ) -> ProviderAttemptListPayload:
        requested_at = utc_now()
        if snapshot_at is not None and snapshot_at > requested_at:
            raise HTTPException(status_code=422, detail="snapshot_at cannot be in the future")
        if terminal_status is ProviderTerminalFilter.OPEN and usage_status is not None:
            raise HTTPException(
                status_code=422,
                detail="open provider attempts do not have a terminal usage status",
            )
        try:
            return service.list_provider_attempts(
                snapshot_at=snapshot_at or requested_at,
                provider=provider,
                provider_operation=provider_operation,
                terminal_filter=terminal_status,
                usage_status=usage_status,
                breach_status=breach_status,
                operation_id=operation_id,
                run_id=run_id,
                limit=limit,
                offset=offset,
            )
        except ProviderReceiptIntegrityError as exc:
            raise HTTPException(
                status_code=409,
                detail="Stored provider attempt records failed integrity validation.",
            ) from exc
        except SQLAlchemyError as exc:
            raise HTTPException(
                status_code=503,
                detail="Provider attempt records are unavailable.",
            ) from exc

    @router.get("/api/v1/providers/summary")
    def provider_summary() -> ProviderSummaryPayload:
        try:
            return service.provider_summary(generated_at=utc_now())
        except (ProviderReceiptIntegrityError, SystemInspectionLimitError) as exc:
            raise HTTPException(
                status_code=409,
                detail="Provider usage could not be verified from the attempt journal.",
            ) from exc
        except SQLAlchemyError as exc:
            raise HTTPException(
                status_code=503,
                detail="Provider attempt records are unavailable.",
            ) from exc

    @router.get("/api/v1/system/custody")
    def custody() -> CustodyPayload:
        try:
            return service.audit_custody(audited_at=utc_now())
        except (CustodyError, OSError, ValueError) as exc:
            raise HTTPException(
                status_code=409,
                detail="Custody audit could not verify the current local store.",
            ) from exc
        except SQLAlchemyError as exc:
            raise HTTPException(
                status_code=503,
                detail="The local store is unavailable for custody inspection.",
            ) from exc

    @router.get("/api/v1/system/backups")
    def list_backups() -> BackupListPayload:
        try:
            return service.list_backups(verified_at=utc_now())
        except (
            BackupValidationError,
            CustodyError,
            OSError,
            SystemInspectionLimitError,
        ) as exc:
            raise HTTPException(
                status_code=409,
                detail="Local backup verification failed.",
            ) from exc

    @router.post(
        "/api/v1/system/backups",
        status_code=status.HTTP_201_CREATED,
    )
    def create_backup(_request: BackupCreateRequest) -> BackupCreatePayload:
        try:
            return service.create_backup(created_at=utc_now())
        except (
            BackupValidationError,
            CustodyError,
            OSError,
            SystemInspectionLimitError,
        ) as exc:
            raise HTTPException(
                status_code=409,
                detail="A verified local backup could not be created.",
            ) from exc

    return router


def _terminal_query(
    terminal_filter: ProviderTerminalFilter | None,
) -> tuple[ProviderTerminalStatus | None, bool]:
    if terminal_filter is None:
        return None, False
    if terminal_filter is ProviderTerminalFilter.OPEN:
        return None, True
    return ProviderTerminalStatus(terminal_filter.value), False


def _provider_attempt_payload(record: ProviderAttemptRecord) -> ProviderAttemptPayload:
    receipt = record.receipt
    usage = receipt.observed_usage if receipt is not None else None
    return ProviderAttemptPayload(
        id=record.start.identity.attempt_id,
        operation_id=record.start.owner_operation_id,
        run_id=record.start.run_id,
        provider=record.start.provider,
        model=record.start.model,
        served_model=(
            receipt.metadata.provider_model_version if receipt is not None else None
        ),
        provider_operation=record.start.provider_operation,
        started_at=record.start.started_at,
        terminal_status=receipt.terminal_status if receipt is not None else None,
        finished_at=receipt.finished_at if receipt is not None else None,
        usage_status=receipt.usage_status if receipt is not None else None,
        breach_status=record.authorization_breach_status,
        request_count_min=usage.request_count_min if usage is not None else 0,
        request_count_max=usage.request_count_max if usage is not None else None,
        gemini_total_tokens=usage.gemini_total_tokens if usage is not None else None,
        firecrawl_reported_credits=(
            usage.firecrawl_reported_credits if usage is not None else None
        ),
        firecrawl_estimated_credits=(
            usage.firecrawl_estimated_credits if usage is not None else None
        ),
        firecrawl_unresolved_credits_min=(
            usage.firecrawl_unresolved_credits_min if usage is not None else None
        ),
        firecrawl_unresolved_credits_max=(
            usage.firecrawl_unresolved_credits_max if usage is not None else None
        ),
        terminal_error_code=(
            receipt.terminal_error_code.value
            if receipt is not None and receipt.terminal_error_code is not None
            else None
        ),
    )


def _provider_summary_payload(
    records: tuple[ProviderAttemptRecord, ...],
    *,
    generated_at: datetime,
) -> ProviderSummaryPayload:
    terminal = tuple(record for record in records if record.receipt is not None)
    open_attempts = len(records) - len(terminal)
    request_minimum = sum(
        record.receipt.observed_usage.request_count_min
        for record in terminal
        if record.receipt is not None
    )
    request_maximum_values = tuple(
        record.receipt.observed_usage.request_count_max
        for record in terminal
        if record.receipt is not None
    )
    request_maximum = (
        sum(cast(int, value) for value in request_maximum_values)
        if open_attempts == 0 and all(value is not None for value in request_maximum_values)
        else None
    )
    firecrawl = tuple(
        record
        for record in records
        if record.start.provider is ProviderName.FIRECRAWL
    )
    firecrawl_terminal = tuple(
        record for record in firecrawl if record.receipt is not None
    )
    unresolved_max_values = tuple(
        record.receipt.observed_usage.firecrawl_unresolved_credits_max
        for record in firecrawl_terminal
        if record.receipt is not None
    )
    unresolved_maximum = (
        sum(cast(int, value) for value in unresolved_max_values)
        if len(firecrawl_terminal) == len(firecrawl)
        and all(value is not None for value in unresolved_max_values)
        else None
    )
    return ProviderSummaryPayload(
        generated_at=generated_at,
        total_attempts=len(records),
        open_attempts=open_attempts,
        terminal_attempts=len(terminal),
        usage=ProviderUsageCountPayload(
            exact=sum(
                record.receipt is not None
                and record.receipt.usage_status is ProviderUsageStatus.EXACT
                for record in records
            ),
            estimated=sum(
                record.receipt is not None
                and record.receipt.usage_status is ProviderUsageStatus.ESTIMATED
                for record in records
            ),
            incomplete=sum(
                record.receipt is not None
                and record.receipt.usage_status is ProviderUsageStatus.INCOMPLETE
                for record in records
            ),
        ),
        breaches=ProviderBreachCountPayload(
            possible=sum(
                record.authorization_breach_status
                is AuthorizationBreachStatus.POSSIBLE
                for record in records
            ),
            confirmed=sum(
                record.authorization_breach_status
                is AuthorizationBreachStatus.CONFIRMED
                for record in records
            ),
        ),
        requests=BoundedRequestCountPayload(
            minimum=request_minimum,
            maximum=request_maximum,
        ),
        gemini_total_tokens=sum(
            record.receipt.observed_usage.gemini_total_tokens or 0
            for record in terminal
            if record.receipt is not None
            and record.receipt.usage_status is ProviderUsageStatus.EXACT
        ),
        firecrawl=FirecrawlUsageSummaryPayload(
            reported_credits=sum(
                record.receipt.observed_usage.firecrawl_reported_credits or 0
                for record in firecrawl_terminal
                if record.receipt is not None
            ),
            estimated_credits=sum(
                record.receipt.observed_usage.firecrawl_estimated_credits or 0
                for record in firecrawl_terminal
                if record.receipt is not None
            ),
            unresolved_credits_min=sum(
                record.receipt.observed_usage.firecrawl_unresolved_credits_min or 0
                for record in firecrawl_terminal
                if record.receipt is not None
            ),
            unresolved_credits_max=unresolved_maximum,
        ),
    )


def _bound_engine(factory: sessionmaker[Session]) -> Engine:
    engine = factory.kw.get("bind")
    if not isinstance(engine, Engine):
        raise CustodyError("custody inspection requires a bound database engine")
    return engine


def _database_path(settings: Settings) -> Path:
    parsed = make_url(settings.database.url)
    database = parsed.database
    if (
        not parsed.drivername.startswith("sqlite")
        or database in {None, "", ":memory:"}
        or (database is not None and database.startswith("file:"))
    ):
        raise CustodyError("custody operations require a local SQLite database file")
    assert database is not None
    return Path(database).absolute()


def _backup_directory(
    settings: Settings,
    runtime_layout: RuntimeLayout | None,
) -> Path:
    if runtime_layout is not None:
        return runtime_layout.workspace.root / "data/backups"
    return _database_path(settings).parent / "backups"


def _backup_paths(directory: Path) -> tuple[Path, ...]:
    try:
        directory_status = directory.lstat()
    except FileNotFoundError:
        return ()
    if stat.S_ISLNK(directory_status.st_mode) or not stat.S_ISDIR(
        directory_status.st_mode
    ):
        raise BackupValidationError("local backup location is not a regular directory")

    candidates: list[Path] = []
    entries_seen = 0
    with os.scandir(directory) as entries:
        for entry in entries:
            entries_seen += 1
            if entries_seen > MAX_BACKUP_DIRECTORY_ENTRIES:
                raise SystemInspectionLimitError(
                    "local backup directory exceeds its inspection limit"
                )
            if not entry.name.endswith(".oracle-backup"):
                continue
            if not entry.is_file(follow_symlinks=False):
                raise BackupValidationError("local backup entry is not a regular file")
            candidates.append(directory / entry.name)
            if len(candidates) > MAX_LOCAL_BACKUPS:
                raise SystemInspectionLimitError(
                    "local backup count exceeds its inspection limit"
                )
    return tuple(candidates)


def _verified_backup_payload(path: Path, *, verified_at: datetime) -> BackupPayload:
    before = path.lstat()
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise BackupValidationError("local backup entry is not a regular file")
    receipt = validate_backup_bundle(
        path,
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    after = path.lstat()
    if (
        not os.path.samestat(before, after)
        or before.st_size != after.st_size
        or before.st_mtime_ns != after.st_mtime_ns
    ):
        raise BackupValidationError("local backup changed during verification")
    return _backup_payload(
        name=path.name,
        receipt=receipt,
        archive_byte_count=after.st_size,
        verified_at=verified_at,
    )


def _backup_payload(
    *,
    name: str,
    receipt: BackupReceipt,
    archive_byte_count: int,
    verified_at: datetime,
) -> BackupPayload:
    return BackupPayload(
        name=name,
        created_at=receipt.created_at,
        archive_byte_count=archive_byte_count,
        database_sha256=receipt.database_sha256,
        database_byte_count=receipt.database_byte_count,
        artifact_count=len(receipt.artifacts),
        verified_at=verified_at,
        audit_ok=receipt.audit.ok,
    )


def _new_backup_name(created_at: datetime) -> str:
    timestamp = created_at.strftime("%Y%m%dT%H%M%S%fZ")
    return f"oracle-{timestamp}-{secrets.token_hex(4)}.oracle-backup"


def _custody_payload(
    audit: StoreAudit,
    *,
    audited_at: datetime,
    database_byte_count: int,
    replacements: tuple[tuple[str, str], ...],
) -> CustodyPayload:
    return CustodyPayload(
        audited_at=audited_at,
        database=CustodyDatabasePayload(
            schema_version=audit.schema_version,
            byte_count=database_byte_count,
            table_count=len(audit.table_counts),
            row_count=sum(item.rows for item in audit.table_counts),
        ),
        blobs=CustodyBlobPayload(
            artifact_records=audit.artifact_records,
            referenced=audit.referenced_blobs,
            verified=audit.verified_blobs,
            physical=audit.physical_blobs,
        ),
        integrity_checks=audit.integrity_checks,
        ok=audit.ok,
        error_count=audit.error_count,
        warning_count=audit.warning_count,
        findings=tuple(
            _finding_payload(finding, replacements=replacements)
            for finding in audit.findings[:MAX_AUDIT_FINDINGS]
        ),
    )


def _finding_payload(
    finding: AuditFinding,
    *,
    replacements: tuple[tuple[str, str], ...],
) -> CustodyFindingPayload:
    return CustodyFindingPayload(
        code=_redact_local_paths(finding.code, replacements),
        severity=finding.severity.value,
        subject=_redact_local_paths(finding.subject, replacements),
        detail=_redact_local_paths(finding.detail, replacements),
    )


def _redaction_replacements(
    *,
    settings: Settings,
    database: Path,
    runtime_layout: RuntimeLayout | None,
) -> tuple[tuple[str, str], ...]:
    paths = [
        (str(database), "<database>"),
        (str(settings.storage.blob_dir.absolute()), "<blob_store>"),
    ]
    if runtime_layout is not None:
        paths.append((str(runtime_layout.workspace.root), "<workspace>"))
    return tuple(sorted(paths, key=lambda item: len(item[0]), reverse=True))


def _redact_local_paths(
    value: str,
    replacements: tuple[tuple[str, str], ...],
) -> str:
    redacted = value
    for path, label in replacements:
        redacted = redacted.replace(path, label)
    return redacted[:1_000]
