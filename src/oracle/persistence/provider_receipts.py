from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import cast

from sqlalchemy import Table, exists, func, insert, or_, select
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import RunStatus
from oracle.observability.provider_receipts import (
    ProviderAttemptDescriptor,
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptRecord,
    ProviderAttemptStart,
    ProviderName,
    ProviderOperation,
    provider_attempt_start_hash,
    provider_receipt_hash,
    validate_provider_receipt_for_start,
)
from oracle.persistence.models import (
    ForecastRunRow,
    OperationKind,
    OperationRow,
    OperationStatus,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
)
from oracle.persistence.repositories import OperationRepository, OperationStateError


class FatalProviderJournalError(Exception):
    """Marker for journal failures that provider fallbacks must never swallow."""


class ProviderReceiptConflictError(ValueError, FatalProviderJournalError):
    pass


class ProviderReceiptIntegrityError(RuntimeError, FatalProviderJournalError):
    pass


class ProviderReceiptStorageError(RuntimeError, FatalProviderJournalError):
    pass


class ProviderPaidWorkAuthorizationError(ValueError, FatalProviderJournalError):
    pass


@dataclass(frozen=True, slots=True)
class ProviderStartReservation:
    start: ProviderAttemptStart
    created: bool


@dataclass(frozen=True, slots=True)
class ProviderTerminalAppendResult:
    receipt: ProviderAttemptReceipt
    created: bool


@dataclass(frozen=True, slots=True)
class ProviderPaidWorkAuthorization:
    start: ProviderAttemptStart


@dataclass(frozen=True, slots=True)
class ProviderDispatchAuthority:
    start: ProviderAttemptStart


@dataclass(frozen=True, slots=True)
class ProviderAttemptReservation:
    start: ProviderAttemptStart
    authority: ProviderDispatchAuthority | None


@dataclass(frozen=True, slots=True)
class _AtomicInsertResult:
    created: bool
    integrity_error: IntegrityError | None = None


class ProviderAttemptReceiptRepository:
    """Reserve provider spend before calls, then append one immutable terminal receipt."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def reserve_start(self, start: ProviderAttemptStart) -> ProviderStartReservation:
        """Reserve a fully materialized start for compatibility and recovery tools."""

        connection = self._session.connection()
        if connection.dialect.name == "sqlite":
            _materialize_sqlite_transaction(connection)
        _lock_owner_operation(self._session, start.owner_operation_id)
        existing = self._start_collision(start)
        if existing is not None:
            stored = self._start_record(existing)
            if stored != start:
                raise ProviderReceiptConflictError(
                    "provider attempt identity was already reserved with different data"
                )
            return ProviderStartReservation(start=stored, created=False)
        return self._reserve_new_start(start)

    def get_or_reserve_start(
        self,
        descriptor: ProviderAttemptDescriptor,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> ProviderStartReservation:
        """Resolve a logical attempt, stamping time only when it must be inserted."""

        connection = self._session.connection()
        if connection.dialect.name == "sqlite":
            _materialize_sqlite_transaction(connection)
        _lock_owner_operation(self._session, descriptor.owner_operation_id)
        existing = self._start_identity_collision(descriptor.identity)
        if existing is not None:
            stored = self._start_record(existing)
            if ProviderAttemptDescriptor.from_start(stored) != descriptor:
                raise ProviderReceiptConflictError(
                    "provider attempt identity was already reserved with different data"
                )
            return ProviderStartReservation(start=stored, created=False)

        start = descriptor.materialize(timestamp=clock())
        return self._reserve_new_start(start, descriptor=descriptor)

    def _reserve_new_start(
        self,
        start: ProviderAttemptStart,
        *,
        descriptor: ProviderAttemptDescriptor | None = None,
    ) -> ProviderStartReservation:
        operation_request = _validate_durable_paid_work_authorization(
            self._session,
            start,
        )
        _validate_cumulative_operation_ceiling(
            self._session,
            operation_request,
            start,
        )
        values = _start_values(start)
        outcome = self._atomic_insert(
            cast(Table, ProviderAttemptRow.__table__),
            values,
            returning_column="attempt_id",
        )
        existing = self._start_collision(start)
        if existing is None:
            if outcome.integrity_error is not None:
                raise outcome.integrity_error
            raise ProviderReceiptStorageError(
                "provider start reservation was not inserted and no collision exists"
            )
        stored = self._start_record(existing)
        same_logical_attempt = (
            ProviderAttemptDescriptor.from_start(stored) == descriptor
            if descriptor is not None
            else stored == start
        )
        if not same_logical_attempt:
            raise ProviderReceiptConflictError(
                "provider attempt identity was already reserved with different data"
            )
        return ProviderStartReservation(start=stored, created=outcome.created)

    def append_terminal(
        self,
        receipt: ProviderAttemptReceipt,
    ) -> ProviderTerminalAppendResult:
        start = self.get_start(receipt.attempt_id)
        if start is None:
            raise ProviderReceiptConflictError(
                "provider terminal receipt has no durable start reservation"
            )
        validate_provider_receipt_for_start(start, receipt)
        outcome = self._atomic_insert(
            cast(Table, ProviderAttemptReceiptRow.__table__),
            _receipt_values(receipt),
            returning_column="attempt_id",
        )
        existing = self._terminal_collision(receipt)
        if existing is None:
            if outcome.integrity_error is not None:
                raise outcome.integrity_error
            raise ProviderReceiptStorageError(
                "provider terminal receipt was not inserted and no collision exists"
            )
        stored = self._terminal_record(existing, start=start)
        if stored != receipt:
            raise ProviderReceiptConflictError(
                "provider attempt already has a different terminal receipt"
            )
        return ProviderTerminalAppendResult(receipt=stored, created=outcome.created)

    def get_start(self, attempt_id: str) -> ProviderAttemptStart | None:
        row = self._session.get(ProviderAttemptRow, attempt_id)
        return self._start_record(row) if row is not None else None

    def get_terminal(self, attempt_id: str) -> ProviderAttemptReceipt | None:
        row = self._session.get(ProviderAttemptReceiptRow, attempt_id)
        if row is None:
            return None
        start = self.get_start(attempt_id)
        if start is None:
            raise ProviderReceiptIntegrityError(
                "stored provider terminal receipt has no start reservation"
            )
        return self._terminal_record(row, start=start)

    def get_record(self, attempt_id: str) -> ProviderAttemptRecord | None:
        start = self.get_start(attempt_id)
        if start is None:
            return None
        return ProviderAttemptRecord(
            start=start,
            receipt=self.get_terminal(attempt_id),
        )

    def get_start_by_identity(
        self,
        identity: ProviderAttemptIdentity,
    ) -> ProviderAttemptStart | None:
        row = self._session.scalar(
            select(ProviderAttemptRow).where(
                ProviderAttemptRow.idempotency_key_hash
                == identity.idempotency_key_hash
            )
        )
        if row is None:
            return None
        start = self._start_record(row)
        if start.identity != identity:
            raise ProviderReceiptIntegrityError(
                "stored provider attempt identity failed its integrity check"
            )
        return start

    def list_open_starts(
        self,
        *,
        owner_operation_id: str | None = None,
        run_id: str | None = None,
        started_at_or_before: datetime | None = None,
        limit: int = 100,
    ) -> tuple[ProviderAttemptStart, ...]:
        if not 1 <= limit <= 1000:
            raise ValueError("provider open-start limit must be between 1 and 1000")
        statement = select(ProviderAttemptRow).where(
            ~exists(
                select(ProviderAttemptReceiptRow.attempt_id).where(
                    ProviderAttemptReceiptRow.attempt_id
                    == ProviderAttemptRow.attempt_id
                )
            )
        )
        if owner_operation_id is not None:
            if not owner_operation_id:
                raise ValueError("owner operation ID must not be empty")
            statement = statement.where(
                ProviderAttemptRow.owner_operation_id == owner_operation_id
            )
        if run_id is not None:
            if not run_id:
                raise ValueError("run ID must not be empty")
            statement = statement.where(ProviderAttemptRow.run_id == run_id)
        if started_at_or_before is not None:
            statement = statement.where(
                ProviderAttemptRow.started_at <= started_at_or_before
            )
        rows = self._session.scalars(
            statement.order_by(
                ProviderAttemptRow.started_at,
                ProviderAttemptRow.attempt_id,
            ).limit(limit)
        ).all()
        return self._start_records(rows)

    def _atomic_insert(
        self,
        table: Table,
        values: Mapping[str, object],
        *,
        returning_column: str,
    ) -> _AtomicInsertResult:
        connection = self._session.connection()
        if connection.dialect.name == "sqlite":
            _materialize_sqlite_transaction(connection)
        savepoint = connection.begin_nested()
        try:
            if connection.dialect.name == "sqlite":
                statement = (
                    sqlite_insert(table)
                    .values(**values)
                    .on_conflict_do_nothing()
                    .returning(table.c[returning_column])
                )
            else:
                statement = insert(table).values(**values).returning(
                    table.c[returning_column]
                )
            created = connection.execute(statement).scalar_one_or_none() is not None
        except IntegrityError as exc:
            savepoint.rollback()
            return _AtomicInsertResult(created=False, integrity_error=exc)
        except DBAPIError:
            savepoint.rollback()
            raise
        else:
            savepoint.commit()
            return _AtomicInsertResult(created=created)

    def _start_collision(self, start: ProviderAttemptStart) -> ProviderAttemptRow | None:
        digest = provider_attempt_start_hash(start)
        return self._session.scalar(
            select(ProviderAttemptRow).where(
                or_(
                    ProviderAttemptRow.attempt_id == start.identity.attempt_id,
                    ProviderAttemptRow.idempotency_key_hash
                    == start.identity.idempotency_key_hash,
                    ProviderAttemptRow.start_hash == digest,
                )
            )
        )

    def _start_identity_collision(
        self,
        identity: ProviderAttemptIdentity,
    ) -> ProviderAttemptRow | None:
        return self._session.scalar(
            select(ProviderAttemptRow).where(
                or_(
                    ProviderAttemptRow.attempt_id == identity.attempt_id,
                    ProviderAttemptRow.idempotency_key_hash
                    == identity.idempotency_key_hash,
                )
            )
        )

    def _terminal_collision(
        self,
        receipt: ProviderAttemptReceipt,
    ) -> ProviderAttemptReceiptRow | None:
        digest = provider_receipt_hash(receipt)
        return self._session.scalar(
            select(ProviderAttemptReceiptRow).where(
                or_(
                    ProviderAttemptReceiptRow.attempt_id == receipt.attempt_id,
                    ProviderAttemptReceiptRow.receipt_hash == digest,
                )
            )
        )

    @staticmethod
    def _start_record(row: ProviderAttemptRow) -> ProviderAttemptStart:
        mapping = {
            column.name: cast(object, getattr(row, column.name))
            for column in ProviderAttemptRow.__table__.columns
        }
        return validate_provider_start_mapping(mapping)

    @staticmethod
    def _terminal_record(
        row: ProviderAttemptReceiptRow,
        *,
        start: ProviderAttemptStart,
    ) -> ProviderAttemptReceipt:
        mapping = {
            column.name: cast(object, getattr(row, column.name))
            for column in ProviderAttemptReceiptRow.__table__.columns
        }
        return validate_provider_receipt_mapping(mapping, start=start)

    def _start_records(
        self,
        rows: Sequence[ProviderAttemptRow],
    ) -> tuple[ProviderAttemptStart, ...]:
        return tuple(self._start_record(row) for row in rows)


def reserve_provider_start_for_paid_work[SessionT: Session](
    factory: sessionmaker[SessionT],
    start: ProviderAttemptStart,
) -> ProviderPaidWorkAuthorization | None:
    """Return creator authorization only after the start reservation commits."""

    session = factory()
    try:
        reservation = ProviderAttemptReceiptRepository(session).reserve_start(start)
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
    if not reservation.created:
        return None
    return ProviderPaidWorkAuthorization(start=reservation.start)


def get_or_reserve_provider_attempt[SessionT: Session](
    factory: sessionmaker[SessionT],
    descriptor: ProviderAttemptDescriptor,
    *,
    clock: Callable[[], datetime] = utc_now,
) -> ProviderAttemptReservation:
    """Commit a logical attempt before granting its one creator dispatch authority."""

    session = factory()
    try:
        reserved = ProviderAttemptReceiptRepository(session).get_or_reserve_start(
            descriptor,
            clock=clock,
        )
        session.commit()
    except FatalProviderJournalError:
        session.rollback()
        raise
    except Exception as exc:
        session.rollback()
        raise ProviderReceiptStorageError(
            "provider attempt reservation transaction failed"
        ) from exc
    finally:
        session.close()
    authority = (
        ProviderDispatchAuthority(start=reserved.start) if reserved.created else None
    )
    return ProviderAttemptReservation(start=reserved.start, authority=authority)


def _validate_durable_paid_work_authorization(
    session: Session,
    start: ProviderAttemptStart,
) -> Mapping[str, object]:
    try:
        operation = OperationRepository(session).get(start.owner_operation_id)
    except OperationStateError as exc:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt owner failed its durable integrity check"
        ) from exc
    if operation is None:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt owner operation does not exist"
        )
    if operation.status is not OperationStatus.RUNNING:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt owner operation is not running"
        )
    if operation.started_at is None or start.authorized_at < operation.started_at:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt authorization predates its running operation"
        )

    run = session.get(ForecastRunRow, start.run_id)
    if run is None:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt forecast run does not exist"
        )
    if run.status != RunStatus.RUNNING.value:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt forecast run is not running"
        )
    _validate_operation_run_link(
        operation.operation_id,
        operation.kind,
        operation.run_id,
        operation.request,
        run,
    )
    _validate_operation_provider_envelope(operation.request, start)
    return operation.request


def _validate_operation_run_link(
    operation_id: str,
    operation_kind: OperationKind,
    operation_run_id: str | None,
    request: Mapping[str, object],
    run: ForecastRunRow,
) -> None:
    if operation_kind is OperationKind.FORECAST:
        if operation_run_id != run.id or request.get("market") != run.requested_market:
            raise ProviderPaidWorkAuthorizationError(
                "provider attempt run is not linked to its forecast operation"
            )
        return
    if operation_kind is not OperationKind.EXPERIMENT:
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt owner cannot authorize paid forecasting work"
        )
    tickers = request.get("tickers")
    if (
        not isinstance(tickers, list)
        or not tickers
        or any(not isinstance(ticker, str) or not ticker for ticker in tickers)
        or run.requested_market not in tickers
        or run.id
        != _experiment_run_id(
            operation_id=operation_id,
            market_ticker=run.requested_market,
        )
    ):
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt run is not linked to its experiment operation"
        )


def _validate_operation_provider_envelope(
    request: Mapping[str, object],
    start: ProviderAttemptStart,
) -> None:
    if (
        request.get("authorization_fingerprint") != start.authorization.scope_hash
        or request.get("live_cost_confirmed") is not True
        or not _positive_int(request.get("confirmation_generation"))
        or request.get("provider") != "vertex"
        or request.get("model") != GEMINI_MODEL
        or request.get("thinking_level") != GEMINI_THINKING_LEVEL
        or request.get("uses_network") is not True
        or request.get("uses_firecrawl") is not True
        or request.get("uses_live_gemini") is not True
    ):
        raise ProviderPaidWorkAuthorizationError(
            "provider attempt does not match its confirmed authorization fingerprint"
        )

    if start.provider.value == "vertex":
        max_retries = request.get("max_retries")
        call_ceiling = request.get("gemini_call_ceiling")
        provider_ceiling = request.get("gemini_provider_request_ceiling")
        if (
            not _nonnegative_int(max_retries)
            or start.authorization.request_limit != cast(int, max_retries) + 1
            or not _positive_int(call_ceiling)
            or not _positive_int(provider_ceiling)
            or cast(int, provider_ceiling) < start.authorization.request_limit
        ):
            raise ProviderPaidWorkAuthorizationError(
                "Gemini attempt does not match its confirmed request envelope"
            )
        return

    search_ceiling = request.get("firecrawl_search_request_ceiling")
    scrape_ceiling = request.get("firecrawl_scrape_request_ceiling")
    credit_ceiling = request.get("firecrawl_credit_ceiling")
    attempt_credits = start.authorization.firecrawl_credit_limit
    if (
        not _nonnegative_int(search_ceiling)
        or not _nonnegative_int(scrape_ceiling)
        or attempt_credits is None
        or not _positive_int(credit_ceiling)
        or cast(int, credit_ceiling) < attempt_credits
    ):
        raise ProviderPaidWorkAuthorizationError(
            "Firecrawl attempt does not match its confirmed credit envelope"
        )


def _validate_cumulative_operation_ceiling(
    session: Session,
    request: Mapping[str, object],
    start: ProviderAttemptStart,
) -> None:
    if start.provider is ProviderName.VERTEX:
        logical_calls = _provider_attempt_count(
            session,
            owner_operation_id=start.owner_operation_id,
            provider=ProviderName.VERTEX,
        )
        authorized_requests = _provider_authorized_request_sum(
            session,
            owner_operation_id=start.owner_operation_id,
            provider=ProviderName.VERTEX,
        )
        call_ceiling = cast(int, request["gemini_call_ceiling"])
        provider_request_ceiling = cast(
            int,
            request["gemini_provider_request_ceiling"],
        )
        if logical_calls + 1 > call_ceiling:
            raise ProviderPaidWorkAuthorizationError(
                "Gemini logical call ceiling would be exceeded"
            )
        if (
            authorized_requests + start.authorization.request_limit
            > provider_request_ceiling
        ):
            raise ProviderPaidWorkAuthorizationError(
                "Gemini provider request ceiling would be exceeded"
            )
        return

    search_count = _provider_attempt_count(
        session,
        owner_operation_id=start.owner_operation_id,
        provider=ProviderName.FIRECRAWL,
        operation=ProviderOperation.SEARCH,
    )
    scrape_count = _provider_attempt_count(
        session,
        owner_operation_id=start.owner_operation_id,
        provider=ProviderName.FIRECRAWL,
        operation=ProviderOperation.SCRAPE,
    )
    credit_total = _firecrawl_authorized_credit_sum(
        session,
        owner_operation_id=start.owner_operation_id,
    )
    next_search_count = search_count + (
        1 if start.provider_operation is ProviderOperation.SEARCH else 0
    )
    next_scrape_count = scrape_count + (
        1 if start.provider_operation is ProviderOperation.SCRAPE else 0
    )
    attempt_credits = start.authorization.firecrawl_credit_limit
    if attempt_credits is None:
        raise ProviderPaidWorkAuthorizationError(
            "Firecrawl attempt has no authorized credit ceiling"
        )
    if next_search_count > cast(int, request["firecrawl_search_request_ceiling"]):
        raise ProviderPaidWorkAuthorizationError(
            "Firecrawl search request ceiling would be exceeded"
        )
    if next_scrape_count > cast(int, request["firecrawl_scrape_request_ceiling"]):
        raise ProviderPaidWorkAuthorizationError(
            "Firecrawl scrape request ceiling would be exceeded"
        )
    if credit_total + attempt_credits > cast(int, request["firecrawl_credit_ceiling"]):
        raise ProviderPaidWorkAuthorizationError(
            "Firecrawl credit ceiling would be exceeded"
        )


def _provider_attempt_count(
    session: Session,
    *,
    owner_operation_id: str,
    provider: ProviderName,
    operation: ProviderOperation | None = None,
) -> int:
    statement = select(func.count()).select_from(ProviderAttemptRow).where(
        ProviderAttemptRow.owner_operation_id == owner_operation_id,
        ProviderAttemptRow.provider == provider.value,
    )
    if operation is not None:
        statement = statement.where(
            ProviderAttemptRow.provider_operation == operation.value
        )
    return int(session.scalar(statement) or 0)


def _provider_authorized_request_sum(
    session: Session,
    *,
    owner_operation_id: str,
    provider: ProviderName,
) -> int:
    value = session.scalar(
        select(func.sum(ProviderAttemptRow.authorized_request_limit)).where(
            ProviderAttemptRow.owner_operation_id == owner_operation_id,
            ProviderAttemptRow.provider == provider.value,
        )
    )
    return int(value or 0)


def _firecrawl_authorized_credit_sum(
    session: Session,
    *,
    owner_operation_id: str,
) -> int:
    value = session.scalar(
        select(func.sum(ProviderAttemptRow.authorized_firecrawl_credit_limit)).where(
            ProviderAttemptRow.owner_operation_id == owner_operation_id,
            ProviderAttemptRow.provider == ProviderName.FIRECRAWL.value,
        )
    )
    return int(value or 0)


def _lock_owner_operation(session: Session, owner_operation_id: str) -> None:
    session.execute(
        select(OperationRow.id)
        .where(OperationRow.id == owner_operation_id)
        .with_for_update()
    )


def _experiment_run_id(*, operation_id: str, market_ticker: str) -> str:
    if not operation_id:
        raise ProviderPaidWorkAuthorizationError(
            "experiment provider authorization has no durable operation ID"
        )
    digest = sha256_json(
        {
            "operation_id": operation_id,
            "market_ticker": market_ticker,
        }
    )
    return f"run_exp_{digest[:48]}"


def _nonnegative_int(value: object) -> bool:
    return type(value) is int and value >= 0


def _positive_int(value: object) -> bool:
    return type(value) is int and value > 0


def _materialize_sqlite_transaction(connection: Connection) -> None:
    driver_connection = connection.connection.driver_connection
    if getattr(driver_connection, "in_transaction", None) is False:
        connection.exec_driver_sql("BEGIN IMMEDIATE")


def validate_provider_start_mapping(
    row: Mapping[str, object],
) -> ProviderAttemptStart:
    """Validate one flattened start row without requiring an ORM session."""

    try:
        start = ProviderAttemptStart.model_validate(
            {
                "schema_version": row["schema_version"],
                "identity": {
                    "attempt_id": row["attempt_id"],
                    "idempotency_key_hash": row["idempotency_key_hash"],
                },
                "owner_operation_id": row["owner_operation_id"],
                "run_id": row["run_id"],
                "provider": row["provider"],
                "model": row["model"],
                "provider_operation": row["provider_operation"],
                "authorization": {
                    "scope_hash": row["authorization_scope_hash"],
                    "request_limit": row["authorized_request_limit"],
                    "firecrawl_credit_estimate": row[
                        "authorized_firecrawl_credit_estimate"
                    ],
                    "firecrawl_credit_limit": row[
                        "authorized_firecrawl_credit_limit"
                    ],
                },
                "authorized_at": row["authorized_at"],
                "started_at": row["started_at"],
                "recorded_at": row["recorded_at"],
                "metadata": row["metadata_json"],
            }
        )
        stored_hash = row["start_hash"]
    except (KeyError, TypeError, ValueError) as exc:
        raise ProviderReceiptIntegrityError(
            "stored provider attempt start failed structural validation"
        ) from exc
    if not isinstance(stored_hash, str) or stored_hash != provider_attempt_start_hash(start):
        raise ProviderReceiptIntegrityError(
            "stored provider attempt start failed its canonical hash check"
        )
    return start


def validate_provider_receipt_mapping(
    row: Mapping[str, object],
    *,
    start: ProviderAttemptStart,
) -> ProviderAttemptReceipt:
    """Validate one flattened terminal row and its immutable start binding."""

    try:
        receipt = ProviderAttemptReceipt.model_validate(
            {
                "schema_version": row["schema_version"],
                "attempt_id": row["attempt_id"],
                "start_hash": row["start_hash"],
                "authorization_scope_hash": row["authorization_scope_hash"],
                "terminal_status": row["terminal_status"],
                "usage_status": row["usage_status"],
                "observed_usage": {
                    "request_count_min": row["observed_request_count_min"],
                    "request_count_max": row["observed_request_count_max"],
                    "gemini_prompt_tokens": row["gemini_prompt_tokens"],
                    "gemini_thought_tokens": row["gemini_thought_tokens"],
                    "gemini_output_tokens": row["gemini_output_tokens"],
                    "gemini_total_tokens": row["gemini_total_tokens"],
                    "gemini_cache_tokens": row["gemini_cache_tokens"],
                    "gemini_tool_tokens": row["gemini_tool_tokens"],
                    "firecrawl_reported_credits": row["firecrawl_reported_credits"],
                    "firecrawl_estimated_credits": row["firecrawl_estimated_credits"],
                    "firecrawl_unresolved_credits_min": row[
                        "firecrawl_unresolved_credits_min"
                    ],
                    "firecrawl_unresolved_credits_max": row[
                        "firecrawl_unresolved_credits_max"
                    ],
                },
                "finished_at": row["finished_at"],
                "recorded_at": row["recorded_at"],
                "terminal_error_code": row["terminal_error_code"],
                "metadata": row["metadata_json"],
            }
        )
        stored_hash = row["receipt_hash"]
        validate_provider_receipt_for_start(start, receipt)
    except (KeyError, TypeError, ValueError) as exc:
        raise ProviderReceiptIntegrityError(
            "stored provider terminal receipt failed structural validation"
        ) from exc
    if not isinstance(stored_hash, str) or stored_hash != provider_receipt_hash(receipt):
        raise ProviderReceiptIntegrityError(
            "stored provider terminal receipt failed its canonical hash check"
        )
    return receipt


def _start_values(start: ProviderAttemptStart) -> dict[str, object]:
    return {
        "attempt_id": start.identity.attempt_id,
        "idempotency_key_hash": start.identity.idempotency_key_hash,
        "start_hash": provider_attempt_start_hash(start),
        "schema_version": start.schema_version,
        "owner_operation_id": start.owner_operation_id,
        "run_id": start.run_id,
        "provider": start.provider.value,
        "model": start.model,
        "provider_operation": start.provider_operation.value,
        "authorization_scope_hash": start.authorization.scope_hash,
        "authorized_request_limit": start.authorization.request_limit,
        "authorized_firecrawl_credit_estimate": (
            start.authorization.firecrawl_credit_estimate
        ),
        "authorized_firecrawl_credit_limit": (
            start.authorization.firecrawl_credit_limit
        ),
        "authorized_at": start.authorized_at,
        "started_at": start.started_at,
        "recorded_at": start.recorded_at,
        "metadata_json": cast(
            dict[str, object],
            start.metadata.model_dump(mode="json", exclude_none=True),
        ),
    }


def _receipt_values(receipt: ProviderAttemptReceipt) -> dict[str, object]:
    usage = receipt.observed_usage
    return {
        "attempt_id": receipt.attempt_id,
        "receipt_hash": provider_receipt_hash(receipt),
        "schema_version": receipt.schema_version,
        "start_hash": receipt.start_hash,
        "authorization_scope_hash": receipt.authorization_scope_hash,
        "terminal_status": receipt.terminal_status.value,
        "usage_status": receipt.usage_status.value,
        "observed_request_count_min": usage.request_count_min,
        "observed_request_count_max": usage.request_count_max,
        "gemini_prompt_tokens": usage.gemini_prompt_tokens,
        "gemini_thought_tokens": usage.gemini_thought_tokens,
        "gemini_output_tokens": usage.gemini_output_tokens,
        "gemini_total_tokens": usage.gemini_total_tokens,
        "gemini_cache_tokens": usage.gemini_cache_tokens,
        "gemini_tool_tokens": usage.gemini_tool_tokens,
        "firecrawl_reported_credits": usage.firecrawl_reported_credits,
        "firecrawl_estimated_credits": usage.firecrawl_estimated_credits,
        "firecrawl_unresolved_credits_min": usage.firecrawl_unresolved_credits_min,
        "firecrawl_unresolved_credits_max": usage.firecrawl_unresolved_credits_max,
        "finished_at": receipt.finished_at,
        "recorded_at": receipt.recorded_at,
        "terminal_error_code": (
            receipt.terminal_error_code.value
            if receipt.terminal_error_code is not None
            else None
        ),
        "metadata_json": cast(
            dict[str, object],
            receipt.metadata.model_dump(mode="json", exclude_none=True),
        ),
    }
