from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from threading import Lock
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, VERTEX_LOCATION
from oracle.core.time import utc_now
from oracle.observability.provider_receipts import (
    ProviderAttemptDescriptor,
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAuthorization,
    ProviderName,
    ProviderOperation,
    RedactedProviderStartMetadata,
)
from oracle.persistence.provider_receipts import (
    FatalProviderJournalError,
    ProviderAttemptReceiptRepository,
    ProviderDispatchAuthority,
    ProviderReceiptStorageError,
    get_or_reserve_provider_attempt,
)


class ProviderDispatchDeniedError(RuntimeError, FatalProviderJournalError):
    """Raised when a logical attempt no longer owns dispatch authority."""


class ProviderJournalRequiredError(RuntimeError, FatalProviderJournalError):
    """Raised before network access when no durable journal is bound."""


class ProviderAttemptJournal(Protocol):
    def reserve_vertex(self, *, logical_request_hash: str) -> ProviderDispatchAuthority:
        raise NotImplementedError

    def reserve_firecrawl(
        self,
        *,
        logical_request_hash: str,
        operation: ProviderOperation,
    ) -> ProviderDispatchAuthority:
        raise NotImplementedError

    def append_terminal(self, receipt: ProviderAttemptReceipt) -> None:
        raise NotImplementedError


class ProviderExecutionContext:
    """Binds every paid request to one operation, run, and durable journal."""

    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        owner_operation_id: str,
        run_id: str,
        authorization_scope_hash: str,
        vertex_request_limit: int,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not owner_operation_id or owner_operation_id != owner_operation_id.strip():
            raise ValueError("provider owner operation ID must be nonempty and trimmed")
        if not run_id or run_id != run_id.strip():
            raise ValueError("provider run ID must be nonempty and trimmed")
        if not _is_sha256(authorization_scope_hash):
            raise ValueError("provider authorization scope hash must be SHA-256")
        if type(vertex_request_limit) is not int or vertex_request_limit < 1:
            raise ValueError("Vertex request limit must be a positive integer")
        self._session_factory = session_factory
        self._owner_operation_id = owner_operation_id
        self._run_id = run_id
        self._scope_hash = authorization_scope_hash
        self._vertex_request_limit = vertex_request_limit
        self._clock = utc_now if clock is None else clock
        self._ordinal = 0
        self._ordinal_lock = Lock()

    def reserve_vertex(self, *, logical_request_hash: str) -> ProviderDispatchAuthority:
        descriptor = ProviderAttemptDescriptor(
            identity=self._identity(
                provider=ProviderName.VERTEX,
                operation=ProviderOperation.GENERATE_CONTENT,
                logical_request_hash=logical_request_hash,
            ),
            owner_operation_id=self._owner_operation_id,
            run_id=self._run_id,
            provider=ProviderName.VERTEX,
            model=GEMINI_MODEL,
            provider_operation=ProviderOperation.GENERATE_CONTENT,
            authorization=ProviderAuthorization(
                scope_hash=self._scope_hash,
                request_limit=self._vertex_request_limit,
            ),
            metadata=RedactedProviderStartMetadata(
                region=VERTEX_LOCATION,
                thinking_level=GEMINI_THINKING_LEVEL,
            ),
        )
        return self._reserve(descriptor)

    def reserve_firecrawl(
        self,
        *,
        logical_request_hash: str,
        operation: ProviderOperation,
    ) -> ProviderDispatchAuthority:
        if operation not in {ProviderOperation.SEARCH, ProviderOperation.SCRAPE}:
            raise ValueError("Firecrawl execution requires search or scrape")
        credits = 2 if operation is ProviderOperation.SEARCH else 1
        tool_id = "web_search" if operation is ProviderOperation.SEARCH else "web_fetch"
        descriptor = ProviderAttemptDescriptor(
            identity=self._identity(
                provider=ProviderName.FIRECRAWL,
                operation=operation,
                logical_request_hash=logical_request_hash,
            ),
            owner_operation_id=self._owner_operation_id,
            run_id=self._run_id,
            provider=ProviderName.FIRECRAWL,
            model=None,
            provider_operation=operation,
            authorization=ProviderAuthorization(
                scope_hash=self._scope_hash,
                request_limit=1,
                firecrawl_credit_estimate=credits,
                firecrawl_credit_limit=credits,
            ),
            metadata=RedactedProviderStartMetadata(tool_id=tool_id),
        )
        return self._reserve(descriptor)

    def append_terminal(self, receipt: ProviderAttemptReceipt) -> None:
        session = self._session_factory()
        try:
            ProviderAttemptReceiptRepository(session).append_terminal(receipt)
            session.commit()
        except FatalProviderJournalError:
            session.rollback()
            raise
        except Exception as exc:
            session.rollback()
            raise ProviderReceiptStorageError(
                "provider terminal receipt transaction failed"
            ) from exc
        finally:
            session.close()

    def _reserve(self, descriptor: ProviderAttemptDescriptor) -> ProviderDispatchAuthority:
        reserved = get_or_reserve_provider_attempt(
            self._session_factory,
            descriptor,
            clock=self._clock,
        )
        if reserved.authority is None:
            raise ProviderDispatchDeniedError(
                "provider attempt was already reserved and cannot dispatch again"
            )
        return reserved.authority

    def _identity(
        self,
        *,
        provider: ProviderName,
        operation: ProviderOperation,
        logical_request_hash: str,
    ) -> ProviderAttemptIdentity:
        if not _is_sha256(logical_request_hash):
            raise ValueError("logical provider request hash must be SHA-256")
        with self._ordinal_lock:
            self._ordinal += 1
            ordinal = self._ordinal
        return ProviderAttemptIdentity.from_idempotency_key(
            ":".join(
                (
                    "oracle.provider-dispatch.v1",
                    self._owner_operation_id,
                    self._run_id,
                    provider.value,
                    operation.value,
                    str(ordinal),
                    logical_request_hash,
                )
            )
        )


def require_provider_journal(
    journal: ProviderAttemptJournal | None,
) -> ProviderAttemptJournal:
    if journal is None:
        raise ProviderJournalRequiredError(
            "paid provider execution requires a durable attempt journal"
        )
    return journal


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )
