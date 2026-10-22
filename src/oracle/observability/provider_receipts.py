from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal, cast

from pydantic import Field, field_validator, model_validator

from oracle.config import (
    GEMINI_THINKING_LEVEL,
    HISTORICAL_GEMINI_MODELS,
    VERTEX_LOCATION,
    GeminiThinkingLevel,
    VertexLocation,
)
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, OracleModel

PROVIDER_ATTEMPT_SCHEMA_VERSION: Literal["oracle.provider-attempt.start.v1"] = (
    "oracle.provider-attempt.start.v1"
)
PROVIDER_RECEIPT_SCHEMA_VERSION: Literal["oracle.provider-attempt.terminal.v1"] = (
    "oracle.provider-attempt.terminal.v1"
)

_SHA256_PATTERN = r"^[0-9a-f]{64}$"
_ATTEMPT_ID_PATTERN = r"^pat_[0-9a-f]{40}$"
_PROVIDER_MODEL_VERSION_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$"
_FIRECRAWL_CREDIT_ENVELOPE = {
    "search": 2,
    "scrape": 1,
}


class ProviderName(StrEnum):
    VERTEX = "vertex"
    FIRECRAWL = "firecrawl"


class ProviderOperation(StrEnum):
    GENERATE_CONTENT = "generate_content"
    SEARCH = "search"
    SCRAPE = "scrape"


class ProviderTerminalStatus(StrEnum):
    SUCCEEDED = "succeeded"
    ERROR = "error"
    CANCELLED = "cancelled"
    CRASHED = "crashed"


class ProviderUsageStatus(StrEnum):
    EXACT = "exact"
    ESTIMATED = "estimated"
    INCOMPLETE = "incomplete"


class ProviderErrorCode(StrEnum):
    AUTHENTICATION = "authentication"
    AUTHORIZATION = "authorization"
    RATE_LIMIT = "rate_limit"
    HTTP = "http"
    TRANSPORT = "transport"
    INVALID_RESPONSE = "invalid_response"
    COST_CEILING = "cost_ceiling"
    INTERNAL = "internal"
    WORKER_CRASH = "worker_crash"
    UNKNOWN = "unknown"


class ProviderFinishReason(StrEnum):
    STOP = "stop"
    MAX_TOKENS = "max_tokens"
    SAFETY = "safety"
    RECITATION = "recitation"
    BLOCKLIST = "blocklist"
    PROHIBITED_CONTENT = "prohibited_content"
    SENSITIVE_INFORMATION = "sensitive_information"
    MALFORMED_FUNCTION_CALL = "malformed_function_call"
    OTHER = "other"


class ProviderDispatchStatus(StrEnum):
    NOT_DISPATCHED = "not_dispatched"


class AuthorizationBreachStatus(StrEnum):
    NONE = "none"
    POSSIBLE = "possible"
    CONFIRMED = "confirmed"


class ProviderAttemptIdentity(OracleModel):
    attempt_id: str = Field(pattern=_ATTEMPT_ID_PATTERN)
    idempotency_key_hash: str = Field(pattern=_SHA256_PATTERN)

    @model_validator(mode="after")
    def validate_identity(self) -> ProviderAttemptIdentity:
        if self.attempt_id != f"pat_{self.idempotency_key_hash[:40]}":
            raise ValueError("provider attempt ID does not match its idempotency hash")
        return self

    @classmethod
    def from_idempotency_key(cls, idempotency_key: str) -> ProviderAttemptIdentity:
        if not idempotency_key or idempotency_key != idempotency_key.strip():
            raise ValueError("provider attempt idempotency key must be nonempty and trimmed")
        if len(idempotency_key) > 512:
            raise ValueError("provider attempt idempotency key must not exceed 512 characters")
        digest = sha256_json(
            {
                "namespace": "oracle.provider-attempt.v1",
                "idempotency_key": idempotency_key,
            }
        )
        return cls(
            attempt_id=f"pat_{digest[:40]}",
            idempotency_key_hash=digest,
        )


class ProviderAuthorization(OracleModel):
    scope_hash: str = Field(pattern=_SHA256_PATTERN)
    request_limit: int = Field(ge=1)
    firecrawl_credit_estimate: int | None = Field(default=None, ge=0)
    firecrawl_credit_limit: int | None = Field(default=None, ge=0)


class RedactedProviderStartMetadata(OracleModel):
    region: VertexLocation | None = None
    thinking_level: GeminiThinkingLevel | None = None
    tool_id: Literal["web_search", "web_fetch"] | None = None


class RedactedProviderTerminalMetadata(OracleModel):
    http_status: int | None = Field(default=None, ge=100, le=599)
    retry_count: int | None = Field(default=None, ge=0)
    finish_reason: ProviderFinishReason | None = None
    provider_response_id_hash: str | None = Field(default=None, pattern=_SHA256_PATTERN)
    provider_model_version: str | None = Field(
        default=None,
        pattern=_PROVIDER_MODEL_VERSION_PATTERN,
        max_length=128,
    )
    cache_hit: bool | None = None
    dispatch_status: ProviderDispatchStatus | None = None


class ProviderObservedUsage(OracleModel):
    request_count_min: int = Field(ge=0)
    request_count_max: int | None = Field(ge=0)

    gemini_prompt_tokens: int | None = Field(default=None, ge=0)
    gemini_thought_tokens: int | None = Field(default=None, ge=0)
    gemini_output_tokens: int | None = Field(default=None, ge=0)
    gemini_total_tokens: int | None = Field(default=None, ge=0)
    gemini_cache_tokens: int | None = Field(default=None, ge=0)
    gemini_tool_tokens: int | None = Field(default=None, ge=0)

    firecrawl_reported_credits: int | None = Field(default=None, ge=0)
    firecrawl_estimated_credits: int | None = Field(default=None, ge=0)
    firecrawl_unresolved_credits_min: int | None = Field(default=None, ge=0)
    firecrawl_unresolved_credits_max: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def validate_ranges(self) -> ProviderObservedUsage:
        if (
            self.request_count_max is not None
            and self.request_count_min > self.request_count_max
        ):
            raise ValueError("observed provider request range is inverted")
        if (
            self.firecrawl_unresolved_credits_min is not None
            and self.firecrawl_unresolved_credits_max is not None
            and self.firecrawl_unresolved_credits_min
            > self.firecrawl_unresolved_credits_max
        ):
            raise ValueError("unresolved Firecrawl credit range is inverted")
        if self.request_count_max == 0:
            usage_values = self.gemini_values() + self.firecrawl_values()
            if self.firecrawl_unresolved_credits_max is None and any(
                value is not None for value in self.firecrawl_values()
            ):
                raise ValueError("zero provider requests cannot have open credit usage")
            if any(value is not None and value > 0 for value in usage_values):
                raise ValueError("zero provider requests cannot have positive usage")
        return self

    def gemini_values(self) -> tuple[int | None, ...]:
        return (
            self.gemini_prompt_tokens,
            self.gemini_thought_tokens,
            self.gemini_output_tokens,
            self.gemini_total_tokens,
            self.gemini_cache_tokens,
            self.gemini_tool_tokens,
        )

    def firecrawl_values(self) -> tuple[int | None, ...]:
        return (
            self.firecrawl_reported_credits,
            self.firecrawl_estimated_credits,
            self.firecrawl_unresolved_credits_min,
            self.firecrawl_unresolved_credits_max,
        )


class ProviderAttemptStart(OracleModel):
    schema_version: Literal["oracle.provider-attempt.start.v1"] = (
        PROVIDER_ATTEMPT_SCHEMA_VERSION
    )
    identity: ProviderAttemptIdentity
    owner_operation_id: str = Field(min_length=1, max_length=64)
    run_id: str = Field(min_length=1, max_length=64)
    provider: ProviderName
    model: str | None = Field(default=None, min_length=1, max_length=256)
    provider_operation: ProviderOperation
    authorization: ProviderAuthorization
    authorized_at: datetime
    started_at: datetime
    recorded_at: datetime
    metadata: RedactedProviderStartMetadata = Field(
        default_factory=RedactedProviderStartMetadata
    )

    @field_validator("authorized_at", "started_at", "recorded_at")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        return _aware_utc(value)

    @model_validator(mode="after")
    def validate_start(self) -> ProviderAttemptStart:
        if not self.authorized_at <= self.started_at <= self.recorded_at:
            raise ValueError("provider attempt start timestamps are out of order")
        if self.provider is ProviderName.VERTEX:
            if self.provider_operation is not ProviderOperation.GENERATE_CONTENT:
                raise ValueError("Vertex starts must identify generate_content")
            # Structural check only: historical rows stay readable, while new
            # reservations are pinned to GEMINI_MODEL by the paid-work gate.
            if self.model not in HISTORICAL_GEMINI_MODELS:
                raise ValueError("Vertex starts must use an authorized Gemini model")
            if (
                self.authorization.firecrawl_credit_estimate is not None
                or self.authorization.firecrawl_credit_limit is not None
            ):
                raise ValueError("Vertex starts cannot authorize Firecrawl credits")
            if self.metadata != RedactedProviderStartMetadata(
                region=VERTEX_LOCATION,
                thinking_level=GEMINI_THINKING_LEVEL,
            ):
                raise ValueError("Vertex starts require the configured global high-thinking route")
            return self

        if self.provider_operation not in {
            ProviderOperation.SEARCH,
            ProviderOperation.SCRAPE,
        }:
            raise ValueError("Firecrawl starts must identify search or scrape")
        if self.model is not None:
            raise ValueError("Firecrawl starts cannot identify an LLM model")
        estimate = self.authorization.firecrawl_credit_estimate
        limit = self.authorization.firecrawl_credit_limit
        if estimate is None or limit is None:
            raise ValueError("Firecrawl starts require credit estimates and ceilings")
        expected_credits = _FIRECRAWL_CREDIT_ENVELOPE[self.provider_operation.value]
        if (
            self.authorization.request_limit != 1
            or estimate != expected_credits
            or limit != expected_credits
        ):
            raise ValueError(
                "Firecrawl starts require the exact one-call credit envelope"
            )
        expected_tool = (
            "web_search"
            if self.provider_operation is ProviderOperation.SEARCH
            else "web_fetch"
        )
        if self.metadata != RedactedProviderStartMetadata(tool_id=expected_tool):
            raise ValueError("Firecrawl start metadata does not match its operation")
        return self


@dataclass(frozen=True, slots=True)
class ProviderAttemptDescriptor:
    """Stable attempt facts whose timestamps belong to the reservation transaction."""

    identity: ProviderAttemptIdentity
    owner_operation_id: str
    run_id: str
    provider: ProviderName
    model: str | None
    provider_operation: ProviderOperation
    authorization: ProviderAuthorization
    metadata: RedactedProviderStartMetadata

    @classmethod
    def from_start(cls, start: ProviderAttemptStart) -> ProviderAttemptDescriptor:
        return cls(
            identity=start.identity,
            owner_operation_id=start.owner_operation_id,
            run_id=start.run_id,
            provider=start.provider,
            model=start.model,
            provider_operation=start.provider_operation,
            authorization=start.authorization,
            metadata=start.metadata,
        )

    def materialize(self, *, timestamp: datetime) -> ProviderAttemptStart:
        reserved_at = _aware_utc(timestamp)
        return ProviderAttemptStart(
            identity=self.identity,
            owner_operation_id=self.owner_operation_id,
            run_id=self.run_id,
            provider=self.provider,
            model=self.model,
            provider_operation=self.provider_operation,
            authorization=self.authorization,
            authorized_at=reserved_at,
            started_at=reserved_at,
            recorded_at=reserved_at,
            metadata=self.metadata,
        )


class ProviderAttemptReceipt(OracleModel):
    schema_version: Literal["oracle.provider-attempt.terminal.v1"] = (
        PROVIDER_RECEIPT_SCHEMA_VERSION
    )
    attempt_id: str = Field(pattern=_ATTEMPT_ID_PATTERN)
    start_hash: str = Field(pattern=_SHA256_PATTERN)
    authorization_scope_hash: str = Field(pattern=_SHA256_PATTERN)
    terminal_status: ProviderTerminalStatus
    usage_status: ProviderUsageStatus
    observed_usage: ProviderObservedUsage
    finished_at: datetime
    recorded_at: datetime
    terminal_error_code: ProviderErrorCode | None = None
    metadata: RedactedProviderTerminalMetadata = Field(
        default_factory=RedactedProviderTerminalMetadata
    )

    @field_validator("finished_at", "recorded_at")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        return _aware_utc(value)

    @model_validator(mode="after")
    def validate_terminal(self) -> ProviderAttemptReceipt:
        if self.finished_at > self.recorded_at:
            raise ValueError("provider receipt timestamps are out of order")
        needs_error_code = self.terminal_status in {
            ProviderTerminalStatus.ERROR,
            ProviderTerminalStatus.CRASHED,
        }
        if needs_error_code != (self.terminal_error_code is not None):
            raise ValueError("provider receipt terminal error metadata is inconsistent")
        if (
            self.terminal_status is ProviderTerminalStatus.CRASHED
            and self.usage_status is not ProviderUsageStatus.INCOMPLETE
        ):
            raise ValueError("crash receipts must preserve incomplete usage")
        if (
            self.terminal_status is ProviderTerminalStatus.SUCCEEDED
            and self.observed_usage.request_count_min == 0
        ):
            raise ValueError("successful provider receipts require an observed request")
        return self


class ProviderAttemptRecord(OracleModel):
    start: ProviderAttemptStart
    receipt: ProviderAttemptReceipt | None = None

    @model_validator(mode="after")
    def validate_record(self) -> ProviderAttemptRecord:
        if self.receipt is not None:
            validate_provider_receipt_for_start(self.start, self.receipt)
        return self

    @property
    def authorization_breach_status(self) -> AuthorizationBreachStatus:
        return provider_authorization_breach_status(self.start, self.receipt)


def validate_provider_receipt_for_start(
    start: ProviderAttemptStart,
    receipt: ProviderAttemptReceipt,
) -> None:
    if receipt.attempt_id != start.identity.attempt_id:
        raise ValueError("provider receipt references the wrong attempt")
    if receipt.start_hash != provider_attempt_start_hash(start):
        raise ValueError("provider receipt references the wrong start hash")
    if receipt.authorization_scope_hash != start.authorization.scope_hash:
        raise ValueError("provider receipt references the wrong authorization scope")
    if receipt.finished_at < start.started_at or receipt.recorded_at < start.recorded_at:
        raise ValueError("provider receipt predates its durable start")

    usage = receipt.observed_usage
    if receipt.terminal_status is ProviderTerminalStatus.CRASHED:
        _validate_crash_usage(start, usage)
    if start.provider is ProviderName.VERTEX:
        _validate_vertex_usage(start, receipt)
    else:
        _validate_firecrawl_usage(start, receipt)


def build_crash_recovery_receipt(
    start: ProviderAttemptStart,
    *,
    detected_at: datetime,
) -> ProviderAttemptReceipt:
    timestamp = _aware_utc(detected_at)
    if timestamp < start.recorded_at:
        raise ValueError("crash detection cannot predate the durable attempt start")
    if start.provider is ProviderName.VERTEX:
        usage = ProviderObservedUsage(
            request_count_min=0,
            request_count_max=start.authorization.request_limit,
        )
    else:
        usage = ProviderObservedUsage(
            request_count_min=0,
            request_count_max=start.authorization.request_limit,
            firecrawl_estimated_credits=(
                start.authorization.firecrawl_credit_estimate
            ),
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=None,
        )
    receipt = ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.CRASHED,
        usage_status=ProviderUsageStatus.INCOMPLETE,
        observed_usage=usage,
        finished_at=timestamp,
        recorded_at=timestamp,
        terminal_error_code=ProviderErrorCode.WORKER_CRASH,
    )
    validate_provider_receipt_for_start(start, receipt)
    return receipt


def build_firecrawl_zero_dispatch_cancellation_receipt(
    start: ProviderAttemptStart,
    *,
    cancelled_at: datetime,
) -> ProviderAttemptReceipt:
    """Record cancellation that is known to precede any Firecrawl dispatch."""

    if start.provider is not ProviderName.FIRECRAWL:
        raise ValueError("zero-dispatch cancellation applies only to Firecrawl attempts")
    timestamp = _aware_utc(cancelled_at)
    if timestamp < start.recorded_at:
        raise ValueError("provider cancellation cannot predate the durable attempt start")
    receipt = ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=ProviderTerminalStatus.CANCELLED,
        usage_status=ProviderUsageStatus.EXACT,
        observed_usage=ProviderObservedUsage(
            request_count_min=0,
            request_count_max=0,
            firecrawl_reported_credits=0,
            firecrawl_unresolved_credits_min=0,
            firecrawl_unresolved_credits_max=0,
        ),
        finished_at=timestamp,
        recorded_at=timestamp,
        metadata=RedactedProviderTerminalMetadata(
            dispatch_status=ProviderDispatchStatus.NOT_DISPATCHED,
        ),
    )
    validate_provider_receipt_for_start(start, receipt)
    return receipt


def provider_authorization_breach_status(
    start: ProviderAttemptStart,
    receipt: ProviderAttemptReceipt | None,
) -> AuthorizationBreachStatus:
    if receipt is None:
        return AuthorizationBreachStatus.POSSIBLE
    usage = receipt.observed_usage
    confirmed = usage.request_count_min > start.authorization.request_limit
    possible = (
        usage.request_count_max is None
        or usage.request_count_max > start.authorization.request_limit
    )
    credit_limit = start.authorization.firecrawl_credit_limit
    if credit_limit is not None:
        confirmed = confirmed or any(
            value is not None and value > credit_limit
            for value in (
                usage.firecrawl_reported_credits,
                usage.firecrawl_unresolved_credits_min,
            )
        )
        possible = possible or any(
            value is None or value > credit_limit
            for value in (usage.firecrawl_unresolved_credits_max,)
        )
    if confirmed:
        return AuthorizationBreachStatus.CONFIRMED
    if possible:
        return AuthorizationBreachStatus.POSSIBLE
    return AuthorizationBreachStatus.NONE


def provider_attempt_start_hash(start: ProviderAttemptStart) -> str:
    payload = cast(JsonValue, start.model_dump(mode="json"))
    return sha256_json(payload)


def provider_receipt_hash(receipt: ProviderAttemptReceipt) -> str:
    payload = cast(JsonValue, receipt.model_dump(mode="json"))
    return sha256_json(payload)


def _validate_crash_usage(
    start: ProviderAttemptStart,
    usage: ProviderObservedUsage,
) -> None:
    if (
        usage.request_count_min != 0
        or usage.request_count_max != start.authorization.request_limit
    ):
        raise ValueError("crash receipt request range must span its authorization")
    if start.provider is ProviderName.VERTEX:
        if any(value is not None for value in usage.gemini_values() + usage.firecrawl_values()):
            raise ValueError("crash receipt cannot claim unobserved provider usage")
        return
    if (
        usage.firecrawl_reported_credits is not None
        or usage.firecrawl_estimated_credits
        != start.authorization.firecrawl_credit_estimate
        or usage.firecrawl_unresolved_credits_min != 0
        or usage.firecrawl_unresolved_credits_max is not None
    ):
        raise ValueError("Firecrawl crash receipt must preserve an open credit range")


def _validate_vertex_usage(
    start: ProviderAttemptStart,
    receipt: ProviderAttemptReceipt,
) -> None:
    usage = receipt.observed_usage
    if any(value is not None for value in usage.firecrawl_values()):
        raise ValueError("Vertex receipts cannot contain Firecrawl usage")
    if receipt.metadata.dispatch_status is not None:
        raise ValueError("Vertex receipts cannot contain Firecrawl dispatch metadata")
    if receipt.usage_status is ProviderUsageStatus.ESTIMATED:
        raise ValueError("Vertex usage cannot be marked estimated")
    request_exact = usage.request_count_max == usage.request_count_min
    tokens_complete = all(value is not None for value in usage.gemini_values())
    if tokens_complete:
        expected_total = (
            cast(int, usage.gemini_prompt_tokens)
            + cast(int, usage.gemini_thought_tokens)
            + cast(int, usage.gemini_output_tokens)
            + cast(int, usage.gemini_tool_tokens)
        )
        if usage.gemini_total_tokens != expected_total:
            raise ValueError("Gemini total tokens do not match their component counts")
    if receipt.usage_status is ProviderUsageStatus.EXACT and not (
        request_exact and tokens_complete
    ):
        raise ValueError("complete Gemini usage requires complete token and request counts")
    if (
        receipt.usage_status is ProviderUsageStatus.INCOMPLETE
        and request_exact
        and tokens_complete
    ):
        raise ValueError("complete Gemini usage cannot be marked incomplete")
    metadata = receipt.metadata
    if receipt.terminal_status is ProviderTerminalStatus.SUCCEEDED and (
        metadata.finish_reason is not ProviderFinishReason.STOP
        or metadata.provider_response_id_hash is None
        or metadata.provider_model_version != start.model
        or start.model not in HISTORICAL_GEMINI_MODELS
    ):
        raise ValueError(
            "successful Vertex receipts require a STOP finish reason, the authorized "
            "served model, and response metadata"
        )


def _validate_firecrawl_usage(
    start: ProviderAttemptStart,
    receipt: ProviderAttemptReceipt,
) -> None:
    usage = receipt.observed_usage
    if any(value is not None for value in usage.gemini_values()):
        raise ValueError("Firecrawl receipts cannot contain Gemini usage")
    if (
        receipt.metadata.finish_reason is not None
        or receipt.metadata.provider_model_version is not None
    ):
        raise ValueError("Firecrawl receipts cannot contain Gemini response metadata")
    unresolved_min = usage.firecrawl_unresolved_credits_min
    unresolved_max = usage.firecrawl_unresolved_credits_max
    request_exact = usage.request_count_max == usage.request_count_min
    if unresolved_min is None:
        raise ValueError("Firecrawl receipts require an unresolved credit lower bound")

    zero_requests = usage.request_count_min == 0 and usage.request_count_max == 0
    known_zero_dispatch = (
        receipt.terminal_status is ProviderTerminalStatus.CANCELLED
        and receipt.usage_status is ProviderUsageStatus.EXACT
        and zero_requests
        and receipt.metadata.dispatch_status is ProviderDispatchStatus.NOT_DISPATCHED
    )
    if zero_requests and not known_zero_dispatch:
        raise ValueError(
            "zero-request Firecrawl usage requires known pre-dispatch cancellation"
        )
    if not zero_requests and receipt.metadata.dispatch_status is not None:
        raise ValueError("Firecrawl dispatch metadata contradicts observed requests")

    if receipt.usage_status is ProviderUsageStatus.EXACT:
        if (
            not request_exact
            or usage.firecrawl_reported_credits is None
            or usage.firecrawl_estimated_credits is not None
            or unresolved_min != 0
            or unresolved_max != 0
        ):
            raise ValueError("exact Firecrawl usage requires reported credits only")
        return

    estimate = usage.firecrawl_estimated_credits
    expected_estimate = start.authorization.firecrawl_credit_estimate
    if receipt.usage_status is ProviderUsageStatus.ESTIMATED:
        if (
            not request_exact
            or usage.firecrawl_reported_credits is not None
            or estimate is None
            or estimate != expected_estimate
            or unresolved_min != estimate
            or unresolved_max != estimate
        ):
            raise ValueError("estimated Firecrawl usage must match its bounded estimate")
        return

    if usage.firecrawl_reported_credits is not None:
        raise ValueError("incomplete Firecrawl usage cannot claim reported credits")
    if estimate is not None and estimate != expected_estimate:
        raise ValueError("incomplete Firecrawl estimate changed after authorization")
    if request_exact and unresolved_max is not None and unresolved_min == unresolved_max:
        raise ValueError("bounded Firecrawl usage cannot be marked incomplete")


def _aware_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("provider receipt timestamps must be timezone-aware")
    return value.astimezone(UTC)
