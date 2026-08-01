from __future__ import annotations

from datetime import datetime

from pydantic import Field

from oracle.core.types import ForecastPhase, JsonValue, OracleModel, VisibilityPhase
from oracle.research.source_cache import SourceDocument


class ToolProviderResponseError(RuntimeError):
    """Carries safe spend metadata from a rejected provider response."""

    fatal = False

    def __init__(
        self,
        message: str,
        *,
        provider: str,
        operation: str,
        credits_used: int | None,
        estimated_credits: int,
        provider_attempt_id: str | None = None,
    ) -> None:
        super().__init__(message)
        if not provider or not operation:
            raise ValueError("tool provider failure metadata must identify its source")
        if credits_used is not None and (
            type(credits_used) is not int or credits_used < 0
        ):
            raise ValueError("reported tool credits must be a nonnegative integer")
        if type(estimated_credits) is not int or estimated_credits < 0:
            raise ValueError("estimated tool credits must be a nonnegative integer")
        if provider_attempt_id is not None and not _is_provider_attempt_id(
            provider_attempt_id
        ):
            raise ValueError("tool provider attempt ID is invalid")
        self.provider = provider
        self.operation = operation
        self.credits_used = credits_used
        self.estimated_credits = estimated_credits
        self.provider_attempt_id = provider_attempt_id
        self.execution_result: ToolExecutionResult | None = None

    def spend_payload(self) -> dict[str, JsonValue]:
        return {
            "provider": self.provider,
            "operation": self.operation,
            "credits_used": self.credits_used,
            "estimated_credits": self.estimated_credits,
            "credit_cost_kind": (
                "reported" if self.credits_used is not None else "estimate"
            ),
        }


class ToolCostCeilingError(ToolProviderResponseError):
    """Raised when a provider reports spend above an authorized tool ceiling."""

    fatal = True


class CleanEvidenceRejectedError(ValueError):
    """A source was rejected because blind-safe evidence could not be extracted."""


class ToolRequest(OracleModel):
    request_id: str
    tool_id: str
    phase: ForecastPhase
    query: str
    task_id: str | None = None
    dedup_key: str | None = None
    freshness_required: bool = True
    parameters: dict[str, JsonValue] = Field(default_factory=dict)


class ToolResultPayload(OracleModel):
    provider_attempt_id: str | None = Field(
        default=None,
        pattern=r"^pat_[0-9a-f]{40}$",
        exclude=True,
    )
    documents: tuple[SourceDocument, ...] = ()
    raw_output: dict[str, JsonValue] = Field(default_factory=dict)


class ToolExecutionResult(OracleModel):
    request: ToolRequest
    provider_attempt_id: str | None = Field(
        default=None,
        pattern=r"^pat_[0-9a-f]{40}$",
    )
    visibility: VisibilityPhase
    cache_key: str
    cached: bool
    succeeded: bool = True
    error: str | None = None
    latency_ms: int
    artifact_hash: str | None
    cache_created_at: datetime | None = None
    cache_expires_at: datetime | None = None
    payload: ToolResultPayload


class ToolCacheEntry(OracleModel):
    key: str
    namespace: str
    visibility: VisibilityPhase
    artifact_hash: str
    created_at: datetime
    expires_at: datetime | None = None
    integrity_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


def _is_provider_attempt_id(value: str) -> bool:
    return (
        len(value) == 44
        and value.startswith("pat_")
        and all(character in "0123456789abcdef" for character in value[4:])
    )
