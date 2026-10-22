from __future__ import annotations

from collections.abc import Mapping
from typing import Literal, Protocol, TypeVar, runtime_checkable

from pydantic import BaseModel, Field

from oracle.core.types import JsonValue, OracleModel

T = TypeVar("T", bound=BaseModel)


class StructuredLLMClient(Protocol):
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        raise NotImplementedError


class LLMCallRecord(OracleModel):
    """Execution trace of one call.

    token_output counts response candidates only. Billed output also includes
    thinking tokens, so cost must come from provider_attempt_receipts
    (gemini_thought_tokens + gemini_output_tokens), never from this record.
    """

    sequence: int = Field(ge=1)
    provider_attempt_id: str | None = Field(
        default=None,
        pattern=r"^pat_[0-9a-f]{40}$",
    )
    prompt_name: str
    prompt_version: str
    provider: str
    model: str
    input_hash: str
    output_hash: str | None = None
    latency_ms: int = Field(ge=0)
    token_input: int | None = Field(default=None, ge=0)
    token_output: int | None = Field(default=None, ge=0)
    retry_count: int = Field(default=0, ge=0)
    provider_request_count: int | None = Field(default=None, ge=0)
    status: Literal["completed", "failed"]
    raw_artifact_hash: str | None = None
    error_type: str | None = None
    error_message: str | None = None
    metadata: dict[str, JsonValue] = Field(default_factory=dict)


@runtime_checkable
class LLMTraceProvider(Protocol):
    @property
    def llm_call_records(self) -> tuple[LLMCallRecord, ...]:
        raise NotImplementedError
