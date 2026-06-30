from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol, TypeVar

from pydantic import BaseModel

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
    prompt_name: str
    prompt_version: str
    provider: str
    model: str
    input_hash: str
    output_hash: str
    latency_ms: int
    token_input: int | None = None
    token_output: int | None = None
