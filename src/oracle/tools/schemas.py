from __future__ import annotations

from datetime import datetime

from pydantic import Field

from oracle.core.types import ForecastPhase, JsonValue, OracleModel, VisibilityPhase
from oracle.research.source_cache import SourceDocument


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
    documents: tuple[SourceDocument, ...] = ()
    raw_output: dict[str, JsonValue] = Field(default_factory=dict)


class ToolExecutionResult(OracleModel):
    request: ToolRequest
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
