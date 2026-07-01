from __future__ import annotations

from typing import Protocol

from pydantic import Field

from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue, OracleModel
from oracle.market.quarantine import assert_price_blind
from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class MCPToolResponse(OracleModel):
    documents: tuple[SourceDocument, ...] = ()
    raw_output: dict[str, JsonValue] = Field(default_factory=dict)


class MCPToolInvoker(Protocol):
    async def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, JsonValue],
    ) -> MCPToolResponse:
        raise NotImplementedError


class MCPResearchTool:
    def __init__(
        self,
        spec: ToolSpec,
        *,
        invoker: MCPToolInvoker,
        mcp_tool_name: str | None = None,
    ) -> None:
        self.spec = spec
        self._invoker = invoker
        self._mcp_tool_name = mcp_tool_name or spec.tool_id

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        response = await self._invoker.call_tool(
            self._mcp_tool_name,
            _request_arguments(request),
        )
        payload = ToolResultPayload(
            documents=tuple(
                document.model_copy(
                    update={
                        "metadata": {
                            **document.metadata,
                            "fetched_by": "mcp",
                            "mcp_tool_name": self._mcp_tool_name,
                        }
                    }
                )
                for document in response.documents
            ),
            raw_output={
                "mcp_tool_name": self._mcp_tool_name,
                "fetched_at": utc_now().isoformat(),
                "mcp_raw_output": response.raw_output,
            },
        )
        if request.phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
            assert_price_blind(payload)
        return payload


def _request_arguments(request: ToolRequest) -> dict[str, JsonValue]:
    arguments: dict[str, JsonValue] = {
        "request_id": request.request_id,
        "phase": request.phase.value,
        "query": request.query,
        "parameters": request.parameters,
        "freshness_required": request.freshness_required,
    }
    if request.task_id is not None:
        arguments["task_id"] = request.task_id
    if request.dedup_key is not None:
        arguments["dedup_key"] = request.dedup_key
    return arguments
