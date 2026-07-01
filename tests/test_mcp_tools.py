from __future__ import annotations

import pytest

from oracle.core.types import ForecastPhase, JsonValue
from oracle.market.quarantine import PriceLeakageError
from oracle.research.source_cache import SourceDocument
from oracle.tools.mcp import MCPResearchTool, MCPToolResponse
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest


async def test_mcp_research_tool_maps_requests_and_documents() -> None:
    spec = _mcp_spec()
    invoker = FakeMCPInvoker(
        MCPToolResponse(
            documents=(
                SourceDocument(
                    uri="mcp://search/result-1",
                    title="Result",
                    publisher="mcp-server",
                    content="Evidence from a connected MCP source.",
                    credibility=0.7,
                    metadata={"source": "fixture"},
                ),
            ),
            raw_output={"result_count": 1},
        )
    )
    tool = MCPResearchTool(spec, invoker=invoker, mcp_tool_name="search")

    result = await tool.run(
        ToolRequest(
            request_id="request_1",
            tool_id=spec.tool_id,
            phase=ForecastPhase.BLIND,
            query="Find authoritative evidence.",
            task_id="task_1",
            dedup_key="dedup_1",
            parameters={"market_ticker": "KXABC-26DEC31-T1"},
        )
    )

    assert invoker.calls == (
        (
            "search",
            {
                "request_id": "request_1",
                "phase": "blind",
                "query": "Find authoritative evidence.",
                "parameters": {"market_ticker": "KXABC-26DEC31-T1"},
                "freshness_required": True,
                "task_id": "task_1",
                "dedup_key": "dedup_1",
            },
        ),
    )
    document = result.documents[0]
    assert document.metadata["fetched_by"] == "mcp"
    assert document.metadata["mcp_tool_name"] == "search"
    assert result.raw_output["mcp_tool_name"] == "search"
    assert result.raw_output["mcp_raw_output"] == {"result_count": 1}


async def test_mcp_research_tool_rejects_blind_price_bearing_output() -> None:
    tool = MCPResearchTool(
        _mcp_spec(),
        invoker=FakeMCPInvoker(MCPToolResponse(raw_output={"yes_bid": 42})),
    )

    with pytest.raises(PriceLeakageError, match="price-bearing fields"):
        await tool.run(
            ToolRequest(
                request_id="request_1",
                tool_id="mcp_search",
                phase=ForecastPhase.BLIND,
                query="Find evidence.",
            )
        )


def _mcp_spec() -> ToolSpec:
    return ToolSpec(
        tool_id="mcp_search",
        domain="mcp",
        aliases=("mcp",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )


class FakeMCPInvoker:
    def __init__(self, response: MCPToolResponse) -> None:
        self._response = response
        self.calls: tuple[tuple[str, dict[str, JsonValue]], ...] = ()

    async def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, JsonValue],
    ) -> MCPToolResponse:
        self.calls = (*self.calls, (tool_name, arguments))
        return self._response
