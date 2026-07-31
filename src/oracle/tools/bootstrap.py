from __future__ import annotations

from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class BootstrapResearchTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        document = SourceDocument(
            uri=f"local://tool/{request.tool_id}/{request.dedup_key or request.request_id}",
            title=f"Synthetic smoke-test result for {request.tool_id}",
            publisher="oracle",
            content=(
                "Synthetic smoke-test evidence only; no live source was queried: "
                f"{request.query}"
            ),
            credibility=0.45,
            metadata={
                "request_id": request.request_id,
                "task_id": request.task_id,
                "dedup_key": request.dedup_key,
                "tool_id": request.tool_id,
                "phase": request.phase.value,
                "cached_tool": False,
            },
        )
        return ToolResultPayload(
            documents=(document,),
            raw_output={
                "mode": "bootstrap",
                "tool_id": request.tool_id,
                "query": request.query,
            },
        )
