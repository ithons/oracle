from __future__ import annotations

from oracle.research.source_cache import SourceDocument
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest, ToolResultPayload


class SyntheticResearchTool:
    def __init__(self, spec: ToolSpec) -> None:
        self.spec = spec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        content = (
            "Synthetic test evidence only; no live source was queried: "
            f"{request.query}"
        )
        return ToolResultPayload(
            documents=(
                SourceDocument(
                    uri=f"local://test/{request.tool_id}/{request.request_id}",
                    title=f"Synthetic test result for {request.tool_id}",
                    publisher="oracle-test",
                    content=content,
                    credibility=0.45,
                    metadata={"task_id": request.task_id},
                ),
            ),
            raw_output={"mode": "synthetic", "tool_id": request.tool_id},
        )
