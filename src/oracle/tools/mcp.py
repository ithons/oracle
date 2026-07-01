from __future__ import annotations

import asyncio
import json
import os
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


class MCPJsonRpcError(RuntimeError):
    pass


class MCPToolInvoker(Protocol):
    async def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, JsonValue],
    ) -> MCPToolResponse:
        raise NotImplementedError


class MCPJsonRpcTransport(Protocol):
    async def request(
        self,
        method: str,
        params: dict[str, JsonValue],
    ) -> dict[str, JsonValue]:
        raise NotImplementedError


class MCPJsonRpcInvoker:
    def __init__(
        self,
        *,
        transport: MCPJsonRpcTransport,
        server_name: str = "mcp",
    ) -> None:
        self._transport = transport
        self._server_name = server_name

    async def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, JsonValue],
    ) -> MCPToolResponse:
        result = await self._transport.request(
            "tools/call",
            {
                "name": tool_name,
                "arguments": arguments,
            },
        )
        return _tool_response_from_json_rpc_result(
            tool_name=tool_name,
            server_name=self._server_name,
            result=result,
        )


class MCPStdioTransport:
    def __init__(
        self,
        *,
        command: tuple[str, ...],
        env: dict[str, str] | None = None,
    ) -> None:
        if not command:
            raise MCPJsonRpcError("MCP stdio command must not be empty")
        self._command = command
        self._env = env
        self._process: asyncio.subprocess.Process | None = None
        self._next_id = 1

    async def request(
        self,
        method: str,
        params: dict[str, JsonValue],
    ) -> dict[str, JsonValue]:
        process = await self._ensure_process()
        if process.stdin is None or process.stdout is None:
            raise MCPJsonRpcError("MCP stdio process is missing pipes")
        request_id = self._next_id
        self._next_id += 1
        process.stdin.write(
            (
                json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": request_id,
                        "method": method,
                        "params": params,
                    }
                )
                + "\n"
            ).encode("utf-8")
        )
        await process.stdin.drain()
        while True:
            line = await process.stdout.readline()
            if not line:
                raise MCPJsonRpcError("MCP stdio process closed before response")
            message = _json_object(json.loads(line.decode("utf-8")))
            if message.get("id") != request_id:
                continue
            error = message.get("error")
            if error is not None:
                raise MCPJsonRpcError(f"MCP JSON-RPC error: {error}")
            result = message.get("result")
            if not isinstance(result, dict):
                raise MCPJsonRpcError("MCP JSON-RPC response result must be an object")
            return _json_object(result)

    async def aclose(self) -> None:
        if self._process is None:
            return
        self._process.terminate()
        await self._process.wait()
        self._process = None

    async def _ensure_process(self) -> asyncio.subprocess.Process:
        if self._process is not None:
            return self._process
        self._process = await asyncio.create_subprocess_exec(
            *self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=os.environ | self._env if self._env is not None else None,
        )
        return self._process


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


def _tool_response_from_json_rpc_result(
    *,
    tool_name: str,
    server_name: str,
    result: dict[str, JsonValue],
) -> MCPToolResponse:
    documents: list[SourceDocument] = []
    raw_content = result.get("content")
    if isinstance(raw_content, list):
        for index, item in enumerate(raw_content):
            if not isinstance(item, dict):
                continue
            text = _mcp_content_text(item)
            if text is None:
                continue
            documents.append(
                SourceDocument(
                    uri=_mcp_content_uri(item) or f"mcp://{server_name}/{tool_name}/{index}",
                    title=_mcp_content_title(item) or f"MCP result {index + 1}",
                    publisher=server_name,
                    content=text,
                    content_type="text/plain",
                    credibility=0.6,
                    metadata={
                        "mcp_tool_name": tool_name,
                        "mcp_content_index": index,
                        "mcp_content_type": _json_value(item.get("type")),
                    },
                )
            )
    structured_content = result.get("structuredContent")
    if isinstance(structured_content, dict):
        documents.append(
            SourceDocument(
                uri=f"mcp://{server_name}/{tool_name}/structured",
                title="MCP structured content",
                publisher=server_name,
                content=json.dumps(structured_content, sort_keys=True),
                content_type="application/json",
                credibility=0.6,
                metadata={
                    "mcp_tool_name": tool_name,
                    "mcp_content_type": "structuredContent",
                },
            )
        )
    return MCPToolResponse(documents=tuple(documents), raw_output=result)


def _mcp_content_text(item: dict[str, JsonValue]) -> str | None:
    text = item.get("text")
    if isinstance(text, str) and text.strip():
        return text.strip()
    resource = item.get("resource")
    if isinstance(resource, dict):
        resource_text = resource.get("text")
        if isinstance(resource_text, str) and resource_text.strip():
            return resource_text.strip()
    return None


def _mcp_content_uri(item: dict[str, JsonValue]) -> str | None:
    uri = item.get("uri")
    if isinstance(uri, str) and uri.strip():
        return uri.strip()
    resource = item.get("resource")
    if isinstance(resource, dict):
        resource_uri = resource.get("uri")
        if isinstance(resource_uri, str) and resource_uri.strip():
            return resource_uri.strip()
    return None


def _mcp_content_title(item: dict[str, JsonValue]) -> str | None:
    title = item.get("title")
    if isinstance(title, str) and title.strip():
        return title.strip()
    return None


def _json_object(value: object) -> dict[str, JsonValue]:
    if not isinstance(value, dict):
        raise MCPJsonRpcError("expected JSON object")
    return {str(key): _json_value(child) for key, child in value.items()}


def _json_value(value: object) -> JsonValue:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    return str(value)
