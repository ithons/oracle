from __future__ import annotations

import tomllib
from pathlib import Path

from pydantic import Field, model_validator

from oracle.core.types import OracleModel
from oracle.tools.mcp import MCPJsonRpcInvoker, MCPResearchTool, MCPStdioTransport
from oracle.tools.registry import ToolSpec


class MCPProfileError(ValueError):
    pass


class MCPToolProfile(OracleModel):
    tool_id: str
    server_name: str
    mcp_tool_name: str
    command: tuple[str, ...]
    enabled: bool = True
    env: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def command_must_not_be_empty(self) -> MCPToolProfile:
        if not self.command:
            raise MCPProfileError("MCP profile command must not be empty")
        return self


class MCPProfileRegistry:
    def __init__(self, profiles: tuple[MCPToolProfile, ...]) -> None:
        self._profiles = _index_profiles(profiles)

    @classmethod
    def from_toml(cls, path: Path) -> MCPProfileRegistry:
        with path.open("rb") as file:
            raw = tomllib.load(file)
        raw_profiles = raw.get("profiles", [])
        if not isinstance(raw_profiles, list):
            raise MCPProfileError("MCP profile config must contain [[profiles]] entries")
        return cls(tuple(MCPToolProfile.model_validate(profile) for profile in raw_profiles))

    def enabled_tool(self, spec: ToolSpec) -> MCPResearchTool | None:
        profile = self._profiles.get(spec.tool_id)
        if profile is None or not profile.enabled:
            return None
        return MCPResearchTool(
            spec,
            invoker=MCPJsonRpcInvoker(
                transport=MCPStdioTransport(
                    command=profile.command,
                    env=profile.env or None,
                ),
                server_name=profile.server_name,
            ),
            mcp_tool_name=profile.mcp_tool_name,
        )


def _index_profiles(profiles: tuple[MCPToolProfile, ...]) -> dict[str, MCPToolProfile]:
    by_tool_id: dict[str, MCPToolProfile] = {}
    for profile in profiles:
        if profile.tool_id in by_tool_id:
            raise MCPProfileError(f"duplicate MCP profile tool_id: {profile.tool_id}")
        by_tool_id[profile.tool_id] = profile
    return by_tool_id
