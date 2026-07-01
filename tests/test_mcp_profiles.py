from __future__ import annotations

from pathlib import Path

import pytest

from oracle.tools.mcp import MCPResearchTool
from oracle.tools.mcp_profiles import MCPProfileError, MCPProfileRegistry
from oracle.tools.registry import ToolSpec


def test_mcp_profile_registry_builds_enabled_tool(tmp_path: Path) -> None:
    profiles_path = tmp_path / "mcp.toml"
    profiles_path.write_text(
        """
[[profiles]]
tool_id = "mcp_web_search"
server_name = "search-server"
mcp_tool_name = "search"
command = ["python", "-m", "server"]
""".strip(),
        encoding="utf-8",
    )

    registry = MCPProfileRegistry.from_toml(profiles_path)
    tool = registry.enabled_tool(_spec("mcp_web_search"))

    assert isinstance(tool, MCPResearchTool)


def test_mcp_profile_registry_ignores_disabled_profiles(tmp_path: Path) -> None:
    profiles_path = tmp_path / "mcp.toml"
    profiles_path.write_text(
        """
[[profiles]]
tool_id = "mcp_web_search"
server_name = "search-server"
mcp_tool_name = "search"
command = ["python", "-m", "server"]
enabled = false
""".strip(),
        encoding="utf-8",
    )

    registry = MCPProfileRegistry.from_toml(profiles_path)

    assert registry.enabled_tool(_spec("mcp_web_search")) is None


def test_mcp_profile_registry_rejects_duplicate_tool_ids(tmp_path: Path) -> None:
    profiles_path = tmp_path / "mcp.toml"
    profiles_path.write_text(
        """
[[profiles]]
tool_id = "mcp_web_search"
server_name = "search-a"
mcp_tool_name = "search"
command = ["python", "-m", "server_a"]

[[profiles]]
tool_id = "mcp_web_search"
server_name = "search-b"
mcp_tool_name = "search"
command = ["python", "-m", "server_b"]
""".strip(),
        encoding="utf-8",
    )

    with pytest.raises(MCPProfileError, match="duplicate MCP profile tool_id"):
        MCPProfileRegistry.from_toml(profiles_path)


def _spec(tool_id: str) -> ToolSpec:
    return ToolSpec(
        tool_id=tool_id,
        domain="mcp",
        aliases=("mcp",),
        blind_allowed=True,
        market_visible_allowed=True,
        cache_ttl_seconds=300,
    )
