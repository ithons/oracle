from __future__ import annotations

import tomllib
from pathlib import Path

from oracle.forecasting.schemas import AgentSpec


class AgentRosterError(ValueError):
    pass


def load_agent_roster(path: Path) -> tuple[AgentSpec, ...]:
    with path.open("rb") as file:
        raw = tomllib.load(file)
    raw_agents = raw.get("agents")
    if not isinstance(raw_agents, list):
        raise AgentRosterError(f"agent config must contain [[agents]] entries: {path}")
    agents = tuple(AgentSpec.model_validate(_agent_payload(raw_agent)) for raw_agent in raw_agents)
    if not agents:
        raise AgentRosterError(f"agent config must contain at least one agent: {path}")
    _assert_unique_agent_ids(agents)
    return agents


def _agent_payload(raw_agent: object) -> dict[str, object]:
    if not isinstance(raw_agent, dict):
        raise AgentRosterError("agent entries must be TOML tables")
    payload = dict(raw_agent)
    if "id" in payload:
        payload["agent_id"] = payload.pop("id")
    return payload


def _assert_unique_agent_ids(agents: tuple[AgentSpec, ...]) -> None:
    agent_ids = [agent.agent_id for agent in agents]
    duplicates = sorted({agent_id for agent_id in agent_ids if agent_ids.count(agent_id) > 1})
    if duplicates:
        raise AgentRosterError(f"duplicate agent id: {', '.join(duplicates)}")
