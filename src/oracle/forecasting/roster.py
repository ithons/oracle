from __future__ import annotations

import tomllib
from pathlib import Path

from pydantic import ValidationError

from oracle.forecasting.profile import ForecastProfile
from oracle.forecasting.schemas import AgentSpec


class AgentRosterError(ValueError):
    pass


def load_agent_roster(path: Path) -> tuple[AgentSpec, ...]:
    return parse_agent_roster(path.read_bytes(), source=path)


def parse_agent_roster(content: bytes, *, source: Path) -> tuple[AgentSpec, ...]:
    """Every rostered agent in priority order; a profile runs the first ``agent_count``."""
    raw = _load(content, source)
    raw_agents = raw.get("agents")
    if not isinstance(raw_agents, list):
        raise AgentRosterError(f"agent config must contain [[agents]] entries: {source}")
    agents = tuple(AgentSpec.model_validate(_agent_payload(raw_agent)) for raw_agent in raw_agents)
    if not agents:
        raise AgentRosterError(f"agent config must contain at least one agent: {source}")
    _assert_unique_agent_ids(agents)
    return agents


def parse_forecast_profile(content: bytes, *, source: Path) -> ForecastProfile:
    """The roster file's default profile.

    A file without a [profile] table predates profiles and keeps the original pipeline:
    every rostered agent, every stage, no triage.
    """
    raw = _load(content, source).get("profile")
    if raw is None:
        agents = parse_agent_roster(content, source=source)
        return ForecastProfile(agent_count=len(agents), triage=False)
    if not isinstance(raw, dict):
        raise AgentRosterError(f"agent config [profile] must be a table: {source}")
    try:
        return ForecastProfile.model_validate(raw)
    except ValidationError as exc:
        raise AgentRosterError(f"invalid agent config [profile]: {source}: {exc}") from exc


def active_agents(agents: tuple[AgentSpec, ...], profile: ForecastProfile) -> tuple[AgentSpec, ...]:
    if profile.agent_count > len(agents):
        raise AgentRosterError(
            f"profile asks for {profile.agent_count} agents but the roster has {len(agents)}"
        )
    return agents[: profile.agent_count]


def _load(content: bytes, source: Path) -> dict[str, object]:
    try:
        return tomllib.loads(content.decode("utf-8"))
    except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
        raise AgentRosterError(f"invalid agent config: {source}") from exc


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
