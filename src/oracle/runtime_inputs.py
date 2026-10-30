from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from oracle.config import Settings
from oracle.core.hashing import sha256_bytes
from oracle.forecasting.profile import ForecastProfile
from oracle.forecasting.roster import active_agents, parse_agent_roster, parse_forecast_profile
from oracle.forecasting.schemas import AgentSpec
from oracle.llm.gemini import (
    ADCCredentialBinding,
    GeminiClientError,
    capture_adc_credential_binding,
    vertex_location_from_settings,
    vertex_project_from_settings,
    vertex_quota_project_from_settings,
)
from oracle.llm.prompts import PromptRegistry, PromptTemplate, parse_prompt_text
from oracle.runtime_assets import resolve_runtime_path
from oracle.tools.registry import ToolRegistry


@dataclass(frozen=True, slots=True)
class RuntimeSource:
    path: Path
    content: bytes = field(repr=False)

    @property
    def content_hash(self) -> str:
        return sha256_bytes(self.content)


@dataclass(frozen=True, slots=True)
class RuntimePromptSource:
    source: RuntimeSource
    template: PromptTemplate


@dataclass(frozen=True, slots=True)
class RuntimeProviderRouting:
    vertex_project: str | None
    vertex_location: str
    vertex_quota_project: str | None
    vertex_adc_binding: ADCCredentialBinding | None = field(repr=False)
    vertex_adc_error: str | None
    firecrawl_api_key: str | None = field(repr=False)


@dataclass(frozen=True, slots=True)
class RuntimeInputs:
    agents: tuple[AgentSpec, ...]
    """The agents this run executes: the first ``profile.agent_count`` of the roster."""
    profile: ForecastProfile
    agent_roster_source: RuntimeSource
    prompts: PromptRegistry
    prompt_sources: tuple[RuntimePromptSource, ...]
    tool_registry: ToolRegistry
    tool_registry_source: RuntimeSource
    provider_routing: RuntimeProviderRouting


def capture_runtime_inputs(
    settings: Settings,
    *,
    prompt_dir: Path | None = None,
    bind_vertex_credentials: bool = False,
    profile: ForecastProfile | None = None,
) -> RuntimeInputs:
    """Capture inputs for ``profile``, or the roster file's own profile when omitted."""
    vertex_project = vertex_project_from_settings(settings.llm)
    vertex_location = vertex_location_from_settings(settings.llm)
    vertex_quota_project = vertex_quota_project_from_settings(settings.llm)
    roster_source = _read_source(resolve_runtime_path(settings.forecasting.agent_registry_path))
    roster = parse_agent_roster(roster_source.content, source=roster_source.path)
    resolved_profile = profile or parse_forecast_profile(
        roster_source.content, source=roster_source.path
    )
    agents = active_agents(roster, resolved_profile)
    resolved_prompt_dir = resolve_runtime_path(prompt_dir or settings.forecasting.prompt_dir)
    prompt_sources = tuple(
        _read_prompt_source(path) for path in sorted(resolved_prompt_dir.glob("*.md"))
    )
    tool_source = _read_source(resolve_runtime_path(settings.tools.registry_path))
    vertex_adc_binding: ADCCredentialBinding | None = None
    vertex_adc_error: str | None = None
    if bind_vertex_credentials:
        try:
            vertex_adc_binding = capture_adc_credential_binding()
        except GeminiClientError as exc:
            vertex_adc_error = str(exc)
    return RuntimeInputs(
        agents=agents,
        profile=resolved_profile,
        agent_roster_source=roster_source,
        prompts=PromptRegistry(tuple(item.template for item in prompt_sources)),
        prompt_sources=prompt_sources,
        tool_registry=ToolRegistry.from_bytes(
            tool_source.content,
            source=tool_source.path,
        ),
        tool_registry_source=tool_source,
        provider_routing=RuntimeProviderRouting(
            vertex_project=vertex_project,
            vertex_location=vertex_location,
            vertex_quota_project=vertex_quota_project,
            vertex_adc_binding=vertex_adc_binding,
            vertex_adc_error=vertex_adc_error,
            firecrawl_api_key=os.getenv(settings.tools.firecrawl_api_key_env),
        ),
    )


def _read_prompt_source(path: Path) -> RuntimePromptSource:
    source = _read_source(path)
    try:
        text = source.content.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"prompt is not valid UTF-8: {path}") from exc
    return RuntimePromptSource(
        source=source,
        template=parse_prompt_text(text, source=path),
    )


def _read_source(path: Path) -> RuntimeSource:
    return RuntimeSource(path=path, content=path.read_bytes())
