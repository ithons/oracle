from __future__ import annotations

import tomllib
from pathlib import Path

from pydantic import Field, model_validator

from oracle.core.types import ForecastPhase, OracleModel


class ToolRegistryError(ValueError):
    pass


class ToolPermissionError(PermissionError):
    pass


class ToolSpec(OracleModel):
    tool_id: str = Field(alias="id")
    domain: str
    blind_allowed: bool
    market_visible_allowed: bool
    cache_ttl_seconds: int = Field(ge=0)
    fresh_cache_ttl_seconds: int | None = Field(default=None, ge=0)
    requires_auth: bool = False
    version: str = "v1"
    aliases: tuple[str, ...] = ()
    price_bearing: bool = False

    @model_validator(mode="after")
    def price_bearing_tools_are_not_blind_allowed(self) -> ToolSpec:
        if self.price_bearing and self.blind_allowed:
            raise ToolRegistryError("price-bearing tools must not be blind-stage allowed")
        return self

    def cache_ttl_for(self, *, freshness_required: bool) -> int:
        if not freshness_required or self.fresh_cache_ttl_seconds is None:
            return self.cache_ttl_seconds
        return min(self.cache_ttl_seconds, self.fresh_cache_ttl_seconds)

    def is_allowed(self, phase: ForecastPhase) -> bool:
        if phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
            return self.blind_allowed
        return self.market_visible_allowed

    def matches_any_domain(self, domains: tuple[str, ...]) -> bool:
        normalized = {domain.strip().lower() for domain in domains}
        candidates = {
            self.tool_id.lower(),
            self.domain.lower(),
            *(alias.lower() for alias in self.aliases),
        }
        return bool(normalized & candidates)


class ToolRegistry:
    def __init__(self, specs: tuple[ToolSpec, ...]) -> None:
        self._specs = _index_specs(specs)

    @classmethod
    def from_toml(cls, path: Path) -> ToolRegistry:
        return cls.from_bytes(path.read_bytes(), source=path)

    @classmethod
    def from_bytes(cls, content: bytes, *, source: Path) -> ToolRegistry:
        try:
            raw = tomllib.loads(content.decode("utf-8"))
        except (UnicodeDecodeError, tomllib.TOMLDecodeError) as exc:
            raise ToolRegistryError(f"invalid tool config: {source}") from exc
        raw_tools = raw.get("tools")
        if not isinstance(raw_tools, list):
            raise ToolRegistryError(f"tool config must contain [[tools]] entries: {source}")
        return cls(tuple(ToolSpec.model_validate(raw_tool) for raw_tool in raw_tools))

    def get(self, tool_id: str) -> ToolSpec:
        try:
            return self._specs[tool_id]
        except KeyError as exc:
            raise ToolRegistryError(f"unknown tool: {tool_id}") from exc

    def allowed_for_phase(self, phase: ForecastPhase) -> tuple[ToolSpec, ...]:
        return tuple(spec for spec in self._specs.values() if spec.is_allowed(phase))

    def allowed_for_domains(
        self,
        domains: tuple[str, ...],
        phase: ForecastPhase,
    ) -> tuple[ToolSpec, ...]:
        specs = self.allowed_for_phase(phase)
        if not domains:
            return specs
        return tuple(spec for spec in specs if spec.matches_any_domain(domains))

    def assert_allowed(self, tool_id: str, phase: ForecastPhase) -> ToolSpec:
        spec = self.get(tool_id)
        if not spec.is_allowed(phase):
            raise ToolPermissionError(
                f"tool {tool_id} is not allowed during forecast phase {phase.value}"
            )
        return spec


def _index_specs(specs: tuple[ToolSpec, ...]) -> dict[str, ToolSpec]:
    by_id: dict[str, ToolSpec] = {}
    for spec in specs:
        if spec.tool_id in by_id:
            raise ToolRegistryError(f"duplicate tool id: {spec.tool_id}")
        by_id[spec.tool_id] = spec
    return by_id
