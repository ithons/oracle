from __future__ import annotations

from oracle.core.types import ForecastPhase, OracleModel


class ToolSpec(OracleModel):
    tool_id: str
    domain: str
    blind_allowed: bool
    market_visible_allowed: bool
    cache_ttl_seconds: int
    requires_auth: bool = False

    def is_allowed(self, phase: ForecastPhase) -> bool:
        if phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
            return self.blind_allowed
        return self.market_visible_allowed


class ToolRegistry:
    def __init__(self, specs: tuple[ToolSpec, ...]) -> None:
        self._specs = {spec.tool_id: spec for spec in specs}

    def get(self, tool_id: str) -> ToolSpec:
        try:
            return self._specs[tool_id]
        except KeyError as exc:
            raise KeyError(f"unknown tool: {tool_id}") from exc

    def allowed_for_phase(self, phase: ForecastPhase) -> tuple[ToolSpec, ...]:
        return tuple(spec for spec in self._specs.values() if spec.is_allowed(phase))
