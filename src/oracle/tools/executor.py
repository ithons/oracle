from __future__ import annotations

from time import perf_counter
from typing import Protocol

from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, VisibilityPhase
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.tools.cache import LocalToolCache
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.schemas import ToolExecutionResult, ToolRequest, ToolResultPayload


class ResearchTool(Protocol):
    spec: ToolSpec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        raise NotImplementedError


class ToolExecutionError(RuntimeError):
    pass


class ToolExecutor:
    def __init__(
        self,
        *,
        registry: ToolRegistry,
        tools: tuple[ResearchTool, ...],
        cache: LocalToolCache | None = None,
    ) -> None:
        self._registry = registry
        self._tools = {tool.spec.tool_id: tool for tool in tools}
        self._cache = cache

    def available_for_domains(
        self,
        domains: tuple[str, ...],
        phase: ForecastPhase,
    ) -> tuple[ToolSpec, ...]:
        return tuple(
            spec
            for spec in self._registry.allowed_for_domains(domains, phase)
            if spec.tool_id in self._tools
        )

    async def execute(self, request: ToolRequest) -> ToolExecutionResult:
        spec = self._registry.assert_allowed(request.tool_id, request.phase)
        tool = self._tools.get(spec.tool_id)
        if tool is None:
            raise ToolExecutionError(f"tool implementation is not registered: {spec.tool_id}")

        visibility = visibility_for_phase(request.phase)
        cache_key = build_tool_cache_key(spec, request, visibility)
        if self._cache is not None and spec.cache_ttl_seconds > 0:
            hit = self._cache.get(cache_key)
            if hit is not None:
                _assert_blind_safe(request, hit.payload)
                return ToolExecutionResult(
                    request=request,
                    visibility=visibility,
                    cache_key=cache_key,
                    cached=True,
                    latency_ms=0,
                    artifact_hash=hit.entry.artifact_hash,
                    cache_created_at=hit.entry.created_at,
                    cache_expires_at=hit.entry.expires_at,
                    payload=hit.payload,
                )

        started = perf_counter()
        try:
            payload = await tool.run(request)
            _assert_blind_safe(request, payload)
        except PriceLeakageError:
            raise
        except Exception as exc:
            latency_ms = int((perf_counter() - started) * 1000)
            error = f"{type(exc).__name__}: {exc}"
            return ToolExecutionResult(
                request=request,
                visibility=visibility,
                cache_key=cache_key,
                cached=False,
                succeeded=False,
                error=error,
                latency_ms=latency_ms,
                artifact_hash=None,
                payload=ToolResultPayload(
                    raw_output={
                        "error": error,
                        "tool_id": spec.tool_id,
                    }
                ),
            )
        latency_ms = int((perf_counter() - started) * 1000)
        entry = None
        if self._cache is not None and spec.cache_ttl_seconds > 0:
            entry = self._cache.put(
                key=cache_key,
                namespace=spec.tool_id,
                visibility=visibility,
                payload=payload,
                ttl_seconds=spec.cache_ttl_seconds,
            )
        return ToolExecutionResult(
            request=request,
            visibility=visibility,
            cache_key=cache_key,
            cached=False,
            latency_ms=latency_ms,
            artifact_hash=entry.artifact_hash if entry is not None else None,
            cache_created_at=entry.created_at if entry is not None else None,
            cache_expires_at=entry.expires_at if entry is not None else None,
            payload=payload,
        )


def visibility_for_phase(phase: ForecastPhase) -> VisibilityPhase:
    if phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
        return VisibilityPhase.BLIND
    return VisibilityPhase.MARKET_VISIBLE


def build_tool_cache_key(
    spec: ToolSpec,
    request: ToolRequest,
    visibility: VisibilityPhase,
) -> str:
    digest = sha256_json(
        {
            "tool_id": spec.tool_id,
            "tool_version": spec.version,
            "visibility": visibility.value,
            "phase": request.phase.value,
            "query": request.query,
            "parameters": request.parameters,
            "freshness_required": request.freshness_required,
        }
    )
    return f"tool_{digest[:40]}"


def _assert_blind_safe(request: ToolRequest, payload: ToolResultPayload) -> None:
    if request.phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
        assert_price_blind(payload)
