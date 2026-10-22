from __future__ import annotations

import logging
from time import perf_counter
from typing import Protocol

from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, JsonValue, VisibilityPhase
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.persistence.provider_receipts import FatalProviderJournalError
from oracle.research.source_cache import normalize_source_uri
from oracle.tools.cache import LocalToolCache
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.schemas import (
    CleanEvidenceRejectedError,
    ToolCostCeilingError,
    ToolExecutionResult,
    ToolProviderResponseError,
    ToolRequest,
    ToolResultPayload,
)
from oracle.tools.web import WebToolError

logger = logging.getLogger(__name__)


class ResearchTool(Protocol):
    spec: ToolSpec

    async def run(self, request: ToolRequest) -> ToolResultPayload:
        raise NotImplementedError


class ToolExecutionError(RuntimeError):
    pass


class PostReceiptPriceLeakageError(PriceLeakageError):
    """A billed provider result failed blind quarantine; carries its blind-safe trace."""

    def __init__(self, message: str, *, execution_result: ToolExecutionResult) -> None:
        super().__init__(message)
        self.execution_result = execution_result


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
        cache_ttl_seconds = spec.cache_ttl_for(freshness_required=request.freshness_required)
        if self._cache is not None and cache_ttl_seconds > 0:
            hit = self._cache.get(
                cache_key,
                namespace=spec.tool_id,
                visibility=visibility,
            )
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
        payload: ToolResultPayload | None = None
        try:
            payload = await tool.run(request)
            _assert_blind_safe(request, payload)
        except FatalProviderJournalError:
            raise
        except CleanEvidenceRejectedError as exc:
            latency_ms = int((perf_counter() - started) * 1000)
            error = _with_detail("InsufficientCleanEvidence: blind-safe source rejected", exc)
            spend = exc.spend_payload() if isinstance(exc, ToolProviderResponseError) else {}
            failure_payload = ToolResultPayload(
                raw_output={**spend, "error": error, "tool_id": spec.tool_id}
            )
            _assert_blind_safe(request, failure_payload)
            return ToolExecutionResult(
                request=request,
                provider_attempt_id=(
                    exc.provider_attempt_id
                    if isinstance(exc, ToolProviderResponseError)
                    else None
                ),
                visibility=visibility,
                cache_key=cache_key,
                cached=False,
                succeeded=False,
                error=error,
                latency_ms=latency_ms,
                artifact_hash=None,
                payload=failure_payload,
            )
        except ToolProviderResponseError as exc:
            latency_ms = int((perf_counter() - started) * 1000)
            error = _with_detail(
                f"{type(exc).__name__}: provider response rejected after receipt",
                exc,
            )
            failure_payload = ToolResultPayload(
                raw_output={
                    **exc.spend_payload(),
                    "error": error,
                    "tool_id": spec.tool_id,
                }
            )
            _assert_blind_safe(request, failure_payload)
            result = ToolExecutionResult(
                request=request,
                provider_attempt_id=exc.provider_attempt_id,
                visibility=visibility,
                cache_key=cache_key,
                cached=False,
                succeeded=False,
                error=error,
                latency_ms=latency_ms,
                artifact_hash=None,
                payload=failure_payload,
            )
            if isinstance(exc, ToolCostCeilingError):
                exc.execution_result = result
                raise
            return result
        except PriceLeakageError as exc:
            if payload is None or payload.provider_attempt_id is None:
                raise
            # The provider already billed this result, so custody needs its trace
            # even though the run must still fail closed on the leak.
            raise PostReceiptPriceLeakageError(
                str(exc),
                execution_result=_leaked_result_trace(
                    request,
                    spec=spec,
                    payload=payload,
                    visibility=visibility,
                    cache_key=cache_key,
                    latency_ms=int((perf_counter() - started) * 1000),
                ),
            ) from exc
        except Exception as exc:
            latency_ms = int((perf_counter() - started) * 1000)
            error = f"{type(exc).__name__}: tool execution failed"
            if isinstance(exc, WebToolError):
                error = _with_detail(error, exc)
            logger.warning("Tool %s execution failed: %s", spec.tool_id, error)
            failure_payload = ToolResultPayload(
                raw_output={
                    "error": error,
                    "tool_id": spec.tool_id,
                }
            )
            _assert_blind_safe(request, failure_payload)
            return ToolExecutionResult(
                request=request,
                visibility=visibility,
                cache_key=cache_key,
                cached=False,
                succeeded=False,
                error=error,
                latency_ms=latency_ms,
                artifact_hash=None,
                payload=failure_payload,
            )
        latency_ms = int((perf_counter() - started) * 1000)
        entry = None
        if self._cache is not None and cache_ttl_seconds > 0:
            try:
                entry = self._cache.put(
                    key=cache_key,
                    namespace=spec.tool_id,
                    visibility=visibility,
                    payload=payload,
                    ttl_seconds=cache_ttl_seconds,
                )
            except Exception:
                error = "ToolCacheWriteError: tool result could not be durably cached"
                failure_payload = ToolResultPayload(
                    raw_output={
                        **_safe_firecrawl_spend(payload),
                        "error": error,
                        "tool_id": spec.tool_id,
                    }
                )
                _assert_blind_safe(request, failure_payload)
                return ToolExecutionResult(
                    request=request,
                    provider_attempt_id=payload.provider_attempt_id,
                    visibility=visibility,
                    cache_key=cache_key,
                    cached=False,
                    succeeded=False,
                    error=error,
                    latency_ms=latency_ms,
                    artifact_hash=None,
                    payload=failure_payload,
                )
        return ToolExecutionResult(
            request=request,
            provider_attempt_id=payload.provider_attempt_id,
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
    cache_ttl_seconds = spec.cache_ttl_for(freshness_required=request.freshness_required)
    identity: dict[str, JsonValue] = {
            "tool_id": spec.tool_id,
            "tool_version": spec.version,
            "cache_ttl_seconds": cache_ttl_seconds,
            "visibility": visibility.value,
            "phase": request.phase.value,
            "query": request.query,
            "parameters": request.parameters,
            "freshness_required": request.freshness_required,
    }
    if spec.tool_id == "web_fetch":
        url = request.parameters.get("url")
        if isinstance(url, str):
            identity = {
                "tool_id": spec.tool_id,
                "tool_version": spec.version,
                "cache_ttl_seconds": cache_ttl_seconds,
                "visibility": visibility.value,
                "phase": request.phase.value,
                "canonical_url": normalize_source_uri(url),
                "freshness_required": request.freshness_required,
            }
    digest = sha256_json(identity)
    return f"tool_{digest[:40]}"


_MAX_ERROR_DETAIL_CHARACTERS = 240


def _with_detail(summary: str, exc: Exception) -> str:
    """Append a tool's own redacted message, which never carries provider content.

    Web tool messages are fixed strings plus status codes and limits. The detail
    is still dropped if it would trip the price quarantine.
    """
    detail = " ".join(str(exc).split())[:_MAX_ERROR_DETAIL_CHARACTERS]
    if not detail:
        return summary
    try:
        assert_price_blind(detail)
    except PriceLeakageError:
        return summary
    return f"{summary}: {detail}"


def _assert_blind_safe(request: ToolRequest, payload: ToolResultPayload) -> None:
    if request.phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
        assert_price_blind(payload)


def _leaked_result_trace(
    request: ToolRequest,
    *,
    spec: ToolSpec,
    payload: ToolResultPayload,
    visibility: VisibilityPhase,
    cache_key: str,
    latency_ms: int,
) -> ToolExecutionResult:
    error = "PriceLeakageError: provider result rejected by blind quarantine"
    trace_payload = ToolResultPayload(
        raw_output={**_safe_firecrawl_spend(payload), "error": error, "tool_id": spec.tool_id}
    )
    _assert_blind_safe(request, trace_payload)
    return ToolExecutionResult(
        request=request,
        provider_attempt_id=payload.provider_attempt_id,
        visibility=visibility,
        cache_key=cache_key,
        cached=False,
        succeeded=False,
        error=error,
        latency_ms=latency_ms,
        artifact_hash=None,
        payload=trace_payload,
    )


def _safe_firecrawl_spend(payload: ToolResultPayload) -> dict[str, JsonValue]:
    raw = payload.raw_output
    operation = raw.get("operation")
    credits_used = raw.get("credits_used")
    estimated_credits = raw.get("estimated_credits")
    if (
        raw.get("provider") != "firecrawl"
        or not isinstance(operation, str)
        or operation not in {"search", "scrape"}
        or (
            credits_used is not None
            and (type(credits_used) is not int or credits_used < 0)
        )
        or type(estimated_credits) is not int
        or estimated_credits < 0
    ):
        return {}
    return {
        "provider": "firecrawl",
        "operation": operation,
        "credits_used": credits_used,
        "estimated_credits": estimated_credits,
        "credit_cost_kind": "reported" if credits_used is not None else "estimate",
    }
