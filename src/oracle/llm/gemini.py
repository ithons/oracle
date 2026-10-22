from __future__ import annotations

import asyncio
import json
import os
import random
import shutil
import subprocess
from asyncio import sleep, to_thread
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from time import monotonic
from typing import Any, Literal, TypeVar, cast

import httpx
from pydantic import BaseModel, ValidationError

from oracle.config import (
    GEMINI_MODEL,
    GEMINI_THINKING_LEVEL,
    VERTEX_LOCATION,
    LLMSettings,
)
from oracle.core.hashing import sha256_bytes, sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.llm.provider import LLMCallRecord
from oracle.observability.provider_receipts import (
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderErrorCode,
    ProviderFinishReason,
    ProviderObservedUsage,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderTerminalMetadata,
    provider_attempt_start_hash,
)
from oracle.persistence.provider_receipts import FatalProviderJournalError
from oracle.providers.runtime import ProviderAttemptJournal, require_provider_journal

T = TypeVar("T", bound=BaseModel)

_GCLOUD_TOKEN_SCOPES = (
    "https://www.googleapis.com/auth/cloud-platform,"
    "https://www.googleapis.com/auth/userinfo.email"
)
_GOOGLE_TOKENINFO_ENDPOINT = "https://www.googleapis.com/oauth2/v1/tokeninfo"
_VERTEX_BASE_URL = "https://aiplatform.googleapis.com/v1"
_CREDENTIAL_ROUTING_ENV_KEYS = (
    "ALL_PROXY",
    "CLOUDSDK_ACTIVE_CONFIG_NAME",
    "CLOUDSDK_AUTH_ACCESS_TOKEN_FILE",
    "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT",
    "CLOUDSDK_CONFIG",
    "CLOUDSDK_CORE_ACCOUNT",
    "CURL_CA_BUNDLE",
    "GOOGLE_APPLICATION_CREDENTIALS",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "REQUESTS_CA_BUNDLE",
    "SSL_CERT_FILE",
    "all_proxy",
    "https_proxy",
    "http_proxy",
    "no_proxy",
)

_MAX_RETRY_DELAY_SECONDS = 60.0
_RATE_LIMIT_MIN_DELAY_SECONDS = 2.0
_KNOWN_USAGE_COUNT_KEYS = frozenset(
    {
        "promptTokenCount",
        "candidatesTokenCount",
        "totalTokenCount",
        "thoughtsTokenCount",
        "cachedContentTokenCount",
        "toolUsePromptTokenCount",
    }
)

_STRIPPED_SCHEMA_KEYS = frozenset(
    {
        "$defs",
        "$schema",
        "default",
        "examples",
        "exclusiveMaximum",
        "exclusiveMinimum",
        "maximum",
        "minimum",
        "title",
    }
)


class GeminiClientError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        retry_count: int = 0,
        provider_request_count: int = 0,
        provider_error_code: ProviderErrorCode = ProviderErrorCode.INTERNAL,
        http_status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retry_count = retry_count
        self.provider_request_count = provider_request_count
        self.provider_error_code = provider_error_code
        self.http_status = http_status


@dataclass(slots=True)
class _RequestObservation:
    dispatched: int = 0
    responses: int = 0
    last_http_status: int | None = None


@dataclass(frozen=True, slots=True)
class _GeminiUsage:
    prompt: int
    thought: int
    output: int
    total: int
    cache: int
    tool: int


@dataclass(frozen=True, slots=True)
class _GeminiResponseFacts:
    finish_reason: ProviderFinishReason
    response_id_hash: str
    model_version: str
    usage: _GeminiUsage


class AccessTokenProvider:
    async def token(self) -> str:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class ADCCredentialBinding:
    gcloud_path: Path
    gcloud_content_hash: str
    adc_locator_kind: Literal["environment", "gcloud_well_known"]
    adc_path: Path = field(repr=False)
    adc_source_fingerprint: str
    routing_environment: tuple[tuple[str, str], ...] = field(repr=False)
    routing_environment_fingerprint: str
    principal_fingerprint: str
    initial_access_token: str = field(repr=False, compare=False)
    initial_cache_seconds: float = field(repr=False, compare=False)


def capture_adc_credential_binding(
    *,
    timeout_seconds: float = 30.0,
    tokeninfo_endpoint: str = _GOOGLE_TOKENINFO_ENDPOINT,
    tokeninfo_transport: httpx.BaseTransport | None = None,
) -> ADCCredentialBinding:
    gcloud_path = _resolve_gcloud_path()
    routing_environment = _capture_credential_routing_environment()
    adc_locator_kind, adc_path = _resolve_adc_path(
        gcloud_path,
        routing_environment=routing_environment,
        timeout_seconds=timeout_seconds,
    )
    gcloud_content_hash = _file_content_hash(gcloud_path, label="gcloud executable")
    adc_source_fingerprint = _adc_source_fingerprint(adc_path)
    routing_environment_fingerprint = sha256_json(dict(routing_environment))
    token = _load_gcloud_token(
        gcloud_path,
        adc_path=adc_path,
        routing_environment=routing_environment,
        timeout_seconds=timeout_seconds,
    )
    principal_fingerprint, cache_seconds = _token_identity(
        token,
        endpoint=tokeninfo_endpoint,
        transport=tokeninfo_transport,
        timeout_seconds=timeout_seconds,
    )
    return ADCCredentialBinding(
        gcloud_path=gcloud_path,
        gcloud_content_hash=gcloud_content_hash,
        adc_locator_kind=adc_locator_kind,
        adc_path=adc_path,
        adc_source_fingerprint=adc_source_fingerprint,
        routing_environment=routing_environment,
        routing_environment_fingerprint=routing_environment_fingerprint,
        principal_fingerprint=principal_fingerprint,
        initial_access_token=token,
        initial_cache_seconds=cache_seconds,
    )


class GCloudADCAccessTokenProvider(AccessTokenProvider):
    def __init__(
        self,
        *,
        binding: ADCCredentialBinding | None = None,
        timeout_seconds: float = 30.0,
        tokeninfo_endpoint: str = _GOOGLE_TOKENINFO_ENDPOINT,
        tokeninfo_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self._binding = binding or capture_adc_credential_binding(
            timeout_seconds=timeout_seconds,
            tokeninfo_endpoint=tokeninfo_endpoint,
            tokeninfo_transport=tokeninfo_transport,
        )
        self._timeout_seconds = timeout_seconds
        self._tokeninfo_endpoint = tokeninfo_endpoint
        self._tokeninfo_transport = tokeninfo_transport
        self._token: str | None = self._binding.initial_access_token
        self._expires_monotonic = monotonic() + self._binding.initial_cache_seconds

    async def token(self) -> str:
        now = monotonic()
        if self._token is not None and now < self._expires_monotonic:
            return self._token
        token, cache_seconds = await to_thread(self._load_bound_token)
        self._token = token
        self._expires_monotonic = monotonic() + cache_seconds
        return token

    def _load_bound_token(self) -> tuple[str, float]:
        binding = self._binding
        if _file_content_hash(binding.gcloud_path, label="gcloud executable") != (
            binding.gcloud_content_hash
        ):
            raise GeminiClientError(
                "gcloud changed after live provider authorization; run a fresh preflight"
            )
        if _adc_source_fingerprint(binding.adc_path) != binding.adc_source_fingerprint:
            raise GeminiClientError(
                "Application Default Credentials changed after live provider authorization; "
                "run a fresh preflight"
            )
        token = _load_gcloud_token(
            binding.gcloud_path,
            adc_path=binding.adc_path,
            routing_environment=binding.routing_environment,
            timeout_seconds=self._timeout_seconds,
        )
        principal_fingerprint, cache_seconds = _token_identity(
            token,
            endpoint=self._tokeninfo_endpoint,
            transport=self._tokeninfo_transport,
            timeout_seconds=self._timeout_seconds,
        )
        if principal_fingerprint != binding.principal_fingerprint:
            raise GeminiClientError(
                "Vertex credential principal changed after live provider authorization; "
                "run a fresh preflight"
            )
        if _adc_source_fingerprint(binding.adc_path) != binding.adc_source_fingerprint:
            raise GeminiClientError(
                "Application Default Credentials changed while loading an access token"
            )
        return token, cache_seconds


def _resolve_gcloud_path() -> Path:
    resolved = shutil.which("gcloud")
    if resolved is None:
        raise GeminiClientError(
            "gcloud was not found. Install the Google Cloud CLI and run "
            "gcloud auth application-default login."
        )
    try:
        path = Path(resolved).resolve(strict=True)
    except OSError as exc:
        raise GeminiClientError("the resolved gcloud executable is unavailable") from exc
    if not path.is_file():
        raise GeminiClientError("the resolved gcloud executable is not a file")
    return path


def _capture_credential_routing_environment() -> tuple[tuple[str, str], ...]:
    return tuple(
        (key, os.environ[key])
        for key in _CREDENTIAL_ROUTING_ENV_KEYS
        if key in os.environ
    )


def _resolve_adc_path(
    gcloud_path: Path,
    *,
    routing_environment: tuple[tuple[str, str], ...],
    timeout_seconds: float,
) -> tuple[Literal["environment", "gcloud_well_known"], Path]:
    routing = dict(routing_environment)
    configured = routing.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if configured:
        return "environment", _resolve_credential_file(Path(configured).expanduser())
    result = _run_gcloud_command(
        (
            str(gcloud_path),
            "info",
            "--format=value(config.paths.global_config_dir)",
        ),
        routing_environment=routing_environment,
        timeout_seconds=timeout_seconds,
        action="resolve the gcloud ADC directory",
    )
    config_dir = result.stdout.strip()
    if not config_dir:
        raise GeminiClientError("gcloud returned no Application Default Credentials directory")
    return (
        "gcloud_well_known",
        _resolve_credential_file(
            Path(config_dir).expanduser() / "application_default_credentials.json"
        ),
    )


def _resolve_credential_file(path: Path) -> Path:
    try:
        resolved = path.resolve(strict=True)
    except OSError as exc:
        raise GeminiClientError(
            "Application Default Credentials were not found. Run "
            "gcloud auth application-default login."
        ) from exc
    if not resolved.is_file():
        raise GeminiClientError("Application Default Credentials source is not a file")
    return resolved


def _file_content_hash(path: Path, *, label: str) -> str:
    try:
        return sha256_bytes(path.read_bytes())
    except OSError as exc:
        raise GeminiClientError(f"could not read {label} for integrity verification") from exc


def _adc_source_fingerprint(path: Path) -> str:
    try:
        resolved = path.resolve(strict=True)
        stat = resolved.stat()
    except OSError as exc:
        raise GeminiClientError(
            "Application Default Credentials source is unavailable"
        ) from exc
    if not resolved.is_file():
        raise GeminiClientError("Application Default Credentials source is not a file")
    return sha256_json(
        {
            "path": str(resolved),
            "device": stat.st_dev,
            "inode": stat.st_ino,
            "size": stat.st_size,
            "modified_ns": stat.st_mtime_ns,
        }
    )


def _load_gcloud_token(
    gcloud_path: Path,
    *,
    adc_path: Path,
    routing_environment: tuple[tuple[str, str], ...],
    timeout_seconds: float,
) -> str:
    result = _run_gcloud_command(
        (
            str(gcloud_path),
            "auth",
            "application-default",
            "print-access-token",
            f"--scopes={_GCLOUD_TOKEN_SCOPES}",
        ),
        routing_environment=routing_environment,
        adc_path=adc_path,
        timeout_seconds=timeout_seconds,
        action="load a Vertex ADC access token",
    )
    token = result.stdout.strip()
    if not token:
        raise GeminiClientError("gcloud returned an empty Vertex ADC access token")
    return token


def _run_gcloud_command(
    command: tuple[str, ...],
    *,
    routing_environment: tuple[tuple[str, str], ...],
    timeout_seconds: float,
    action: str,
    adc_path: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    captured = dict(routing_environment)
    for key in _CREDENTIAL_ROUTING_ENV_KEYS:
        if key in captured:
            environment[key] = captured[key]
        else:
            environment.pop(key, None)
    if adc_path is not None:
        environment["GOOGLE_APPLICATION_CREDENTIALS"] = str(adc_path)
    try:
        return subprocess.run(
            command,
            capture_output=True,
            check=True,
            text=True,
            timeout=timeout_seconds,
            env=environment,
        )
    except FileNotFoundError as exc:
        raise GeminiClientError("the captured gcloud executable is unavailable") from exc
    except subprocess.CalledProcessError as exc:
        raise GeminiClientError(
            f"failed to {action}. Run gcloud auth application-default login."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise GeminiClientError(f"timed out while trying to {action}") from exc


def _token_identity(
    token: str,
    *,
    endpoint: str,
    transport: httpx.BaseTransport | None,
    timeout_seconds: float,
) -> tuple[str, float]:
    try:
        with httpx.Client(
            timeout=timeout_seconds,
            transport=transport,
            trust_env=False,
        ) as client:
            response = client.post(endpoint, data={"access_token": token})
            response.raise_for_status()
    except httpx.HTTPError as exc:
        raise GeminiClientError("could not verify the Vertex ADC principal") from exc
    try:
        payload = response.json()
    except json.JSONDecodeError as exc:
        raise GeminiClientError("Vertex ADC token identity response was not JSON") from exc
    if not isinstance(payload, dict):
        raise GeminiClientError("Vertex ADC token identity response was not an object")

    identity: dict[str, JsonValue] = {}
    for key in ("email", "user_id", "sub", "azp", "aud", "issued_to", "audience"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            identity[key] = value.strip()
    scope = payload.get("scope")
    if isinstance(scope, str) and scope.strip():
        identity["scopes"] = cast(JsonValue, sorted(set(scope.split())))
    if not any(key in identity for key in ("email", "user_id", "sub")):
        raise GeminiClientError(
            "Vertex ADC token identity did not expose a stable principal"
        )
    expires_in = _positive_number(payload.get("expires_in"))
    if expires_in is None or expires_in <= 60:
        raise GeminiClientError("Vertex ADC access token expires too soon for provider work")
    return sha256_json(identity), min(3000.0, expires_in - 60.0)


def _positive_number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int | float):
        return float(value) if value > 0 else None
    if isinstance(value, str):
        try:
            parsed = float(value)
        except ValueError:
            return None
        return parsed if parsed > 0 else None
    return None


class StaticAccessTokenProvider(AccessTokenProvider):
    def __init__(self, token: str) -> None:
        self._token = token

    async def token(self) -> str:
        return self._token


class VertexGeminiStructuredClient:
    def __init__(
        self,
        *,
        project: str,
        location: str = VERTEX_LOCATION,
        quota_project: str | None = None,
        base_url: str | None = None,
        timeout_seconds: float = 120.0,
        max_retries: int = 2,
        retry_base_delay_seconds: float = 0.5,
        max_input_bytes: int = 200_000,
        max_output_tokens: int = 32_768,
        token_provider: AccessTokenProvider | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        provider_journal: ProviderAttemptJournal | None = None,
        jitter: Callable[[], float] = random.random,
    ) -> None:
        if not project.strip():
            raise GeminiClientError(
                "missing Vertex project. Set llm.vertex_project or GOOGLE_VERTEX_PROJECT."
            )
        self._project = project.strip()
        try:
            self._location = _validated_vertex_location(location)
        except ValueError as exc:
            raise GeminiClientError(str(exc)) from exc
        self._quota_project = _optional_str(quota_project)
        self._base_url = _validated_vertex_base_url(base_url)
        self._timeout = httpx.Timeout(timeout_seconds)
        self._max_retries = max(0, max_retries)
        self._retry_base_delay_seconds = max(0.0, retry_base_delay_seconds)
        self._jitter = jitter
        if not 1 <= max_input_bytes <= 200_000:
            raise GeminiClientError("Gemini input byte limit must be between 1 and 200000")
        if not 1 <= max_output_tokens <= 65_536:
            raise GeminiClientError("Gemini output token limit must be between 1 and 65536")
        self._max_input_bytes = max_input_bytes
        self._max_output_tokens = max_output_tokens
        self._token_provider = token_provider or GCloudADCAccessTokenProvider()
        self._transport = transport
        self._provider_journal = provider_journal
        # MockTransport cannot reach Vertex and keeps protocol unit tests isolated.
        self._allow_unjournaled_mock_transport = isinstance(
            transport,
            httpx.MockTransport,
        )
        self._llm_call_records: list[LLMCallRecord] = []

    @property
    def llm_call_records(self) -> tuple[LLMCallRecord, ...]:
        return tuple(self._llm_call_records)

    @classmethod
    def from_settings(
        cls,
        settings: LLMSettings,
        *,
        token_provider: AccessTokenProvider | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        provider_journal: ProviderAttemptJournal | None = None,
    ) -> VertexGeminiStructuredClient:
        project = vertex_project_from_settings(settings)
        if project is None:
            raise GeminiClientError(
                f"missing Vertex project. Set llm.vertex_project or {settings.vertex_project_env}."
            )
        return cls(
            project=project,
            location=vertex_location_from_settings(settings),
            quota_project=vertex_quota_project_from_settings(settings),
            timeout_seconds=settings.timeout_seconds,
            max_retries=settings.max_retries,
            retry_base_delay_seconds=settings.retry_base_delay_seconds,
            max_input_bytes=settings.max_input_bytes,
            max_output_tokens=settings.max_output_tokens,
            token_provider=token_provider,
            transport=transport,
            provider_journal=provider_journal,
        )

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        started_monotonic = monotonic()
        payload = self._build_payload(messages=messages, response_model=response_model)
        call_metadata = dict(metadata)
        call_metadata["provider_thinking_level"] = GEMINI_THINKING_LEVEL
        input_hash = sha256_json(
            {
                "prompt_name": prompt_name,
                "prompt_version": prompt_version,
                "metadata": call_metadata,
                "request": payload,
            }
        )
        url = (
            f"{self._base_url}/projects/{self._project}/locations/{self._location}"
            f"/publishers/google/models/{GEMINI_MODEL}:generateContent"
        )
        output_hash: str | None = None
        token_input: int | None = None
        token_output: int | None = None
        retry_count = 0
        provider_request_count = 0
        attempt_start: ProviderAttemptStart | None = None
        provider_facts: _GeminiResponseFacts | None = None
        observation = _RequestObservation()
        try:
            if self._provider_journal is not None:
                authority = self._provider_journal.reserve_vertex(
                    logical_request_hash=input_hash,
                )
                attempt_start = authority.start
            elif not self._allow_unjournaled_mock_transport:
                require_provider_journal(None)
            token = await self._token_provider.token()
            headers = {"Authorization": f"Bearer {token}"}
            if self._quota_project is not None:
                headers["X-Goog-User-Project"] = self._quota_project
            response, retry_count = await self._post_with_retries(
                url=url,
                headers=headers,
                payload=payload,
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                observation=observation,
            )
            provider_request_count = observation.dispatched

            try:
                response_payload = response.json()
            except json.JSONDecodeError as exc:
                raise GeminiClientError(
                    "Vertex Gemini response was not valid JSON",
                    retry_count=retry_count,
                    provider_request_count=provider_request_count,
                    provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
                    http_status=response.status_code,
                ) from exc
            output_hash = sha256_json(response_payload)
            token_input, token_output = _usage_counts(response_payload)
            if attempt_start is not None:
                provider_facts = _gemini_response_facts(response_payload)
                if provider_facts.model_version != GEMINI_MODEL:
                    raise _invalid_response(
                        "Vertex Gemini served a model other than "
                        f"{GEMINI_MODEL}"
                    )
                if provider_facts.finish_reason is not ProviderFinishReason.STOP:
                    raise GeminiClientError(
                        "Vertex Gemini response did not finish normally",
                        retry_count=retry_count,
                        provider_request_count=provider_request_count,
                        provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
                        http_status=response.status_code,
                    )
            text = _extract_text(response_payload)
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                raise GeminiClientError(
                    f"Vertex Gemini returned invalid JSON for {prompt_name}@{prompt_version}",
                    retry_count=retry_count,
                    provider_request_count=provider_request_count,
                    provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
                    http_status=response.status_code,
                ) from exc
            try:
                result = response_model.model_validate(parsed)
            except ValidationError as exc:
                raise GeminiClientError(
                    f"Vertex Gemini JSON did not match {response_model.__name__} for "
                    f"{prompt_name}@{prompt_version}: {_validation_error_summary(exc)}",
                    retry_count=retry_count,
                    provider_request_count=provider_request_count,
                    provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
                    http_status=response.status_code,
                ) from exc
            if attempt_start is not None:
                require_provider_journal(self._provider_journal).append_terminal(
                    _vertex_terminal_receipt(
                        attempt_start,
                        terminal_status=ProviderTerminalStatus.SUCCEEDED,
                        observation=observation,
                        response_facts=provider_facts,
                    )
                )
        except asyncio.CancelledError as exc:
            retry_count = max(0, observation.dispatched - 1)
            provider_request_count = observation.dispatched
            self._record_call(
                provider_attempt_id=_attempt_id(attempt_start),
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                input_hash=input_hash,
                output_hash=output_hash,
                latency_ms=_elapsed_ms(started_monotonic),
                token_input=token_input,
                token_output=token_output,
                retry_count=retry_count,
                provider_request_count=provider_request_count,
                status="failed",
                error_type=type(exc).__name__,
                error_message="Vertex Gemini request was cancelled",
                metadata=call_metadata,
            )
            if attempt_start is not None:
                require_provider_journal(self._provider_journal).append_terminal(
                    _vertex_terminal_receipt(
                        attempt_start,
                        terminal_status=ProviderTerminalStatus.CANCELLED,
                        observation=observation,
                    )
                )
            raise
        except FatalProviderJournalError as exc:
            self._record_call(
                provider_attempt_id=_attempt_id(attempt_start),
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                input_hash=input_hash,
                output_hash=output_hash,
                latency_ms=_elapsed_ms(started_monotonic),
                token_input=token_input,
                token_output=token_output,
                retry_count=max(0, observation.dispatched - 1),
                provider_request_count=observation.dispatched,
                status="failed",
                error_type=type(exc).__name__,
                error_message="provider journal rejected Gemini execution",
                metadata=call_metadata,
            )
            raise
        except Exception as exc:
            retry_count = max(retry_count, getattr(exc, "retry_count", 0))
            provider_request_count = max(
                provider_request_count,
                observation.dispatched,
                getattr(exc, "provider_request_count", 0),
            )
            self._record_call(
                provider_attempt_id=_attempt_id(attempt_start),
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                input_hash=input_hash,
                output_hash=output_hash,
                latency_ms=_elapsed_ms(started_monotonic),
                token_input=token_input,
                token_output=token_output,
                retry_count=retry_count,
                provider_request_count=provider_request_count,
                status="failed",
                error_type=type(exc).__name__,
                error_message=str(exc),
                metadata=call_metadata,
            )
            if attempt_start is not None:
                require_provider_journal(self._provider_journal).append_terminal(
                    _vertex_terminal_receipt(
                        attempt_start,
                        terminal_status=ProviderTerminalStatus.ERROR,
                        observation=observation,
                        response_facts=provider_facts,
                        error_code=_provider_error_code(exc),
                        http_status=_provider_http_status(exc),
                    )
                )
            raise
        self._record_call(
            provider_attempt_id=_attempt_id(attempt_start),
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            input_hash=input_hash,
            output_hash=output_hash,
            latency_ms=_elapsed_ms(started_monotonic),
            token_input=token_input,
            token_output=token_output,
            retry_count=retry_count,
            provider_request_count=provider_request_count,
            status="completed",
            metadata=call_metadata,
        )
        return result

    def _record_call(
        self,
        *,
        provider_attempt_id: str | None,
        prompt_name: str,
        prompt_version: str,
        input_hash: str,
        output_hash: str | None,
        latency_ms: int,
        token_input: int | None,
        token_output: int | None,
        retry_count: int,
        provider_request_count: int,
        status: Literal["completed", "failed"],
        metadata: Mapping[str, JsonValue],
        error_type: str | None = None,
        error_message: str | None = None,
    ) -> None:
        self._llm_call_records.append(
            LLMCallRecord(
                sequence=len(self._llm_call_records) + 1,
                provider_attempt_id=provider_attempt_id,
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                provider="vertex-gemini",
                model=GEMINI_MODEL,
                input_hash=input_hash,
                output_hash=output_hash,
                latency_ms=latency_ms,
                token_input=token_input,
                token_output=token_output,
                retry_count=retry_count,
                provider_request_count=provider_request_count,
                status=status,
                error_type=error_type,
                error_message=error_message,
                metadata=dict(metadata),
            )
        )

    def _build_payload(
        self,
        *,
        messages: tuple[str, ...],
        response_model: type[BaseModel],
    ) -> JsonValue:
        prompt = "\n\n".join(messages)
        prompt_bytes = len(prompt.encode("utf-8"))
        if prompt_bytes > self._max_input_bytes:
            raise GeminiClientError(
                "Gemini input exceeds the authorized byte ceiling: "
                f"{prompt_bytes} > {self._max_input_bytes}"
            )
        return {
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": prompt}],
                },
            ],
            "generationConfig": {
                "thinkingConfig": {"thinkingLevel": GEMINI_THINKING_LEVEL.upper()},
                "maxOutputTokens": self._max_output_tokens,
                "responseMimeType": "application/json",
                "responseSchema": _sanitize_schema(response_model.model_json_schema()),
            },
        }

    async def _post_with_retries(
        self,
        *,
        url: str,
        headers: dict[str, str],
        payload: JsonValue,
        prompt_name: str,
        prompt_version: str,
        observation: _RequestObservation,
    ) -> tuple[httpx.Response, int]:
        attempts = self._max_retries + 1
        async with httpx.AsyncClient(
            timeout=self._timeout,
            transport=self._transport,
            trust_env=False,
        ) as client:
            for attempt_index in range(attempts):
                try:
                    observation.dispatched += 1
                    response = await client.post(url, headers=headers, json=payload)
                    observation.responses += 1
                    observation.last_http_status = response.status_code
                    response.raise_for_status()
                    return response, attempt_index
                except httpx.HTTPStatusError as exc:
                    exhausted = attempt_index >= attempts - 1
                    if not _retryable_status(exc.response.status_code) or exhausted:
                        raise GeminiClientError(
                            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
                            f"HTTP {exc.response.status_code}",
                            retry_count=attempt_index,
                            provider_request_count=attempt_index + 1,
                            provider_error_code=_http_provider_error_code(
                                exc.response.status_code
                            ),
                            http_status=exc.response.status_code,
                        ) from exc
                    await self._retry_delay(attempt_index, exc.response)
                except httpx.HTTPError as exc:
                    if not _retryable_http_error(exc) or attempt_index >= attempts - 1:
                        raise GeminiClientError(
                            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
                            f"{_http_exception_detail(exc)}",
                            retry_count=attempt_index,
                            provider_request_count=attempt_index + 1,
                            provider_error_code=ProviderErrorCode.TRANSPORT,
                        ) from exc
                    await self._retry_delay(attempt_index, None)
        raise GeminiClientError(
            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
            "retry loop exited unexpectedly",
            retry_count=self._max_retries,
            provider_request_count=self._max_retries + 1,
        )

    async def _retry_delay(self, attempt_index: int, response: httpx.Response | None) -> None:
        # A zero base delay disables waiting entirely; retries never add attempts,
        # so dispatch counts stay within the journaled request limit.
        if self._retry_base_delay_seconds <= 0:
            return
        await sleep(self._retry_delay_seconds(attempt_index, response))

    def _retry_delay_seconds(self, attempt_index: int, response: httpx.Response | None) -> float:
        base = self._retry_base_delay_seconds
        if response is not None and response.status_code == 429:
            base = max(base, _RATE_LIMIT_MIN_DELAY_SECONDS)
        backoff = base * float(2**attempt_index)
        jittered = backoff * (0.5 + 0.5 * min(1.0, max(0.0, self._jitter())))
        hinted = _server_retry_delay_seconds(response) if response is not None else None
        return min(_MAX_RETRY_DELAY_SECONDS, max(jittered, hinted or 0.0))


def vertex_project_from_settings(settings: LLMSettings) -> str | None:
    configured_project = _optional_str(settings.vertex_project)
    if configured_project is not None:
        return configured_project
    return _first_env_value(
        settings.vertex_project_env,
        "GOOGLE_VERTEX_PROJECT",
        "GOOGLE_CLOUD_PROJECT",
    )


def vertex_location_from_settings(settings: LLMSettings) -> str:
    seen: set[str] = set()
    for env_name in (settings.vertex_location_env, "GOOGLE_VERTEX_LOCATION"):
        normalized = env_name.strip()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        if normalized in os.environ:
            _validated_vertex_location(os.environ[normalized])
    return _validated_vertex_location(settings.vertex_location)


def vertex_quota_project_from_settings(settings: LLMSettings) -> str | None:
    configured_project = _optional_str(settings.vertex_quota_project)
    if configured_project is not None:
        return configured_project
    return _first_env_value(
        settings.vertex_quota_project_env,
        "GOOGLE_VERTEX_QUOTA_PROJECT",
        "GOOGLE_CLOUD_QUOTA_PROJECT",
    )


def _validated_vertex_location(value: str) -> str:
    if value != VERTEX_LOCATION:
        raise ValueError(
            f"{GEMINI_MODEL} requires Vertex location {VERTEX_LOCATION!r}"
        )
    return VERTEX_LOCATION


def _validated_vertex_base_url(value: str | None) -> str:
    if value is None:
        return _VERTEX_BASE_URL
    endpoint = value.strip().rstrip("/")
    if endpoint != _VERTEX_BASE_URL:
        raise GeminiClientError(
            "Vertex base URL must be the canonical global Google Vertex endpoint"
        )
    return endpoint


def _extract_text(payload: JsonValue) -> str:
    if not isinstance(payload, dict):
        raise GeminiClientError("Gemini response was not a JSON object")
    output_text = payload.get("output_text")
    if isinstance(output_text, str):
        return output_text

    steps = payload.get("steps")
    if isinstance(steps, list):
        step_texts = _texts_from_interaction_steps(steps)
        if step_texts:
            return "".join(step_texts)

    candidates = payload.get("candidates")
    if candidates is None:
        return json.dumps(payload)
    if not isinstance(candidates, list) or not candidates:
        raise GeminiClientError("Gemini response candidates were empty")
    first_candidate = candidates[0]
    if not isinstance(first_candidate, dict):
        raise GeminiClientError("Gemini candidate was not a JSON object")
    content = first_candidate.get("content")
    if not isinstance(content, dict):
        raise GeminiClientError("Gemini candidate did not contain content")
    parts = content.get("parts")
    if not isinstance(parts, list) or not parts:
        raise GeminiClientError("Gemini candidate content did not contain parts")

    part_texts: list[str] = []
    for part in parts:
        if not isinstance(part, dict):
            continue
        text = part.get("text")
        if isinstance(text, str):
            part_texts.append(text)
    if not part_texts:
        raise GeminiClientError("Gemini response did not contain text")
    return "".join(part_texts)


def _usage_counts(payload: JsonValue) -> tuple[int | None, int | None]:
    if not isinstance(payload, dict):
        return None, None
    usage = payload.get("usageMetadata")
    if not isinstance(usage, dict):
        return None, None
    return (
        _non_negative_int(usage.get("promptTokenCount")),
        _non_negative_int(usage.get("candidatesTokenCount")),
    )


def _gemini_response_facts(payload: JsonValue) -> _GeminiResponseFacts:
    if not isinstance(payload, dict):
        raise _invalid_response("Vertex Gemini response was not an object")
    response_id = _required_provider_text(payload.get("responseId"), "responseId")
    model_version = _required_provider_text(
        payload.get("modelVersion"),
        "modelVersion",
    )
    if len(model_version) > 128 or any(
        character
        not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:/-"
        for character in model_version
    ):
        raise _invalid_response("Vertex Gemini modelVersion was invalid")
    candidates = payload.get("candidates")
    if not isinstance(candidates, list) or not candidates:
        raise _invalid_response("Vertex Gemini response had no candidate")
    candidate = candidates[0]
    if not isinstance(candidate, dict):
        raise _invalid_response("Vertex Gemini candidate was not an object")
    raw_finish_reason = _required_provider_text(
        candidate.get("finishReason"),
        "finishReason",
    )
    usage_payload = payload.get("usageMetadata")
    if not isinstance(usage_payload, dict):
        raise _invalid_response("Vertex Gemini response had no usageMetadata")
    prompt = _required_usage_count(usage_payload, "promptTokenCount")
    output = _required_usage_count(usage_payload, "candidatesTokenCount")
    total = _required_usage_count(usage_payload, "totalTokenCount")
    thought = _optional_usage_count(usage_payload, "thoughtsTokenCount")
    cache = _optional_usage_count(usage_payload, "cachedContentTokenCount")
    tool = _optional_usage_count(usage_payload, "toolUsePromptTokenCount")
    unclassified = _unclassified_usage_count(usage_payload)
    if total != prompt + thought + output + tool + unclassified:
        raise _invalid_response(
            "Vertex Gemini totalTokenCount did not match its billable components"
        )
    # A newly reported top-level component is billed somewhere; charging it at the
    # output rate through the thought bucket keeps cost conservative and totals exact.
    thought += unclassified
    return _GeminiResponseFacts(
        finish_reason=_provider_finish_reason(raw_finish_reason),
        response_id_hash=sha256_json({"provider_response_id": response_id}),
        model_version=model_version,
        usage=_GeminiUsage(
            prompt=prompt,
            thought=thought,
            output=output,
            total=total,
            cache=cache,
            tool=tool,
        ),
    )


def _vertex_terminal_receipt(
    start: ProviderAttemptStart,
    *,
    terminal_status: ProviderTerminalStatus,
    observation: _RequestObservation,
    response_facts: _GeminiResponseFacts | None = None,
    error_code: ProviderErrorCode | None = None,
    http_status: int | None = None,
) -> ProviderAttemptReceipt:
    if terminal_status is ProviderTerminalStatus.SUCCEEDED and response_facts is None:
        raise ValueError("successful Gemini receipt requires response facts")
    # Vertex bills only HTTP 200 responses, and only the final dispatch can be a 200
    # once every earlier dispatch returned an error status. A dispatch without a
    # response (transport failure) may have been billed, so usage stays incomplete.
    exact_usage = (
        response_facts is not None and observation.responses == observation.dispatched
    )
    prompt_tokens: int | None = None
    thought_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cache_tokens: int | None = None
    tool_tokens: int | None = None
    if response_facts is not None:
        prompt_tokens = response_facts.usage.prompt
        thought_tokens = response_facts.usage.thought
        output_tokens = response_facts.usage.output
        total_tokens = response_facts.usage.total
        cache_tokens = response_facts.usage.cache
        tool_tokens = response_facts.usage.tool
    usage = ProviderObservedUsage(
        request_count_min=observation.responses,
        request_count_max=observation.dispatched,
        gemini_prompt_tokens=prompt_tokens,
        gemini_thought_tokens=thought_tokens,
        gemini_output_tokens=output_tokens,
        gemini_total_tokens=total_tokens,
        gemini_cache_tokens=cache_tokens,
        gemini_tool_tokens=tool_tokens,
    )
    timestamp = utc_now()
    return ProviderAttemptReceipt(
        attempt_id=start.identity.attempt_id,
        start_hash=provider_attempt_start_hash(start),
        authorization_scope_hash=start.authorization.scope_hash,
        terminal_status=terminal_status,
        usage_status=(
            ProviderUsageStatus.EXACT
            if exact_usage
            else ProviderUsageStatus.INCOMPLETE
        ),
        observed_usage=usage,
        finished_at=timestamp,
        recorded_at=timestamp,
        terminal_error_code=(
            error_code
            if terminal_status is ProviderTerminalStatus.ERROR
            else None
        ),
        metadata=RedactedProviderTerminalMetadata(
            http_status=http_status or observation.last_http_status,
            retry_count=max(0, observation.dispatched - 1),
            finish_reason=(
                response_facts.finish_reason if response_facts is not None else None
            ),
            provider_response_id_hash=(
                response_facts.response_id_hash if response_facts is not None else None
            ),
            provider_model_version=(
                response_facts.model_version if response_facts is not None else None
            ),
        ),
    )


def _required_provider_text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _invalid_response(f"Vertex Gemini {field_name} was missing")
    return value.strip()


def _required_usage_count(payload: dict[str, JsonValue], key: str) -> int:
    value = _non_negative_int(payload.get(key))
    if value is None:
        raise _invalid_response(f"Vertex Gemini {key} was missing or invalid")
    return value


def _optional_usage_count(payload: dict[str, JsonValue], key: str) -> int:
    if key not in payload:
        return 0
    value = _non_negative_int(payload.get(key))
    if value is None:
        raise _invalid_response(f"Vertex Gemini {key} was invalid")
    return value


def _unclassified_usage_count(payload: dict[str, JsonValue]) -> int:
    extra = 0
    for key, value in payload.items():
        if key in _KNOWN_USAGE_COUNT_KEYS or not key.endswith("TokenCount"):
            continue
        count = _non_negative_int(value)
        if count is None:
            raise _invalid_response(f"Vertex Gemini {key} was invalid")
        extra += count
    return extra


def _provider_finish_reason(value: str) -> ProviderFinishReason:
    mapping = {
        "STOP": ProviderFinishReason.STOP,
        "MAX_TOKENS": ProviderFinishReason.MAX_TOKENS,
        "SAFETY": ProviderFinishReason.SAFETY,
        "RECITATION": ProviderFinishReason.RECITATION,
        "BLOCKLIST": ProviderFinishReason.BLOCKLIST,
        "PROHIBITED_CONTENT": ProviderFinishReason.PROHIBITED_CONTENT,
        "SPII": ProviderFinishReason.SENSITIVE_INFORMATION,
        "MALFORMED_FUNCTION_CALL": ProviderFinishReason.MALFORMED_FUNCTION_CALL,
    }
    return mapping.get(value.upper(), ProviderFinishReason.OTHER)


def _invalid_response(message: str) -> GeminiClientError:
    return GeminiClientError(
        message,
        provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
    )


def _attempt_id(start: ProviderAttemptStart | None) -> str | None:
    return start.identity.attempt_id if start is not None else None


def _provider_error_code(error: Exception) -> ProviderErrorCode:
    if isinstance(error, GeminiClientError):
        return error.provider_error_code
    return ProviderErrorCode.INTERNAL


def _provider_http_status(error: Exception) -> int | None:
    return error.http_status if isinstance(error, GeminiClientError) else None


def _http_provider_error_code(status_code: int) -> ProviderErrorCode:
    if status_code == 401:
        return ProviderErrorCode.AUTHENTICATION
    if status_code == 403:
        return ProviderErrorCode.AUTHORIZATION
    if status_code == 429:
        return ProviderErrorCode.RATE_LIMIT
    return ProviderErrorCode.HTTP


def _non_negative_int(value: JsonValue) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _elapsed_ms(started_monotonic: float) -> int:
    return max(0, round((monotonic() - started_monotonic) * 1000))


def _server_retry_delay_seconds(response: httpx.Response) -> float | None:
    header = _retry_after_header_seconds(response.headers.get("Retry-After"))
    return header if header is not None else _retry_info_seconds(response)


def _retry_after_header_seconds(value: str | None) -> float | None:
    if value is None or not value.strip():
        return None
    text = value.strip()
    if text.isdigit():
        return float(text)
    try:
        moment = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        return None
    return max(0.0, (moment - datetime.now(UTC)).total_seconds())


def _retry_info_seconds(response: httpx.Response) -> float | None:
    try:
        payload = response.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    error = payload.get("error") if isinstance(payload, dict) else None
    details = error.get("details") if isinstance(error, dict) else None
    if not isinstance(details, list):
        return None
    for detail in details:
        if not isinstance(detail, dict):
            continue
        if not str(detail.get("@type", "")).endswith("google.rpc.RetryInfo"):
            continue
        delay = detail.get("retryDelay")
        if isinstance(delay, str) and delay.endswith("s"):
            try:
                return max(0.0, float(delay[:-1]))
            except ValueError:
                return None
    return None


def _retryable_status(status_code: int) -> bool:
    return status_code in {408, 409, 429, 500, 502, 503, 504}


def _retryable_http_error(error: httpx.HTTPError) -> bool:
    return isinstance(error, httpx.TimeoutException | httpx.TransportError)


def _http_exception_detail(error: httpx.HTTPError) -> str:
    message = str(error).strip()
    if message:
        return f"{type(error).__name__}: {message}"
    return type(error).__name__


def _validation_error_summary(error: ValidationError) -> str:
    return "; ".join(
        f"{'.'.join(str(part) for part in issue['loc']) or '<root>'}: {issue['msg']}"
        for issue in error.errors()[:5]
    )


def _texts_from_interaction_steps(steps: list[JsonValue]) -> list[str]:
    texts: list[str] = []
    for step in steps:
        if not isinstance(step, dict) or step.get("type") != "model_output":
            continue
        content = step.get("content")
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict):
                continue
            text = block.get("text")
            if isinstance(text, str):
                texts.append(text)
    return texts


def _sanitize_schema(schema: Mapping[str, Any]) -> JsonValue:
    schema_payload = dict(schema)
    defs = schema_payload.get("$defs")
    if not isinstance(defs, dict):
        defs = {}
    return _strip_schema_metadata(_inline_schema_refs(schema_payload, defs))


def _inline_schema_refs(value: object, defs: Mapping[str, object]) -> JsonValue:
    if isinstance(value, dict):
        ref = value.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            ref_name = ref.removeprefix("#/$defs/")
            target = defs.get(ref_name)
            if isinstance(target, dict):
                merged = dict(target)
                for key, child in value.items():
                    if key != "$ref":
                        merged[key] = child
                return _inline_schema_refs(merged, defs)
        return {str(key): _inline_schema_refs(child, defs) for key, child in value.items()}
    if isinstance(value, list):
        return [_inline_schema_refs(child, defs) for child in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return str(value)


def _strip_schema_metadata(value: JsonValue) -> JsonValue:
    if isinstance(value, dict):
        return {
            key: _strip_schema_metadata(child)
            for key, child in value.items()
            if key not in _STRIPPED_SCHEMA_KEYS
        }
    if isinstance(value, list):
        return [_strip_schema_metadata(child) for child in value]
    return value


def _optional_str(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _first_env_value(*env_names: str) -> str | None:
    seen: set[str] = set()
    for env_name in env_names:
        normalized = env_name.strip()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        value = _optional_str(os.getenv(normalized))
        if value is not None:
            return value
    return None
