from __future__ import annotations

import json
import os
import subprocess
from asyncio import sleep, to_thread
from collections.abc import Mapping
from time import monotonic
from typing import Any, Literal, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, LLMSettings
from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.llm.provider import LLMCallRecord

T = TypeVar("T", bound=BaseModel)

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
    def __init__(self, message: str, *, retry_count: int = 0) -> None:
        super().__init__(message)
        self.retry_count = retry_count


class AccessTokenProvider:
    async def token(self) -> str:
        raise NotImplementedError


class GCloudADCAccessTokenProvider(AccessTokenProvider):
    def __init__(
        self,
        *,
        command: tuple[str, ...] = (
            "gcloud",
            "auth",
            "application-default",
            "print-access-token",
            "--scopes=https://www.googleapis.com/auth/cloud-platform",
        ),
        timeout_seconds: float = 30.0,
        cache_seconds: float = 3000.0,
    ) -> None:
        self._command = command
        self._timeout_seconds = timeout_seconds
        self._cache_seconds = cache_seconds
        self._token: str | None = None
        self._expires_monotonic = 0.0

    async def token(self) -> str:
        now = monotonic()
        if self._token is not None and now < self._expires_monotonic:
            return self._token
        token = await to_thread(self._load_token)
        self._token = token
        self._expires_monotonic = monotonic() + self._cache_seconds
        return token

    def _load_token(self) -> str:
        try:
            result = subprocess.run(
                self._command,
                capture_output=True,
                check=True,
                text=True,
                timeout=self._timeout_seconds,
            )
        except FileNotFoundError as exc:
            raise GeminiClientError(
                "gcloud was not found. Install the Google Cloud CLI and run "
                "gcloud auth application-default login."
            ) from exc
        except subprocess.CalledProcessError as exc:
            message = exc.stderr.strip() or exc.stdout.strip() or str(exc)
            raise GeminiClientError(
                "failed to load Vertex ADC access token with gcloud: "
                f"{message}. Run gcloud auth application-default login."
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise GeminiClientError(
                "timed out loading Vertex ADC access token with gcloud"
            ) from exc
        token = result.stdout.strip()
        if not token:
            raise GeminiClientError("gcloud returned an empty Vertex ADC access token")
        return token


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
        location: str = "us-central1",
        quota_project: str | None = None,
        base_url: str | None = None,
        timeout_seconds: float = 120.0,
        max_retries: int = 2,
        retry_base_delay_seconds: float = 0.5,
        token_provider: AccessTokenProvider | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not project.strip():
            raise GeminiClientError(
                "missing Vertex project. Set llm.vertex_project or GOOGLE_VERTEX_PROJECT."
            )
        if not location.strip():
            raise GeminiClientError("missing Vertex location")
        self._project = project.strip()
        self._location = location.strip()
        self._quota_project = _optional_str(quota_project)
        self._base_url = (
            base_url.rstrip("/")
            if base_url
            else _default_vertex_base_url(self._location)
        )
        self._timeout = httpx.Timeout(timeout_seconds)
        self._max_retries = max(0, max_retries)
        self._retry_base_delay_seconds = max(0.0, retry_base_delay_seconds)
        self._token_provider = token_provider or GCloudADCAccessTokenProvider()
        self._transport = transport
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
            base_url=settings.vertex_base_url,
            timeout_seconds=settings.timeout_seconds,
            max_retries=settings.max_retries,
            retry_base_delay_seconds=settings.retry_base_delay_seconds,
            token_provider=token_provider,
            transport=transport,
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
        try:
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
            )

            try:
                response_payload = response.json()
            except json.JSONDecodeError as exc:
                raise GeminiClientError("Vertex Gemini response was not valid JSON") from exc
            output_hash = sha256_json(response_payload)
            token_input, token_output = _usage_counts(response_payload)
            text = _extract_text(response_payload)
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError as exc:
                raise GeminiClientError(
                    f"Vertex Gemini returned invalid JSON for {prompt_name}@{prompt_version}"
                ) from exc
            try:
                result = response_model.model_validate(parsed)
            except ValidationError as exc:
                raise GeminiClientError(
                    f"Vertex Gemini JSON did not match {response_model.__name__} for "
                    f"{prompt_name}@{prompt_version}: {_validation_error_summary(exc)}"
                ) from exc
        except Exception as exc:
            retry_count = max(retry_count, getattr(exc, "retry_count", 0))
            self._record_call(
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                input_hash=input_hash,
                output_hash=output_hash,
                latency_ms=_elapsed_ms(started_monotonic),
                token_input=token_input,
                token_output=token_output,
                retry_count=retry_count,
                status="failed",
                error_type=type(exc).__name__,
                error_message=str(exc),
                metadata=call_metadata,
            )
            raise
        self._record_call(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            input_hash=input_hash,
            output_hash=output_hash,
            latency_ms=_elapsed_ms(started_monotonic),
            token_input=token_input,
            token_output=token_output,
            retry_count=retry_count,
            status="completed",
            metadata=call_metadata,
        )
        return result

    def _record_call(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        input_hash: str,
        output_hash: str | None,
        latency_ms: int,
        token_input: int | None,
        token_output: int | None,
        retry_count: int,
        status: Literal["completed", "failed"],
        metadata: Mapping[str, JsonValue],
        error_type: str | None = None,
        error_message: str | None = None,
    ) -> None:
        self._llm_call_records.append(
            LLMCallRecord(
                sequence=len(self._llm_call_records) + 1,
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
        return {
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": "\n\n".join(messages)}],
                },
            ],
            "generationConfig": {
                "thinkingConfig": {"thinkingLevel": GEMINI_THINKING_LEVEL},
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
    ) -> tuple[httpx.Response, int]:
        attempts = self._max_retries + 1
        async with httpx.AsyncClient(
            timeout=self._timeout,
            transport=self._transport,
        ) as client:
            for attempt_index in range(attempts):
                try:
                    response = await client.post(url, headers=headers, json=payload)
                    response.raise_for_status()
                    return response, attempt_index
                except httpx.HTTPStatusError as exc:
                    exhausted = attempt_index >= attempts - 1
                    if not _retryable_status(exc.response.status_code) or exhausted:
                        detail = _http_error_detail(exc.response)
                        raise GeminiClientError(
                            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
                            f"HTTP {exc.response.status_code}{detail}",
                            retry_count=attempt_index,
                        ) from exc
                    await self._retry_delay(attempt_index)
                except httpx.HTTPError as exc:
                    if not _retryable_http_error(exc) or attempt_index >= attempts - 1:
                        raise GeminiClientError(
                            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
                            f"{_http_exception_detail(exc)}",
                            retry_count=attempt_index,
                        ) from exc
                    await self._retry_delay(attempt_index)
        raise GeminiClientError(
            f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
            "retry loop exited unexpectedly",
            retry_count=self._max_retries,
        )

    async def _retry_delay(self, attempt_index: int) -> None:
        if self._retry_base_delay_seconds <= 0:
            return
        await sleep(self._retry_base_delay_seconds * (2**attempt_index))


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
    return (
        _first_env_value(settings.vertex_location_env, "GOOGLE_VERTEX_LOCATION")
        or settings.vertex_location
    )


def vertex_quota_project_from_settings(settings: LLMSettings) -> str | None:
    configured_project = _optional_str(settings.vertex_quota_project)
    if configured_project is not None:
        return configured_project
    return _first_env_value(
        settings.vertex_quota_project_env,
        "GOOGLE_VERTEX_QUOTA_PROJECT",
        "GOOGLE_CLOUD_QUOTA_PROJECT",
    )


def _default_vertex_base_url(location: str) -> str:
    if location == "global":
        return "https://aiplatform.googleapis.com/v1"
    return f"https://{location}-aiplatform.googleapis.com/v1"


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


def _non_negative_int(value: JsonValue) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _elapsed_ms(started_monotonic: float) -> int:
    return max(0, round((monotonic() - started_monotonic) * 1000))


def _http_error_detail(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except json.JSONDecodeError:
        text = response.text.strip()
        return f": {text[:500]}" if text else ""
    message = _google_error_message(payload)
    if message is not None:
        return f": {message[:500]}"
    return f": {json.dumps(payload, sort_keys=True)[:500]}"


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


def _google_error_message(payload: object) -> str | None:
    if not isinstance(payload, dict):
        return None
    error = payload.get("error")
    if not isinstance(error, dict):
        return None
    message = error.get("message")
    if isinstance(message, str) and message.strip():
        return message.strip()
    return None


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
