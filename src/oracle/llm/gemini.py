from __future__ import annotations

import json
import os
import subprocess
from asyncio import to_thread
from collections.abc import Mapping
from time import monotonic
from typing import Any, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from oracle.config import LLMSettings
from oracle.core.types import JsonValue

T = TypeVar("T", bound=BaseModel)

_STRIPPED_SCHEMA_KEYS = frozenset({"title", "$schema", "default", "examples"})
_THINKING_LEVELS = {
    "auto": None,
    "default": None,
    "maximum": "high",
    "high": "high",
    "medium": "medium",
    "low": "low",
    "minimal": "minimal",
}


class GeminiClientError(RuntimeError):
    pass


class AccessTokenProvider:
    async def token(self) -> str:
        raise NotImplementedError


class GeminiStructuredClient:
    def __init__(
        self,
        *,
        model: str,
        api_key: str | None,
        api_key_env: str = "GEMINI_API_KEY",
        base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        reasoning_effort: str = "maximum",
        temperature: float = 0.2,
        timeout_seconds: float = 120.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._model = model
        self._api_key = api_key
        self._api_key_env = api_key_env
        self._base_url = base_url.rstrip("/")
        self._thinking_level = _normalize_thinking_level(reasoning_effort)
        self._temperature = temperature
        self._timeout = httpx.Timeout(timeout_seconds)
        self._transport = transport

    @classmethod
    def from_settings(
        cls,
        settings: LLMSettings,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> GeminiStructuredClient:
        return cls(
            model=settings.model,
            api_key=os.getenv(settings.api_key_env),
            api_key_env=settings.api_key_env,
            base_url=settings.base_url,
            reasoning_effort=settings.reasoning_effort,
            temperature=settings.temperature,
            timeout_seconds=settings.timeout_seconds,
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
        if not self._api_key:
            raise GeminiClientError(f"missing Gemini API key in env var {self._api_key_env}")
        del metadata

        payload = self._build_payload(messages=messages, response_model=response_model)
        url = f"{self._base_url}/interactions"
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
            ) as client:
                response = await client.post(
                    url,
                    headers={"x-goog-api-key": self._api_key},
                    json=payload,
                )
                response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise GeminiClientError(
                f"Gemini request failed for {prompt_name}@{prompt_version}: "
                f"HTTP {exc.response.status_code}"
            ) from exc
        except httpx.HTTPError as exc:
            raise GeminiClientError(
                f"Gemini request failed for {prompt_name}@{prompt_version}: {exc}"
            ) from exc

        try:
            response_payload = response.json()
        except json.JSONDecodeError as exc:
            raise GeminiClientError("Gemini response was not valid JSON") from exc
        text = _extract_text(response_payload)
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise GeminiClientError(
                f"Gemini returned invalid JSON for {prompt_name}@{prompt_version}"
            ) from exc
        try:
            return response_model.model_validate(parsed)
        except ValidationError as exc:
            raise GeminiClientError(
                f"Gemini JSON did not match {response_model.__name__} for "
                f"{prompt_name}@{prompt_version}"
            ) from exc

    def _build_payload(
        self,
        *,
        messages: tuple[str, ...],
        response_model: type[BaseModel],
    ) -> JsonValue:
        generation_config: dict[str, JsonValue] = {"temperature": self._temperature}
        if self._thinking_level is not None:
            generation_config["thinking_level"] = self._thinking_level
        return {
            "model": self._model,
            "input": "\n\n".join(messages),
            "generation_config": generation_config,
            "response_format": {
                "type": "text",
                "mime_type": "application/json",
                "schema": _sanitize_schema(response_model.model_json_schema()),
            },
        }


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
        model: str,
        project: str,
        location: str = "us-central1",
        quota_project: str | None = None,
        base_url: str | None = None,
        temperature: float = 0.2,
        timeout_seconds: float = 120.0,
        token_provider: AccessTokenProvider | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if not project.strip():
            raise GeminiClientError(
                "missing Vertex project. Set llm.vertex_project or GOOGLE_CLOUD_PROJECT."
            )
        if not location.strip():
            raise GeminiClientError("missing Vertex location")
        self._model = model
        self._project = project.strip()
        self._location = location.strip()
        self._quota_project = _optional_str(quota_project)
        self._base_url = (
            base_url.rstrip("/")
            if base_url
            else _default_vertex_base_url(self._location)
        )
        self._temperature = temperature
        self._timeout = httpx.Timeout(timeout_seconds)
        self._token_provider = token_provider or GCloudADCAccessTokenProvider()
        self._transport = transport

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
            model=settings.model,
            project=project,
            location=settings.vertex_location,
            quota_project=vertex_quota_project_from_settings(settings),
            base_url=settings.vertex_base_url,
            temperature=settings.temperature,
            timeout_seconds=settings.timeout_seconds,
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
        del metadata
        payload = self._build_payload(messages=messages, response_model=response_model)
        url = (
            f"{self._base_url}/projects/{self._project}/locations/{self._location}"
            f"/publishers/google/models/{self._model}:generateContent"
        )
        token = await self._token_provider.token()
        headers = {"Authorization": f"Bearer {token}"}
        if self._quota_project is not None:
            headers["X-Goog-User-Project"] = self._quota_project
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout,
                transport=self._transport,
            ) as client:
                response = await client.post(url, headers=headers, json=payload)
                response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            raise GeminiClientError(
                f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: "
                f"HTTP {exc.response.status_code}"
            ) from exc
        except httpx.HTTPError as exc:
            raise GeminiClientError(
                f"Vertex Gemini request failed for {prompt_name}@{prompt_version}: {exc}"
            ) from exc

        try:
            response_payload = response.json()
        except json.JSONDecodeError as exc:
            raise GeminiClientError("Vertex Gemini response was not valid JSON") from exc
        text = _extract_text(response_payload)
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise GeminiClientError(
                f"Vertex Gemini returned invalid JSON for {prompt_name}@{prompt_version}"
            ) from exc
        try:
            return response_model.model_validate(parsed)
        except ValidationError as exc:
            raise GeminiClientError(
                f"Vertex Gemini JSON did not match {response_model.__name__} for "
                f"{prompt_name}@{prompt_version}"
            ) from exc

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
                "temperature": self._temperature,
                "responseMimeType": "application/json",
                "responseSchema": _sanitize_schema(response_model.model_json_schema()),
            },
        }


def vertex_project_from_settings(settings: LLMSettings) -> str | None:
    return _optional_str(settings.vertex_project) or _optional_str(
        os.getenv(settings.vertex_project_env)
    )


def vertex_quota_project_from_settings(settings: LLMSettings) -> str | None:
    return _optional_str(settings.vertex_quota_project) or _optional_str(
        os.getenv(settings.vertex_quota_project_env)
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
    return _strip_schema_metadata(dict(schema))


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


def _normalize_thinking_level(reasoning_effort: str) -> str | None:
    try:
        return _THINKING_LEVELS[reasoning_effort.strip().lower()]
    except KeyError as exc:
        allowed = ", ".join(sorted(_THINKING_LEVELS))
        raise GeminiClientError(
            f"unsupported Gemini reasoning_effort {reasoning_effort!r}; expected one of: {allowed}"
        ) from exc


def _optional_str(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None
