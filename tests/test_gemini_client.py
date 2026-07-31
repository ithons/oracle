from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from pytest import MonkeyPatch

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, LLMSettings
from oracle.forecasting.drafts import ForecastDraft
from oracle.llm.gemini import (
    AccessTokenProvider,
    GCloudADCAccessTokenProvider,
    GeminiClientError,
    StaticAccessTokenProvider,
    VertexGeminiStructuredClient,
    capture_adc_credential_binding,
    vertex_location_from_settings,
    vertex_project_from_settings,
    vertex_quota_project_from_settings,
)
from oracle.research.drafts import ResearchPlanDraft


async def test_vertex_gemini_client_posts_generate_content_request() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["authorization"] = request.headers.get("authorization")
        captured["quota_project"] = request.headers.get("x-goog-user-project")
        captured["payload"] = json.loads(request.content)
        return httpx.Response(
            status_code=200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "probability": 0.71,
                                            "interval_lower": 0.61,
                                            "interval_upper": 0.79,
                                            "confidence": 0.63,
                                            "effective_sample_size": 9.0,
                                            "major_assumptions": ["Base rates apply."],
                                            "key_uncertainties": ["Late evidence may arrive."],
                                            "reasoning_summary": "Evidence favors Yes.",
                                            "estimated_calibration": 0.59,
                                            "evidence_ids": ["claim_1"],
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {
                    "promptTokenCount": 23,
                    "candidatesTokenCount": 41,
                },
            },
        )

    client = VertexGeminiStructuredClient(
        project="test-project",
        quota_project="quota-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
    )

    result = await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={"phase": "blind"},
    )

    payload = captured["payload"]
    assert captured["method"] == "POST"
    assert captured["url"] == (
        "https://aiplatform.googleapis.com/v1/projects/test-project/locations/global/"
        f"publishers/google/models/{GEMINI_MODEL}:generateContent"
    )
    assert captured["authorization"] == "Bearer adc-token"
    assert captured["quota_project"] == "quota-project"
    assert payload["contents"][0]["parts"][0]["text"] == "Return JSON."
    assert payload["generationConfig"]["responseMimeType"] == "application/json"
    assert payload["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "HIGH"}
    assert "temperature" not in payload["generationConfig"]
    assert "topP" not in payload["generationConfig"]
    assert "topK" not in payload["generationConfig"]
    assert payload["generationConfig"]["responseSchema"]["type"] == "object"
    schema_text = json.dumps(payload["generationConfig"]["responseSchema"])
    assert "exclusiveMinimum" not in schema_text
    assert "minimum" not in schema_text
    assert "maximum" not in schema_text
    assert result.probability == 0.71
    assert result.reasoning_summary == "Evidence favors Yes."
    assert len(client.llm_call_records) == 1
    call = client.llm_call_records[0]
    assert call.sequence == 1
    assert call.prompt_name == "blind_forecast"
    assert call.prompt_version == "1"
    assert call.provider == "vertex-gemini"
    assert call.model == GEMINI_MODEL
    assert call.status == "completed"
    assert call.output_hash is not None
    assert call.token_input == 23
    assert call.token_output == 41
    assert call.retry_count == 0
    assert call.provider_request_count == 1
    assert call.metadata == {
        "phase": "blind",
        "provider_thinking_level": GEMINI_THINKING_LEVEL,
    }


async def test_vertex_gemini_client_uses_global_host_for_global_location() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        return httpx.Response(
            status_code=200,
            json={
                "output_text": json.dumps(
                    {
                        "probability": 0.51,
                        "interval_lower": 0.4,
                        "interval_upper": 0.6,
                        "confidence": 0.5,
                        "effective_sample_size": 4.0,
                        "major_assumptions": [],
                        "key_uncertainties": [],
                        "reasoning_summary": "Balanced evidence.",
                        "estimated_calibration": 0.5,
                        "evidence_ids": [],
                    }
                )
            },
        )

    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
    )

    await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={},
    )

    assert captured["url"] == (
        "https://aiplatform.googleapis.com/v1/projects/test-project/locations/global/"
        f"publishers/google/models/{GEMINI_MODEL}:generateContent"
    )


@pytest.mark.parametrize(
    "base_url",
    (
        "http://aiplatform.googleapis.com/v1",
        "https://aiplatform.googleapis.com.evil.test/v1",
        "https://aiplatform.googleapis.com@evil.test/v1",
        "https://aiplatform.googleapis.com/v1?redirect=https://evil.test",
        "https://us-central1-aiplatform.googleapis.com/v1",
        "https://us-central1-aiplatform.googleapis.com/v1/extra",
    ),
)
def test_vertex_gemini_client_rejects_noncanonical_endpoint_before_token_access(
    base_url: str,
) -> None:
    token_provider = _CountingAccessTokenProvider()

    with pytest.raises(GeminiClientError, match="canonical global Google Vertex endpoint"):
        VertexGeminiStructuredClient(
            project="test-project",
            location="global",
            base_url=base_url,
            token_provider=token_provider,
        )

    assert token_provider.calls == 0


@pytest.mark.parametrize("location", ("us-central1", " global ", ""))
def test_vertex_gemini_client_rejects_non_global_location_before_token_access(
    location: str,
) -> None:
    token_provider = _CountingAccessTokenProvider()

    with pytest.raises(GeminiClientError, match="requires Vertex location 'global'"):
        VertexGeminiStructuredClient(
            project="test-project",
            location=location,
            token_provider=token_provider,
        )

    assert token_provider.calls == 0


async def test_vertex_gemini_client_inlines_schema_refs() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["payload"] = json.loads(request.content)
        return httpx.Response(
            status_code=200,
            json={
                "output_text": json.dumps(
                    {
                        "tasks": [
                            {
                                "key": "current_state",
                                "question": "Find current evidence.",
                                "priority": "primary",
                            }
                        ]
                    }
                )
            },
        )

    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
    )

    await client.complete_schema(
        prompt_name="research_plan",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ResearchPlanDraft,
        metadata={},
    )

    schema_text = json.dumps(captured["payload"]["generationConfig"]["responseSchema"])
    assert "$defs" not in schema_text
    assert "$ref" not in schema_text
    assert "current_state" not in schema_text


async def test_vertex_gemini_client_rejects_invalid_model_json() -> None:
    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                status_code=200,
                json={"output_text": "not json"},
            )
        ),
    )

    with pytest.raises(GeminiClientError, match="invalid JSON"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert len(client.llm_call_records) == 1
    call = client.llm_call_records[0]
    assert call.status == "failed"
    assert call.error_type == "GeminiClientError"
    assert call.output_hash is not None
    assert call.provider_request_count == 1


async def test_vertex_gemini_client_records_zero_requests_before_token_failure() -> None:
    provider_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal provider_calls
        provider_calls += 1
        return httpx.Response(status_code=500)

    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=_FailingAccessTokenProvider(),
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(GeminiClientError, match="ADC unavailable"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert provider_calls == 0
    call = client.llm_call_records[0]
    assert call.status == "failed"
    assert call.provider_request_count == 0


async def test_vertex_gemini_client_reports_validation_error_details() -> None:
    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                status_code=200,
                json={
                    "output_text": json.dumps(
                        {
                            "probability": 0.51,
                            "interval_lower": 0.4,
                            "interval_upper": 0.6,
                            "reasoning_summary": "Missing required fields.",
                        }
                    )
                },
            )
        ),
    )

    with pytest.raises(GeminiClientError, match="confidence"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )


async def test_vertex_gemini_client_retries_transient_http_status() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(status_code=503, json={"error": {"message": "busy"}})
        return httpx.Response(
            status_code=200,
            json={
                "output_text": json.dumps(
                    {
                        "probability": 0.51,
                        "interval_lower": 0.4,
                        "interval_upper": 0.6,
                        "confidence": 0.5,
                        "effective_sample_size": 4.0,
                        "major_assumptions": [],
                        "key_uncertainties": [],
                        "reasoning_summary": "Recovered after retry.",
                        "estimated_calibration": 0.5,
                        "evidence_ids": [],
                    }
                )
            },
        )

    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
        max_retries=1,
        retry_base_delay_seconds=0.0,
    )

    result = await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={},
    )

    assert calls == 2
    assert result.reasoning_summary == "Recovered after retry."
    assert client.llm_call_records[0].retry_count == 1
    assert client.llm_call_records[0].provider_request_count == 2


async def test_vertex_gemini_client_names_empty_transport_errors() -> None:
    client = VertexGeminiStructuredClient(
        project="test-project",
        location="global",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: (_ for _ in ()).throw(httpx.ReadTimeout(""))
        ),
        max_retries=0,
    )

    with pytest.raises(GeminiClientError, match="ReadTimeout"):
        await client.complete_schema(
            prompt_name="critique",
            prompt_version="2",
            messages=("Return JSON.",),
            response_model=ResearchPlanDraft,
            metadata={},
        )


def test_vertex_settings_read_google_vertex_env(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_PROJECT", "project-from-zshrc")
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", "global")
    monkeypatch.setenv("GOOGLE_VERTEX_QUOTA_PROJECT", "quota-from-zshrc")
    settings = LLMSettings()

    assert vertex_project_from_settings(settings) == "project-from-zshrc"
    assert vertex_location_from_settings(settings) == "global"
    assert vertex_quota_project_from_settings(settings) == "quota-from-zshrc"


@pytest.mark.parametrize(
    "location",
    ("us-central1", "evil.test/collect", " global ", ""),
)
def test_vertex_settings_reject_non_global_location_from_environment(
    monkeypatch: MonkeyPatch,
    location: str,
) -> None:
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", location)

    with pytest.raises(ValueError, match="requires Vertex location 'global'"):
        vertex_location_from_settings(LLMSettings())


def test_vertex_client_rejects_regional_environment_before_adc_capture(
    monkeypatch: MonkeyPatch,
) -> None:
    capture_calls = 0

    def capture_credentials() -> None:
        nonlocal capture_calls
        capture_calls += 1

    monkeypatch.setattr(
        "oracle.llm.gemini.capture_adc_credential_binding",
        capture_credentials,
    )
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", "us-central1")

    with pytest.raises(ValueError, match="requires Vertex location 'global'"):
        VertexGeminiStructuredClient.from_settings(
            LLMSettings(vertex_project="test-project")
        )
    assert capture_calls == 0


def test_vertex_settings_validate_standard_and_configured_location_environments(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("ORACLE_VERTEX_LOCATION", "global")
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", "us-central1")
    settings = LLMSettings(vertex_location_env="ORACLE_VERTEX_LOCATION")

    with pytest.raises(ValueError, match="requires Vertex location 'global'"):
        vertex_location_from_settings(settings)


def test_vertex_settings_fall_back_to_google_cloud_project(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delenv("GOOGLE_VERTEX_PROJECT", raising=False)
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "fallback-project")

    assert vertex_project_from_settings(LLMSettings()) == "fallback-project"


def test_adc_binding_hides_token_and_tracks_exact_sources(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    gcloud, credential = _fake_adc_environment(tmp_path, monkeypatch)
    binding = capture_adc_credential_binding(
        tokeninfo_transport=_tokeninfo_transport("owner@example.com"),
    )

    assert binding.gcloud_path == gcloud.resolve()
    assert binding.adc_locator_kind == "environment"
    assert len(binding.gcloud_content_hash) == 64
    assert len(binding.adc_source_fingerprint) == 64
    assert len(binding.principal_fingerprint) == 64
    assert "test-access-token" not in repr(binding)
    assert str(credential) not in repr(binding)


async def test_bound_adc_provider_rejects_changed_credential_source(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    _, credential = _fake_adc_environment(tmp_path, monkeypatch)
    transport = _tokeninfo_transport("owner@example.com")
    binding = capture_adc_credential_binding(tokeninfo_transport=transport)
    provider = GCloudADCAccessTokenProvider(
        binding=replace(binding, initial_cache_seconds=0.0),
        tokeninfo_transport=transport,
    )
    credential.write_text("changed-credential-source", encoding="utf-8")

    with pytest.raises(GeminiClientError, match="Credentials changed"):
        await provider.token()


async def test_bound_adc_provider_rejects_changed_principal(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    _fake_adc_environment(tmp_path, monkeypatch)
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        email = "owner@example.com" if calls == 1 else "other@example.com"
        return _tokeninfo_response(request, email)

    transport = httpx.MockTransport(handler)
    binding = capture_adc_credential_binding(tokeninfo_transport=transport)
    provider = GCloudADCAccessTokenProvider(
        binding=replace(binding, initial_cache_seconds=0.0),
        tokeninfo_transport=transport,
    )

    with pytest.raises(GeminiClientError, match="principal changed"):
        await provider.token()


async def test_bound_adc_provider_allows_token_rotation_for_same_principal(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    _fake_adc_environment(tmp_path, monkeypatch)
    transport = _tokeninfo_transport("owner@example.com")
    binding = capture_adc_credential_binding(tokeninfo_transport=transport)
    provider = GCloudADCAccessTokenProvider(
        binding=replace(binding, initial_cache_seconds=0.0),
        tokeninfo_transport=transport,
    )

    assert await provider.token() == "test-access-token"


class _CountingAccessTokenProvider(AccessTokenProvider):
    def __init__(self) -> None:
        self.calls = 0

    async def token(self) -> str:
        self.calls += 1
        return "must-not-be-sent"


class _FailingAccessTokenProvider(AccessTokenProvider):
    async def token(self) -> str:
        raise GeminiClientError("ADC unavailable")


def _fake_adc_environment(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> tuple[Path, Path]:
    executable_dir = tmp_path / "bin"
    executable_dir.mkdir()
    gcloud = executable_dir / "gcloud"
    gcloud.write_text(
        "#!/bin/sh\nprintf 'test-access-token'\n",
        encoding="utf-8",
    )
    gcloud.chmod(0o700)
    credential = tmp_path / "application_default_credentials.json"
    credential.write_text("test-credential-source", encoding="utf-8")
    monkeypatch.setenv("PATH", str(executable_dir))
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(credential))
    return gcloud, credential


def _tokeninfo_transport(email: str) -> httpx.MockTransport:
    return httpx.MockTransport(lambda request: _tokeninfo_response(request, email))


def _tokeninfo_response(request: httpx.Request, email: str) -> httpx.Response:
    assert request.url == "https://www.googleapis.com/oauth2/v1/tokeninfo"
    return httpx.Response(
        status_code=200,
        json={
            "email": email,
            "issued_to": "oracle-client",
            "scope": (
                "https://www.googleapis.com/auth/cloud-platform "
                "https://www.googleapis.com/auth/userinfo.email"
            ),
            "expires_in": 3600,
        },
    )
