from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from pytest import MonkeyPatch

from oracle.config import GEMINI_MODEL, GEMINI_THINKING_LEVEL, LLMSettings
from oracle.forecasting.drafts import ForecastDraft
from oracle.llm.gemini import (
    GeminiClientError,
    StaticAccessTokenProvider,
    VertexGeminiStructuredClient,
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
        location="us-central1",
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
        "https://us-central1-aiplatform.googleapis.com/v1/projects/test-project/"
        f"locations/us-central1/publishers/google/models/{GEMINI_MODEL}:generateContent"
    )
    assert captured["authorization"] == "Bearer adc-token"
    assert captured["quota_project"] == "quota-project"
    assert payload["contents"][0]["parts"][0]["text"] == "Return JSON."
    assert payload["generationConfig"]["responseMimeType"] == "application/json"
    assert payload["generationConfig"]["thinkingConfig"] == {
        "thinkingLevel": GEMINI_THINKING_LEVEL
    }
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
    monkeypatch.setenv("GOOGLE_VERTEX_LOCATION", "us-central1")
    monkeypatch.setenv("GOOGLE_VERTEX_QUOTA_PROJECT", "quota-from-zshrc")
    settings = LLMSettings()

    assert vertex_project_from_settings(settings) == "project-from-zshrc"
    assert vertex_location_from_settings(settings) == "us-central1"
    assert vertex_quota_project_from_settings(settings) == "quota-from-zshrc"


def test_vertex_settings_fall_back_to_google_cloud_project(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.delenv("GOOGLE_VERTEX_PROJECT", raising=False)
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "fallback-project")

    assert vertex_project_from_settings(LLMSettings()) == "fallback-project"
