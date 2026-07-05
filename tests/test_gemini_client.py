from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from oracle.forecasting.drafts import ForecastDraft
from oracle.llm.gemini import (
    GeminiClientError,
    GeminiStructuredClient,
    StaticAccessTokenProvider,
    VertexGeminiStructuredClient,
)


async def test_gemini_client_posts_structured_schema_request() -> None:
    captured: dict[str, Any] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["api_key"] = request.headers.get("x-goog-api-key")
        captured["payload"] = json.loads(request.content)
        return httpx.Response(
            status_code=200,
            json={
                "output_text": json.dumps(
                    {
                        "probability": 0.62,
                        "interval_lower": 0.5,
                        "interval_upper": 0.72,
                        "confidence": 0.66,
                        "effective_sample_size": 8.0,
                        "major_assumptions": ["Resolution source is reliable."],
                        "key_uncertainties": ["New evidence may arrive."],
                        "reasoning_summary": "Evidence modestly favors Yes.",
                        "estimated_calibration": 0.58,
                        "evidence_ids": ["claim_1"],
                    }
                )
            },
        )

    client = GeminiStructuredClient(
        model="gemini-test",
        api_key="test-key",
        base_url="https://example.test/v1beta",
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
    assert captured["url"] == "https://example.test/v1beta/interactions"
    assert captured["api_key"] == "test-key"
    assert payload["model"] == "gemini-test"
    assert payload["input"] == "Return JSON."
    assert payload["generation_config"]["thinking_level"] == "high"
    assert payload["response_format"]["mime_type"] == "application/json"
    assert payload["response_format"]["schema"]["type"] == "object"
    assert "title" not in json.dumps(payload["response_format"]["schema"])
    assert result.probability == 0.62
    assert result.reasoning_summary == "Evidence modestly favors Yes."


async def test_gemini_client_requires_api_key() -> None:
    client = GeminiStructuredClient(
        model="gemini-test",
        api_key=None,
        api_key_env="GEMINI_API_KEY",
        transport=httpx.MockTransport(lambda request: httpx.Response(500)),
    )

    with pytest.raises(GeminiClientError, match="missing Gemini API key"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )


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
                ]
            },
        )

    client = VertexGeminiStructuredClient(
        model="gemini-test",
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
        "locations/us-central1/publishers/google/models/gemini-test:generateContent"
    )
    assert captured["authorization"] == "Bearer adc-token"
    assert captured["quota_project"] == "quota-project"
    assert payload["contents"][0]["parts"][0]["text"] == "Return JSON."
    assert payload["generationConfig"]["responseMimeType"] == "application/json"
    assert payload["generationConfig"]["responseSchema"]["type"] == "object"
    assert result.probability == 0.71
    assert result.reasoning_summary == "Evidence favors Yes."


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
        model="gemini-test",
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
        "publishers/google/models/gemini-test:generateContent"
    )


async def test_gemini_client_rejects_invalid_model_json() -> None:
    client = GeminiStructuredClient(
        model="gemini-test",
        api_key="test-key",
        base_url="https://example.test/v1beta",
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
