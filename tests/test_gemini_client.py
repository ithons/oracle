from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from oracle.forecasting.drafts import ForecastDraft
from oracle.llm.gemini import GeminiClientError, GeminiStructuredClient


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
