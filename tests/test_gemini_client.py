from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime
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
from oracle.observability.provider_receipts import (
    ProviderAttemptIdentity,
    ProviderAttemptReceipt,
    ProviderAttemptStart,
    ProviderAuthorization,
    ProviderErrorCode,
    ProviderName,
    ProviderOperation,
    ProviderTerminalStatus,
    ProviderUsageStatus,
    RedactedProviderStartMetadata,
    validate_provider_receipt_for_start,
)
from oracle.persistence.provider_receipts import (
    ProviderDispatchAuthority,
    ProviderReceiptStorageError,
)
from oracle.providers.runtime import ProviderJournalRequiredError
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
    assert payload["generationConfig"]["maxOutputTokens"] == 32_768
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


async def test_vertex_gemini_client_rejects_oversized_input_before_dispatch() -> None:
    dispatched = False

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal dispatched
        dispatched = True
        return httpx.Response(status_code=500)

    client = VertexGeminiStructuredClient(
        project="test-project",
        max_input_bytes=8,
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(GeminiClientError, match="authorized byte ceiling: 9 > 8"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("123456789",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert dispatched is False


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


async def test_live_vertex_client_requires_journal_before_token_access() -> None:
    token_provider = _CountingAccessTokenProvider()
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=token_provider,
    )

    with pytest.raises(ProviderJournalRequiredError, match="durable attempt journal"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert token_provider.calls == 0
    assert client.llm_call_records[0].provider_request_count == 0


async def test_journaled_vertex_success_records_exact_served_usage() -> None:
    journal = _RecordingProviderJournal(request_limit=1)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=_journaled_gemini_response())
        ),
        provider_journal=journal,
        max_retries=0,
    )

    result = await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={"phase": "blind"},
    )

    assert result.probability == 0.71
    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.SUCCEEDED
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.request_count_min == 1
    assert receipt.observed_usage.request_count_max == 1
    assert receipt.observed_usage.gemini_prompt_tokens == 10
    assert receipt.observed_usage.gemini_thought_tokens == 4
    assert receipt.observed_usage.gemini_output_tokens == 6
    assert receipt.observed_usage.gemini_tool_tokens == 2
    assert receipt.observed_usage.gemini_total_tokens == 22
    assert receipt.observed_usage.gemini_cache_tokens == 3
    assert receipt.metadata.provider_model_version == GEMINI_MODEL
    assert receipt.metadata.provider_response_id_hash is not None
    assert client.llm_call_records[0].provider_attempt_id == receipt.attempt_id


async def test_journaled_vertex_rejects_a_mismatched_served_model() -> None:
    mismatched_model = "unexpected-model"
    journal = _RecordingProviderJournal(request_limit=1)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json=_journaled_gemini_response(model_version=mismatched_model),
            )
        ),
        provider_journal=journal,
        max_retries=0,
    )

    with pytest.raises(GeminiClientError, match="served a model other than") as caught:
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={"phase": "blind"},
        )

    assert caught.value.provider_error_code is ProviderErrorCode.INVALID_RESPONSE
    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.ERROR
    assert receipt.terminal_error_code is ProviderErrorCode.INVALID_RESPONSE
    assert receipt.metadata.provider_model_version == mismatched_model
    assert client.llm_call_records[0].status == "failed"


async def test_journaled_vertex_retry_keeps_the_billed_final_response_usage() -> None:
    calls = 0
    journal = _RecordingProviderJournal(request_limit=2)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, json={"error": {"message": "busy"}})
        return httpx.Response(200, json=_journaled_gemini_response())

    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
        provider_journal=journal,
        max_retries=1,
        retry_base_delay_seconds=0,
    )

    await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={},
    )

    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.SUCCEEDED
    assert receipt.usage_status is ProviderUsageStatus.EXACT
    assert receipt.observed_usage.request_count_min == 2
    assert receipt.observed_usage.request_count_max == 2
    assert receipt.observed_usage.gemini_prompt_tokens == 10
    assert receipt.observed_usage.gemini_thought_tokens == 4
    assert receipt.observed_usage.gemini_output_tokens == 6
    assert receipt.metadata.retry_count == 1


async def test_journaled_vertex_unanswered_dispatch_keeps_usage_incomplete() -> None:
    calls = 0
    journal = _RecordingProviderJournal(request_limit=2)

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ReadTimeout("response lost", request=request)
        return httpx.Response(200, json=_journaled_gemini_response())

    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(handler),
        provider_journal=journal,
        max_retries=1,
        retry_base_delay_seconds=0,
    )

    await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={},
    )

    receipt = journal.receipts[0]
    assert receipt.usage_status is ProviderUsageStatus.INCOMPLETE
    assert receipt.observed_usage.request_count_min == 1
    assert receipt.observed_usage.request_count_max == 2
    assert receipt.observed_usage.gemini_total_tokens == 22


async def test_unclassified_usage_components_are_billed_conservatively() -> None:
    journal = _RecordingProviderJournal(request_limit=1)
    payload = _journaled_gemini_response()
    usage = payload["usageMetadata"]
    assert isinstance(usage, dict)
    usage["reasoningSummaryTokenCount"] = 5
    usage["totalTokenCount"] = 27
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)),
        provider_journal=journal,
        max_retries=0,
    )

    await client.complete_schema(
        prompt_name="blind_forecast",
        prompt_version="1",
        messages=("Return JSON.",),
        response_model=ForecastDraft,
        metadata={},
    )

    observed = journal.receipts[0].observed_usage
    assert journal.receipts[0].usage_status is ProviderUsageStatus.EXACT
    assert observed.gemini_thought_tokens == 9
    assert observed.gemini_total_tokens == 27


async def test_inconsistent_usage_totals_are_still_rejected() -> None:
    journal = _RecordingProviderJournal(request_limit=1)
    payload = _journaled_gemini_response()
    usage = payload["usageMetadata"]
    assert isinstance(usage, dict)
    usage["reasoningSummaryTokenCount"] = 5
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=payload)),
        provider_journal=journal,
        max_retries=0,
    )

    with pytest.raises(GeminiClientError, match="totalTokenCount did not match"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )
    assert journal.receipts[0].terminal_error_code is ProviderErrorCode.INVALID_RESPONSE


@pytest.mark.parametrize(
    ("response", "jitter", "expected"),
    [
        (httpx.Response(503), 0.0, 0.5),
        (httpx.Response(503), 1.0, 1.0),
        (httpx.Response(429), 0.0, 1.0),
        (httpx.Response(429, headers={"Retry-After": "7"}), 1.0, 7.0),
        (httpx.Response(429, headers={"Retry-After": "600"}), 1.0, 60.0),
        (
            httpx.Response(
                429,
                json={
                    "error": {
                        "details": [
                            {
                                "@type": "type.googleapis.com/google.rpc.RetryInfo",
                                "retryDelay": "12s",
                            }
                        ]
                    }
                },
            ),
            0.0,
            12.0,
        ),
    ],
)
def test_retry_delay_honors_server_hints_with_bounded_jitter(
    response: httpx.Response,
    jitter: float,
    expected: float,
) -> None:
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(lambda request: httpx.Response(200)),
        retry_base_delay_seconds=1.0,
        jitter=lambda: jitter,
    )

    assert client._retry_delay_seconds(0, response) == expected


async def test_rate_limit_retries_never_exceed_the_journaled_request_limit(
    monkeypatch: MonkeyPatch,
) -> None:
    delays: list[float] = []

    async def record_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("oracle.llm.gemini.sleep", record_sleep)
    journal = _RecordingProviderJournal(request_limit=3)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(429, headers={"Retry-After": "3"})
        ),
        provider_journal=journal,
        max_retries=2,
        retry_base_delay_seconds=0.5,
        jitter=lambda: 0.5,
    )

    with pytest.raises(GeminiClientError, match="HTTP 429"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert delays == [3.0, 3.0]
    observed = journal.receipts[0].observed_usage
    assert observed.request_count_min == 3
    assert observed.request_count_max == 3


async def test_journaled_vertex_maps_rate_limit_receipt() -> None:
    journal = _RecordingProviderJournal(request_limit=1)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(lambda request: httpx.Response(429)),
        provider_journal=journal,
        max_retries=0,
    )

    with pytest.raises(GeminiClientError, match="HTTP 429"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.ERROR
    assert receipt.terminal_error_code is ProviderErrorCode.RATE_LIMIT
    assert receipt.observed_usage.request_count_min == 1
    assert receipt.observed_usage.request_count_max == 1
    assert receipt.metadata.http_status == 429


async def test_journaled_vertex_cancellation_before_dispatch_records_zero() -> None:
    journal = _RecordingProviderJournal(request_limit=1)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=_CancellingAccessTokenProvider(),
        provider_journal=journal,
        max_retries=0,
    )

    with pytest.raises(asyncio.CancelledError):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    receipt = journal.receipts[0]
    assert receipt.terminal_status is ProviderTerminalStatus.CANCELLED
    assert receipt.usage_status is ProviderUsageStatus.INCOMPLETE
    assert receipt.observed_usage.request_count_min == 0
    assert receipt.observed_usage.request_count_max == 0


async def test_journaled_vertex_terminal_failure_is_fatal() -> None:
    journal = _RecordingProviderJournal(request_limit=1, fail_terminal=True)
    client = VertexGeminiStructuredClient(
        project="test-project",
        token_provider=StaticAccessTokenProvider("adc-token"),
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json=_journaled_gemini_response())
        ),
        provider_journal=journal,
        max_retries=0,
    )

    with pytest.raises(ProviderReceiptStorageError, match="terminal write failed"):
        await client.complete_schema(
            prompt_name="blind_forecast",
            prompt_version="1",
            messages=("Return JSON.",),
            response_model=ForecastDraft,
            metadata={},
        )

    assert client.llm_call_records[0].status == "failed"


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


class _CancellingAccessTokenProvider(AccessTokenProvider):
    async def token(self) -> str:
        raise asyncio.CancelledError


class _RecordingProviderJournal:
    def __init__(self, *, request_limit: int, fail_terminal: bool = False) -> None:
        self._request_limit = request_limit
        self._fail_terminal = fail_terminal
        self.starts: list[ProviderAttemptStart] = []
        self.receipts: list[ProviderAttemptReceipt] = []

    def reserve_vertex(self, *, logical_request_hash: str) -> ProviderDispatchAuthority:
        timestamp = datetime.now(UTC)
        start = ProviderAttemptStart(
            identity=ProviderAttemptIdentity.from_idempotency_key(
                f"test-gemini:{logical_request_hash}:{len(self.starts) + 1}"
            ),
            owner_operation_id="test-operation",
            run_id="test-run",
            provider=ProviderName.VERTEX,
            model=GEMINI_MODEL,
            provider_operation=ProviderOperation.GENERATE_CONTENT,
            authorization=ProviderAuthorization(
                scope_hash="a" * 64,
                request_limit=self._request_limit,
            ),
            authorized_at=timestamp,
            started_at=timestamp,
            recorded_at=timestamp,
            metadata=RedactedProviderStartMetadata(
                region="global",
                thinking_level="high",
            ),
        )
        self.starts.append(start)
        return ProviderDispatchAuthority(start=start)

    def reserve_firecrawl(
        self,
        *,
        logical_request_hash: str,
        operation: ProviderOperation,
    ) -> ProviderDispatchAuthority:
        del logical_request_hash, operation
        raise NotImplementedError

    def append_terminal(self, receipt: ProviderAttemptReceipt) -> None:
        if self._fail_terminal:
            raise ProviderReceiptStorageError("terminal write failed")
        validate_provider_receipt_for_start(self.starts[-1], receipt)
        self.receipts.append(receipt)


def _journaled_gemini_response(
    *,
    model_version: str = GEMINI_MODEL,
) -> dict[str, object]:
    return {
        "responseId": "response-1",
        "modelVersion": model_version,
        "candidates": [
            {
                "finishReason": "STOP",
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
                                    "key_uncertainties": [
                                        "Late evidence may arrive."
                                    ],
                                    "reasoning_summary": "Evidence favors Yes.",
                                    "estimated_calibration": 0.59,
                                    "evidence_ids": ["claim_1"],
                                }
                            )
                        }
                    ]
                },
            }
        ],
        "usageMetadata": {
            "promptTokenCount": 10,
            "thoughtsTokenCount": 4,
            "candidatesTokenCount": 6,
            "toolUsePromptTokenCount": 2,
            "cachedContentTokenCount": 3,
            "totalTokenCount": 22,
        },
    }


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
