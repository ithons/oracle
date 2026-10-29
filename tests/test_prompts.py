from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TypeVar, cast

import pytest
from pydantic import BaseModel

from oracle.aggregation.schemas import AggregationResult
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue
from oracle.evidence.schemas import (
    EvidenceClaim,
    EvidenceGraph,
    EvidenceStance,
    Source,
    SourceFetch,
)
from oracle.forecasting.drafts import CritiqueDraft, ForecastDraft
from oracle.forecasting.llm_engine import StructuredLLMForecastingEngine
from oracle.forecasting.schemas import AgentRole, AgentSpec, GenerationMode
from oracle.llm.gemini import GeminiClientError
from oracle.llm.prompts import PromptRegistry, PromptRenderError
from oracle.market.quarantine import PriceLeakageError
from oracle.observability.provider_receipts import ProviderErrorCode
from oracle.recommendation.schemas import MarketReveal
from oracle.venue.kalshi.schemas import ForecastQuestion

T = TypeVar("T", bound=BaseModel)


def test_prompt_registry_renders_template() -> None:
    registry = PromptRegistry.from_dir(Path("prompts"))

    rendered = registry.get("blind_forecast").render(
        {
            "current_date": "2026-07-05",
            "agent_json": "{}",
            "question_json": "{}",
            "evidence_json": "{}",
        }
    )

    assert rendered.name == "blind_forecast"
    assert rendered.version == "2"
    assert "Do not use Kalshi prices" in rendered.messages[0]
    assert "Current date: 2026-07-05" in rendered.messages[0]
    assert rendered.input_hash


def test_prompt_render_requires_all_context_keys() -> None:
    registry = PromptRegistry.from_dir(Path("prompts"))

    with pytest.raises(PromptRenderError):
        registry.get("blind_forecast").render({"agent_json": "{}"})


def test_forecast_draft_normalizes_percent_scale_probabilities() -> None:
    draft = ForecastDraft(
        probability=67,
        interval_lower=55,
        interval_upper=80,
        confidence="70%",
        effective_sample_size=4,
        reasoning_summary="Returned values on a percent scale.",
        estimated_calibration=62,
    )

    assert draft.probability == 0.67
    assert draft.interval_lower == 0.55
    assert draft.interval_upper == 0.8
    assert draft.confidence == 0.7
    assert draft.estimated_calibration == 0.62


def test_forecast_draft_rejects_ambiguous_implicit_percent_scale() -> None:
    with pytest.raises(ValueError):
        ForecastDraft(
            probability=1.01,
            interval_lower=0.0,
            interval_upper=1.0,
            confidence=0.5,
            reasoning_summary="Ambiguous probability scale.",
        )

    explicit = ForecastDraft(
        probability="1.01%",
        interval_lower=0.0,
        interval_upper=0.1,
        confidence=0.5,
        reasoning_summary="Explicit percent scale.",
    )
    assert explicit.probability == 0.0101


def test_forecast_draft_rejects_interval_that_excludes_probability() -> None:
    with pytest.raises(ValueError, match="forecast interval must contain the probability"):
        ForecastDraft(
            probability=0.3,
            interval_lower=0.6,
            interval_upper=0.8,
            confidence=0.5,
            reasoning_summary="Invalid interval.",
        )


async def test_structured_llm_forecasting_engine_controls_ids_and_phases() -> None:
    client = FakeStructuredLLMClient()
    agent = AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
        weight=1.4,
    )
    engine = StructuredLLMForecastingEngine(
        client=client,
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(agent,),
    )
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )
    evidence = _evidence_graph()

    blind = await engine.blind_forecasts(question, evidence)
    critiques = await engine.critiques(question, evidence, blind)
    revisions = await engine.blind_revisions(question, evidence, blind, critiques)
    market_aware = await engine.market_aware_revisions(
        question,
        evidence,
        AggregationResult(
            method="test",
            phase=ForecastPhase.BLIND_REVISION,
            probability=0.52,
            interval_lower=0.4,
            interval_upper=0.64,
            weights={"base_rate": 1.0},
            disagreement=0.0,
            consensus_level=1.0,
            diagnostics={},
        ),
        MarketReveal(market_ticker="KXABC-26DEC31-T1", revealed_at=utc_now()),
    )

    assert blind[0].locked
    assert blind[0].agent_id == "base_rate"
    assert blind[0].agent_weight == 1.4
    assert blind[0].phase is ForecastPhase.BLIND
    assert blind[0].evidence_source_ids == ("source_1",)
    assert blind[0].generation_mode is GenerationMode.LLM
    assert blind[0].llm_call_sequence is None
    assert critiques[0].target_forecast_id == blind[0].forecast_id
    assert critiques[0].critic_agent_id == "critic:base_rate"
    assert revisions[0].phase is ForecastPhase.BLIND_REVISION
    assert market_aware[0].phase is ForecastPhase.MARKET_AWARE
    assert [call.prompt_name for call in client.calls] == [
        "blind_forecast",
        "critique",
        "blind_revision",
        "market_aware_revision",
    ]


async def test_market_aware_forecast_caps_market_copying() -> None:
    agent = AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
    )
    engine = StructuredLLMForecastingEngine(
        client=MarketCopyingLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(agent,),
    )
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )

    forecasts = await engine.market_aware_revisions(
        question,
        EvidenceGraph(),
        AggregationResult(
            method="test",
            phase=ForecastPhase.BLIND_REVISION,
            probability=0.2,
            interval_lower=0.12,
            interval_upper=0.28,
            weights={"base_rate": 1.0},
            disagreement=0.0,
            consensus_level=1.0,
            diagnostics={},
        ),
        MarketReveal(
            market_ticker="KXABC-26DEC31-T1",
            revealed_at=utc_now(),
            yes_bid=0.59,
            yes_ask=0.61,
            spread=0.02,
            diagnostics={"volume": 2_000_000},
        ),
    )

    forecast = forecasts[0]
    assert forecast.probability <= 0.321
    assert forecast.interval_lower <= forecast.probability <= forecast.interval_upper
    assert forecast.confidence == 0.65
    assert forecast.effective_sample_size == 8.0
    assert "Engine replaced the model's proposed 90.0%" in forecast.reasoning_summary


async def test_forecasting_engine_rejects_invalid_draft_interval() -> None:
    agent = AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
    )
    engine = StructuredLLMForecastingEngine(
        client=InvalidIntervalLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(agent,),
    )

    with pytest.raises(ValueError, match="forecast interval must contain the probability"):
        await engine.blind_forecasts(
            ForecastQuestion(
                market_ticker="KXABC-26DEC31-T1",
                title="Will the event happen?",
                proposition="Will the event happen?",
                resolution_criteria="Resolves Yes if the event happens.",
                settlement_sources=("Official source",),
            ),
            EvidenceGraph(),
        )


async def test_forecasting_engine_falls_back_when_critique_call_fails() -> None:
    agent = AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
    )
    engine = StructuredLLMForecastingEngine(
        client=FailingCritiqueLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(agent,),
    )
    question = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )
    evidence = _evidence_graph()
    blind = await engine.blind_forecasts(question, evidence)

    critiques = await engine.critiques(question, evidence, blind)
    revisions = await engine.blind_revisions(question, evidence, blind, critiques)

    assert len(critiques) == 1
    assert critiques[0].target_forecast_id == blind[0].forecast_id
    assert critiques[0].issues[0].startswith("Critique LLM call failed:")
    assert critiques[0].overconfidence_risk == 0.8
    assert critiques[0].generation_mode is GenerationMode.FALLBACK
    assert critiques[0].llm_call_sequence is None
    assert revisions[0].phase is ForecastPhase.BLIND_REVISION


async def test_forecasting_engine_drops_unknown_evidence_references() -> None:
    engine = StructuredLLMForecastingEngine(
        client=UnknownEvidenceLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(
            AgentSpec(
                agent_id="base_rate",
                name="Base-rate forecaster",
                role=AgentRole.BASE_RATE,
            ),
        ),
    )

    (forecast,) = await engine.blind_forecasts(_question(), _evidence_graph())

    assert forecast.evidence_ids == ()
    assert forecast.evidence_source_ids == ()
    assert "missing_claim" not in forecast.model_dump_json()
    assert forecast.reasoning_summary.endswith(
        "Engine removed 1 cited evidence ID(s) that are not in the evidence graph."
    )


async def test_forecasting_engine_deduplicates_repeated_evidence_references() -> None:
    engine = StructuredLLMForecastingEngine(
        client=DuplicateEvidenceLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(_agent(),),
    )

    (forecast,) = await engine.blind_forecasts(_question(), _evidence_graph())

    assert forecast.evidence_ids == ("claim_1", "claim_2")
    assert forecast.reasoning_summary.endswith(
        "Engine removed 1 cited evidence ID(s) that are not in the evidence graph. "
        "Engine removed 1 repeated cited evidence ID(s)."
    )


async def test_critique_drops_unknown_missed_evidence_references() -> None:
    engine = StructuredLLMForecastingEngine(
        client=UnknownCritiqueEvidenceLLMClient(),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(_agent(),),
    )
    evidence = _evidence_graph()
    blind = await engine.blind_forecasts(_question(), evidence)

    (critique,) = await engine.critiques(_question(), evidence, blind)
    revisions = await engine.blind_revisions(_question(), evidence, blind, (critique,))

    assert critique.missed_evidence_ids == ("claim_2",)
    assert critique.issues[-1].startswith("Engine removed 1 cited evidence ID(s)")
    assert len(revisions) == 1


async def test_blind_forecast_retries_once_after_quarantined_text() -> None:
    client = LeakingThenCleanLLMClient(leaks=1)
    engine = StructuredLLMForecastingEngine(
        client=client,
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(_agent(),),
    )

    (forecast,) = await engine.blind_forecasts(_question(), _evidence_graph())

    assert forecast.reasoning_summary == "Concise summary."
    assert [call.metadata.get("retry_reason") for call in client.calls] == [
        None,
        "blind_text_quarantine",
    ]


async def test_blind_forecast_fails_closed_when_retry_also_leaks() -> None:
    engine = StructuredLLMForecastingEngine(
        client=LeakingThenCleanLLMClient(leaks=2),
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(_agent(),),
    )

    with pytest.raises(PriceLeakageError):
        await engine.blind_forecasts(_question(), _evidence_graph())


async def test_forecast_retries_once_after_invalid_structured_response() -> None:
    client = InvalidThenValidLLMClient()
    engine = StructuredLLMForecastingEngine(
        client=client,
        prompts=PromptRegistry.from_dir(Path("prompts")),
        agents=(_agent(),),
    )

    (forecast,) = await engine.blind_forecasts(_question(), _evidence_graph())

    assert forecast.probability == 0.52
    assert [call.metadata.get("retry_reason") for call in client.calls] == [
        "invalid_structured_response",
    ]


def _agent() -> AgentSpec:
    return AgentSpec(
        agent_id="base_rate",
        name="Base-rate forecaster",
        role=AgentRole.BASE_RATE,
    )


def _question() -> ForecastQuestion:
    return ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )


class FakeStructuredLLMClient:
    def __init__(self) -> None:
        self.calls: list[FakeCall] = []

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        self.calls.append(
            FakeCall(
                prompt_name=prompt_name,
                prompt_version=prompt_version,
                messages=messages,
                metadata=dict(metadata),
            )
        )
        if response_model is ForecastDraft:
            return cast(
                T,
                ForecastDraft(
                    probability=0.52,
                    interval_lower=0.4,
                    interval_upper=0.64,
                    confidence=0.7,
                    effective_sample_size=5.0,
                    major_assumptions=("Assumption",),
                    key_uncertainties=("Uncertainty",),
                    reasoning_summary="Concise summary.",
                    estimated_calibration=0.6,
                    evidence_ids=("claim_1",),
                ),
            )
        if response_model is CritiqueDraft:
            return cast(
                T,
                CritiqueDraft(
                    issues=("Potential overconfidence.",),
                    missed_evidence_ids=("claim_2",),
                    overconfidence_risk=0.7,
                    settlement_rule_risk=0.2,
                    recommended_revision="Widen interval.",
                ),
            )
        raise AssertionError(f"unexpected response model: {response_model}")


class MarketCopyingLLMClient:
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        del prompt_name, prompt_version, messages, metadata
        if response_model is ForecastDraft:
            return cast(
                T,
                ForecastDraft(
                    probability=0.9,
                    interval_lower=0.84,
                    interval_upper=0.96,
                    confidence=1.0,
                    effective_sample_size=500.0,
                    major_assumptions=("Market price is correct.",),
                    key_uncertainties=("Market could be wrong.",),
                    reasoning_summary="Copied the market price.",
                    estimated_calibration=1.0,
                    evidence_ids=(),
                ),
            )
        raise AssertionError(f"unexpected response model: {response_model}")


class InvalidIntervalLLMClient:
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        del prompt_name, prompt_version, messages, metadata
        if response_model is ForecastDraft:
            return cast(
                T,
                ForecastDraft.model_construct(
                    probability=0.3,
                    interval_lower=0.6,
                    interval_upper=0.8,
                    confidence=0.5,
                    effective_sample_size=2.0,
                    reasoning_summary="Interval needs repair.",
                ),
            )
        raise AssertionError(f"unexpected response model: {response_model}")


class FailingCritiqueLLMClient(FakeStructuredLLMClient):
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        if response_model is CritiqueDraft:
            raise RuntimeError("provider unavailable")
        return await super().complete_schema(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            messages=messages,
            response_model=response_model,
            metadata=metadata,
        )


class UnknownEvidenceLLMClient(FakeStructuredLLMClient):
    cited_evidence_ids: tuple[str, ...] = ("missing_claim",)

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        if response_model is ForecastDraft:
            return cast(
                T,
                ForecastDraft(
                    probability=0.52,
                    interval_lower=0.4,
                    interval_upper=0.64,
                    confidence=0.7,
                    reasoning_summary="Cites a missing claim.",
                    evidence_ids=self.cited_evidence_ids,
                ),
            )
        return await super().complete_schema(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            messages=messages,
            response_model=response_model,
            metadata=metadata,
        )


class DuplicateEvidenceLLMClient(UnknownEvidenceLLMClient):
    cited_evidence_ids = ("claim_1", "claim_2", "claim_1", "missing_claim")


class UnknownCritiqueEvidenceLLMClient(FakeStructuredLLMClient):
    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        if response_model is CritiqueDraft:
            return cast(
                T,
                CritiqueDraft(
                    issues=("Potential overconfidence.",),
                    missed_evidence_ids=("claim_2", "invented_claim"),
                    overconfidence_risk=0.7,
                    settlement_rule_risk=0.2,
                    recommended_revision="Widen interval.",
                ),
            )
        return await super().complete_schema(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            messages=messages,
            response_model=response_model,
            metadata=metadata,
        )


class LeakingThenCleanLLMClient(FakeStructuredLLMClient):
    def __init__(self, *, leaks: int) -> None:
        super().__init__()
        self._leaks = leaks

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        draft = await super().complete_schema(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            messages=messages,
            response_model=response_model,
            metadata=metadata,
        )
        if response_model is ForecastDraft and self._leaks > 0:
            self._leaks -= 1
            return cast(
                T,
                cast(ForecastDraft, draft).model_copy(
                    update={"reasoning_summary": "Sportsbook odds sit near 60%."}
                ),
            )
        return draft


class InvalidThenValidLLMClient(FakeStructuredLLMClient):
    def __init__(self) -> None:
        super().__init__()
        self._failed = False

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        if not self._failed:
            self._failed = True
            raise GeminiClientError(
                "Gemini response did not match the schema",
                provider_error_code=ProviderErrorCode.INVALID_RESPONSE,
            )
        return await super().complete_schema(
            prompt_name=prompt_name,
            prompt_version=prompt_version,
            messages=messages,
            response_model=response_model,
            metadata=metadata,
        )


class FakeCall(BaseModel):
    prompt_name: str
    prompt_version: str
    messages: tuple[str, ...]
    metadata: dict[str, JsonValue]


def _evidence_graph() -> EvidenceGraph:
    fetched_at = utc_now()
    return EvidenceGraph(
        sources=(Source(source_id="source_1", uri="https://example.test/source"),),
        fetches=(
            SourceFetch(
                fetch_id="fetch_1",
                source_id="source_1",
                fetched_at=fetched_at,
                content_hash="content-hash",
                raw_artifact_hash="artifact-hash",
            ),
        ),
        claims=(
            EvidenceClaim(
                claim_id=claim_id,
                text=f"Evidence for {claim_id}.",
                source_id="source_1",
                fetch_id="fetch_1",
                stance=EvidenceStance.BACKGROUND,
                confidence=0.7,
                credibility=0.7,
                recency=0.7,
                importance=0.7,
                extracted_at=fetched_at,
            )
            for claim_id in ("claim_1", "claim_2")
        ),
    )
