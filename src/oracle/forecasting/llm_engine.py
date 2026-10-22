from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pydantic import BaseModel

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_text
from oracle.core.probability import clamp_probability, validate_interval
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.drafts import CritiqueDraft, ForecastDraft
from oracle.forecasting.schemas import (
    DEFAULT_AGENT_ROSTER,
    AgentSpec,
    Critique,
    ForecastEstimate,
    GenerationMode,
)
from oracle.llm.prompts import PromptRegistry, RenderedPrompt
from oracle.llm.provider import LLMTraceProvider, StructuredLLMClient
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.market.schemas import ForecastQuestion
from oracle.observability.provider_receipts import ProviderErrorCode
from oracle.persistence.provider_receipts import FatalProviderJournalError
from oracle.recommendation.schemas import MarketReveal


class ForecastEvidenceError(ValueError):
    pass


class StructuredLLMForecastingEngine:
    def __init__(
        self,
        *,
        client: StructuredLLMClient,
        prompts: PromptRegistry,
        agents: tuple[AgentSpec, ...] = DEFAULT_AGENT_ROSTER,
    ) -> None:
        self._client = client
        self._prompts = prompts
        self._agents = agents

    async def blind_forecasts(
        self, question: ForecastQuestion, evidence: EvidenceGraph
    ) -> tuple[ForecastEstimate, ...]:
        _assert_research_context_price_blind(question, evidence)
        forecasts: list[ForecastEstimate] = []
        for agent in self._agents:
            forecasts.append(
                await self._forecast(
                    prompt_name="blind_forecast",
                    phase=ForecastPhase.BLIND,
                    agent=agent,
                    evidence=evidence,
                    context={
                        "current_date": _current_date(),
                        "agent_json": _json(agent),
                        "question_json": _json(question),
                        "evidence_json": _json(evidence),
                    },
                )
            )
        return tuple(forecasts)

    async def critiques(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
    ) -> tuple[Critique, ...]:
        _assert_research_context_price_blind(question, evidence)
        critiques: list[Critique] = []
        for forecast in forecasts:
            _validate_existing_forecast_provenance(forecast, evidence)
            _assert_forecast_text_blind(forecast)
            rendered = self._prompts.get("critique").render(
                {
                    "question_json": _json(question),
                    "evidence_json": _json(evidence),
                    "forecast_json": _json(forecast),
                    "current_date": _current_date(),
                }
            )
            critic_agent_id = f"critic:{forecast.agent_id}"
            metadata = {
                "critic_agent_id": critic_agent_id,
                "phase": ForecastPhase.BLIND_REVISION.value,
                "target_forecast_id": forecast.forecast_id,
                "input_hash": rendered.input_hash,
            }
            prior_call_sequences = _trace_sequences(self._client)
            try:
                draft = await self._client.complete_schema(
                    prompt_name=rendered.name,
                    prompt_version=rendered.version,
                    messages=rendered.messages,
                    response_model=CritiqueDraft,
                    metadata=metadata,
                )
            except FatalProviderJournalError:
                raise
            except RuntimeError as exc:
                fallback = _fallback_critique(
                    forecast,
                    rendered.input_hash,
                    exc,
                    llm_call_sequence=_exact_new_call_sequence(
                        self._client,
                        prior_call_sequences,
                        metadata=metadata,
                        status="failed",
                    ),
                )
                _assert_critique_text_blind(fallback)
                critiques.append(fallback)
                continue
            missed_evidence_ids, dropped = _known_claim_ids(evidence, draft.missed_evidence_ids)
            critique = Critique(
                critique_id=_stable_id("critique", forecast.forecast_id, rendered.input_hash),
                critic_agent_id=critic_agent_id,
                target_forecast_id=forecast.forecast_id,
                issues=(*draft.issues, *_dropped_citation_notes(dropped)),
                missed_evidence_ids=missed_evidence_ids,
                overconfidence_risk=draft.overconfidence_risk,
                settlement_rule_risk=draft.settlement_rule_risk,
                recommended_revision=draft.recommended_revision,
                generation_mode=GenerationMode.LLM,
                llm_call_sequence=_exact_new_call_sequence(
                    self._client,
                    prior_call_sequences,
                    metadata=metadata,
                    status="completed",
                ),
            )
            _assert_critique_text_blind(critique)
            critiques.append(critique)
        return tuple(critiques)

    async def blind_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
        critiques: tuple[Critique, ...],
    ) -> tuple[ForecastEstimate, ...]:
        _assert_research_context_price_blind(question, evidence)
        by_forecast_id = _critiques_by_forecast_id(critiques)
        revisions: list[ForecastEstimate] = []
        for forecast in forecasts:
            _validate_existing_forecast_provenance(forecast, evidence)
            _assert_forecast_text_blind(forecast)
            for critique in by_forecast_id.get(forecast.forecast_id, ()):
                _validated_evidence_source_ids(
                    evidence,
                    critique.missed_evidence_ids,
                    reference_owner=f"critique {critique.critique_id}",
                )
                _assert_critique_text_blind(critique)
            revisions.append(
                await self._forecast(
                    prompt_name="blind_revision",
                    phase=ForecastPhase.BLIND_REVISION,
                    agent=_agent_for(self._agents, forecast.agent_id),
                    evidence=evidence,
                    context={
                        "current_date": _current_date(),
                        "agent_json": _json(_agent_for(self._agents, forecast.agent_id)),
                        "question_json": _json(question),
                        "evidence_json": _json(evidence),
                        "forecast_json": _json(forecast),
                        "critiques_json": _json_tuple(by_forecast_id.get(forecast.forecast_id, ())),
                    },
                )
            )
        return tuple(revisions)

    async def market_aware_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        raw_aggregation: AggregationResult,
        reveal: MarketReveal,
    ) -> tuple[ForecastEstimate, ...]:
        _assert_research_context_price_blind(question, evidence)
        forecasts: list[ForecastEstimate] = []
        for agent in self._agents:
            forecasts.append(
                await self._forecast(
                    prompt_name="market_aware_revision",
                    phase=ForecastPhase.MARKET_AWARE,
                    agent=agent,
                    evidence=evidence,
                    context={
                        "current_date": _current_date(),
                        "agent_json": _json(agent),
                        "question_json": _json(question),
                        "evidence_json": _json(evidence),
                        "raw_aggregation_json": _json(raw_aggregation),
                        "market_reveal_json": _json(reveal),
                    },
                )
            )
        return tuple(forecasts)

    async def _forecast(
        self,
        *,
        prompt_name: str,
        phase: ForecastPhase,
        agent: AgentSpec,
        evidence: EvidenceGraph,
        context: Mapping[str, str],
    ) -> ForecastEstimate:
        rendered = self._prompts.get(prompt_name).render(context)
        metadata: dict[str, JsonValue] = {
            "agent_id": agent.agent_id,
            "phase": phase.value,
            "input_hash": rendered.input_hash,
        }
        try:
            return await self._forecast_attempt(
                rendered=rendered,
                phase=phase,
                agent=agent,
                evidence=evidence,
                context=context,
                metadata=metadata,
            )
        except FatalProviderJournalError:
            raise
        except (PriceLeakageError, RuntimeError) as exc:
            retry_reason = _forecast_retry_reason(exc)
            if retry_reason is None:
                raise
        # One fresh sample replaces a single unusable output; a second failure
        # aborts as before, so the blind quarantine still fails closed.
        return await self._forecast_attempt(
            rendered=rendered,
            phase=phase,
            agent=agent,
            evidence=evidence,
            context=context,
            metadata={**metadata, "retry_reason": retry_reason},
        )

    async def _forecast_attempt(
        self,
        *,
        rendered: RenderedPrompt,
        phase: ForecastPhase,
        agent: AgentSpec,
        evidence: EvidenceGraph,
        context: Mapping[str, str],
        metadata: dict[str, JsonValue],
    ) -> ForecastEstimate:
        prior_call_sequences = _trace_sequences(self._client)
        draft = await self._client.complete_schema(
            prompt_name=rendered.name,
            prompt_version=rendered.version,
            messages=rendered.messages,
            response_model=ForecastDraft,
            metadata=metadata,
        )
        raw_aggregation = _raw_aggregation_from_context(context)
        market_reveal = _market_reveal_from_context(context)
        probability, probability_note = _trusted_probability(
            draft.probability,
            phase=phase,
            raw_aggregation=raw_aggregation,
            market_reveal=market_reveal,
        )
        interval_lower, interval_upper = _sanitized_interval(
            phase=phase,
            probability=probability,
            proposed_probability=draft.probability,
            interval_lower=draft.interval_lower,
            interval_upper=draft.interval_upper,
            raw_aggregation=raw_aggregation,
        )
        evidence_ids, dropped = _known_claim_ids(evidence, draft.evidence_ids)
        evidence_source_ids = tuple(sorted(evidence.source_overlap(evidence_ids)))
        estimate = ForecastEstimate(
            forecast_id=_stable_id("forecast", agent.agent_id, phase.value, rendered.input_hash),
            agent_id=agent.agent_id,
            role=agent.role,
            agent_name=agent.name,
            agent_spec_hash=agent.content_hash,
            phase=phase,
            probability=probability,
            interval_lower=interval_lower,
            interval_upper=interval_upper,
            confidence=_trusted_confidence(draft.confidence, phase),
            effective_sample_size=_trusted_effective_sample_size(
                draft.effective_sample_size,
                phase,
            ),
            agent_weight=agent.weight,
            major_assumptions=draft.major_assumptions,
            key_uncertainties=draft.key_uncertainties,
            strongest_supporting_evidence=draft.strongest_supporting_evidence,
            strongest_opposing_evidence=draft.strongest_opposing_evidence,
            failure_modes=draft.failure_modes,
            important_unknowns=draft.important_unknowns,
            reasoning_summary=_summary_with_notes(
                draft.reasoning_summary,
                (probability_note, *_dropped_citation_notes(dropped)),
            ),
            estimated_calibration=draft.estimated_calibration,
            evidence_ids=evidence_ids,
            evidence_source_ids=evidence_source_ids,
            generation_mode=GenerationMode.LLM,
            llm_call_sequence=_exact_new_call_sequence(
                self._client,
                prior_call_sequences,
                metadata=metadata,
                status="completed",
            ),
            locked=True,
        )
        if phase in {ForecastPhase.BLIND, ForecastPhase.BLIND_REVISION}:
            _assert_forecast_text_blind(estimate)
        return estimate


def _fallback_critique(
    forecast: ForecastEstimate,
    input_hash: str,
    error: RuntimeError,
    *,
    llm_call_sequence: int | None,
) -> Critique:
    return Critique(
        critique_id=_stable_id("critique", forecast.forecast_id, input_hash),
        critic_agent_id=f"critic:{forecast.agent_id}",
        target_forecast_id=forecast.forecast_id,
        issues=(f"Critique LLM call failed: {_short_error(error)}",),
        missed_evidence_ids=(),
        overconfidence_risk=0.8,
        settlement_rule_risk=0.7,
        recommended_revision=(
            "Treat the missing peer critique as an uncertainty source. Recheck settlement "
            "rules and widen the interval unless the evidence is unusually strong."
        ),
        generation_mode=GenerationMode.FALLBACK,
        llm_call_sequence=llm_call_sequence,
    )


def _trace_sequences(client: StructuredLLMClient) -> frozenset[int] | None:
    if not isinstance(client, LLMTraceProvider):
        return None
    return frozenset(call.sequence for call in client.llm_call_records)


def _exact_new_call_sequence(
    client: StructuredLLMClient,
    prior_sequences: frozenset[int] | None,
    *,
    metadata: Mapping[str, object],
    status: str,
) -> int | None:
    if prior_sequences is None or not isinstance(client, LLMTraceProvider):
        return None
    new_calls = tuple(
        call
        for call in client.llm_call_records
        if call.sequence not in prior_sequences
        and call.status == status
        and call.metadata == dict(metadata)
    )
    return new_calls[0].sequence if len(new_calls) == 1 else None


def _validated_evidence_source_ids(
    evidence: EvidenceGraph,
    evidence_ids: tuple[str, ...],
    *,
    reference_owner: str,
) -> tuple[str, ...]:
    known_claim_ids = {claim.claim_id for claim in evidence.claims}
    unknown_ids = tuple(
        claim_id for claim_id in evidence_ids if claim_id not in known_claim_ids
    )
    if unknown_ids:
        formatted = ", ".join(unknown_ids)
        raise ForecastEvidenceError(
            f"{reference_owner} references unknown evidence claims: {formatted}"
        )
    return tuple(sorted(evidence.source_overlap(evidence_ids)))


def _validate_existing_forecast_provenance(
    forecast: ForecastEstimate,
    evidence: EvidenceGraph,
) -> None:
    expected_source_ids = _validated_evidence_source_ids(
        evidence,
        forecast.evidence_ids,
        reference_owner=f"forecast {forecast.forecast_id}",
    )
    if forecast.evidence_source_ids != expected_source_ids:
        raise ForecastEvidenceError(
            f"forecast {forecast.forecast_id} has evidence source IDs that do not match "
            "its cited claims"
        )


def _assert_research_context_price_blind(
    question: ForecastQuestion,
    evidence: EvidenceGraph,
) -> None:
    assert_price_blind({"question": question, "evidence": evidence})


def _assert_forecast_text_blind(forecast: ForecastEstimate) -> None:
    assert_price_blind(
        {
            "major_assumptions": forecast.major_assumptions,
            "key_uncertainties": forecast.key_uncertainties,
            "strongest_supporting_evidence": forecast.strongest_supporting_evidence,
            "strongest_opposing_evidence": forecast.strongest_opposing_evidence,
            "failure_modes": forecast.failure_modes,
            "important_unknowns": forecast.important_unknowns,
            "reasoning_summary": forecast.reasoning_summary,
        }
    )


def _assert_critique_text_blind(critique: Critique) -> None:
    assert_price_blind(
        {
            "issues": critique.issues,
            "recommended_revision": critique.recommended_revision,
        }
    )


def _short_error(error: RuntimeError, *, limit: int = 240) -> str:
    message = str(error).strip()
    text = f"{type(error).__name__}: {message}" if message else type(error).__name__
    if len(text) <= limit:
        return text
    return text[: limit - 3] + "..."


def _json(model: BaseModel) -> str:
    return model.model_dump_json(indent=2)


def _current_date() -> str:
    return utc_now().date().isoformat()


def _json_tuple(models: tuple[BaseModel, ...]) -> str:
    return "[" + ",".join(model.model_dump_json() for model in models) + "]"


def _stable_id(prefix: str, *parts: str) -> str:
    return f"{prefix}_{sha256_text(':'.join(parts))[:24]}"


def _agent_for(agents: tuple[AgentSpec, ...], agent_id: str) -> AgentSpec:
    for agent in agents:
        if agent.agent_id == agent_id:
            return agent
    raise KeyError(f"unknown agent: {agent_id}")


def _critiques_by_forecast_id(
    critiques: tuple[Critique, ...],
) -> dict[str, tuple[Critique, ...]]:
    grouped: dict[str, list[Critique]] = {}
    for critique in critiques:
        grouped.setdefault(critique.target_forecast_id, []).append(critique)
    return {forecast_id: tuple(values) for forecast_id, values in grouped.items()}


def _trusted_confidence(confidence: float, phase: ForecastPhase) -> float:
    cap = 0.65 if phase is ForecastPhase.MARKET_AWARE else 0.6
    return min(confidence, cap)


def _trusted_effective_sample_size(value: float, phase: ForecastPhase) -> float:
    cap = 8.0 if phase is ForecastPhase.MARKET_AWARE else 4.0
    return min(value, cap)


def _trusted_probability(
    probability: float,
    *,
    phase: ForecastPhase,
    raw_aggregation: AggregationResult | None,
    market_reveal: MarketReveal | None,
) -> tuple[float, str | None]:
    if phase is not ForecastPhase.MARKET_AWARE:
        return probability, None
    if raw_aggregation is None or market_reveal is None:
        return probability, None
    market_probability = _market_probability(market_reveal)
    if market_probability is None:
        return probability, None

    raw_probability = raw_aggregation.probability
    market_delta = market_probability - raw_probability
    if abs(market_delta) < 1e-9:
        return probability, None

    allowed_delta = market_delta * _market_influence_fraction(market_reveal)
    limit = raw_probability + allowed_delta
    if market_delta > 0 and probability > limit:
        return _capped_probability(limit, proposed_probability=probability)
    if market_delta < 0 and probability < limit:
        return _capped_probability(limit, proposed_probability=probability)
    return probability, None


def _capped_probability(limit: float, *, proposed_probability: float) -> tuple[float, str]:
    probability = clamp_probability(limit, epsilon=0.0)
    return (
        probability,
        (
            "Engine replaced the model's proposed "
            f"{proposed_probability:.1%} market-aware probability with capped "
            f"{probability:.1%} because market signal quality did not justify "
            "a larger move."
        ),
    )


def _summary_with_notes(summary: str, notes: tuple[str | None, ...]) -> str:
    return " ".join((summary, *(note for note in notes if note is not None)))


@dataclass(frozen=True, slots=True)
class _DroppedCitations:
    unknown: int
    duplicate: int


def _known_claim_ids(
    evidence: EvidenceGraph,
    claim_ids: tuple[str, ...],
) -> tuple[tuple[str, ...], _DroppedCitations]:
    """Keep each citation that resolves once; invented or repeated IDs are not fatal."""
    known_claim_ids = {claim.claim_id for claim in evidence.claims}
    resolved = tuple(claim_id for claim_id in claim_ids if claim_id in known_claim_ids)
    known = tuple(dict.fromkeys(resolved))
    return known, _DroppedCitations(
        unknown=len(claim_ids) - len(resolved),
        duplicate=len(resolved) - len(known),
    )


def _dropped_citation_notes(dropped: _DroppedCitations) -> tuple[str, ...]:
    # The invented IDs are not echoed: they are model text and could carry prices.
    notes: list[str] = []
    if dropped.unknown:
        notes.append(
            f"Engine removed {dropped.unknown} cited evidence ID(s) that are not in the "
            "evidence graph."
        )
    if dropped.duplicate:
        notes.append(f"Engine removed {dropped.duplicate} repeated cited evidence ID(s).")
    return tuple(notes)


def _forecast_retry_reason(exc: Exception) -> str | None:
    if isinstance(exc, PriceLeakageError):
        return "blind_text_quarantine"
    if getattr(exc, "provider_error_code", None) is ProviderErrorCode.INVALID_RESPONSE:
        return "invalid_structured_response"
    return None


def _sanitized_interval(
    *,
    phase: ForecastPhase,
    probability: float,
    proposed_probability: float,
    interval_lower: float,
    interval_upper: float,
    raw_aggregation: AggregationResult | None,
) -> tuple[float, float]:
    validate_interval(interval_lower, proposed_probability, interval_upper)
    lower = interval_lower
    upper = interval_upper
    if phase is ForecastPhase.MARKET_AWARE and raw_aggregation is not None:
        raw_gap = abs(probability - raw_aggregation.probability)
        min_half_width = max(0.08, raw_gap * 0.5)
        lower = min(lower, probability - min_half_width)
        upper = max(upper, probability + min_half_width)
    return (
        min(clamp_probability(lower, epsilon=0.0), probability),
        max(clamp_probability(upper, epsilon=0.0), probability),
    )


def _raw_aggregation_from_context(context: Mapping[str, str]) -> AggregationResult | None:
    raw_json = context.get("raw_aggregation_json")
    if raw_json is None:
        return None
    return AggregationResult.model_validate_json(raw_json)


def _market_reveal_from_context(context: Mapping[str, str]) -> MarketReveal | None:
    reveal_json = context.get("market_reveal_json")
    if reveal_json is None:
        return None
    return MarketReveal.model_validate_json(reveal_json)


def _market_probability(reveal: MarketReveal) -> float | None:
    if reveal.yes_bid is not None and reveal.yes_ask is not None:
        return (reveal.yes_bid + reveal.yes_ask) / 2.0
    if reveal.yes_ask is not None and reveal.no_ask is not None:
        total = reveal.yes_ask + reveal.no_ask
        if total > 0:
            return reveal.yes_ask / total
    return None


def _market_influence_fraction(reveal: MarketReveal) -> float:
    fraction = 0.20
    if reveal.spread is not None and reveal.spread <= 0.02:
        fraction += 0.05
    if reveal.depth is not None and reveal.depth > 0:
        fraction += 0.05
    if reveal.staleness_seconds <= 300:
        fraction += 0.05
    if _diagnostic_float(reveal.diagnostics.get("volume")) >= 1_000_000:
        fraction += 0.05
    cap = 0.30 if reveal.depth is None or reveal.depth <= 0 else 0.50
    return min(fraction, cap)


def _diagnostic_float(value: object) -> float:
    if isinstance(value, bool) or value is None:
        return 0.0
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return 0.0
    return 0.0
