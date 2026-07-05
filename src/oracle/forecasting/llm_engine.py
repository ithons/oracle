from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_text
from oracle.core.probability import clamp_probability
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase
from oracle.evidence.schemas import EvidenceGraph
from oracle.forecasting.drafts import CritiqueDraft, ForecastDraft
from oracle.forecasting.schemas import (
    DEFAULT_AGENT_ROSTER,
    AgentSpec,
    Critique,
    ForecastEstimate,
)
from oracle.llm.prompts import PromptRegistry
from oracle.llm.provider import StructuredLLMClient
from oracle.market.schemas import ForecastQuestion
from oracle.recommendation.schemas import MarketReveal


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
        forecasts: list[ForecastEstimate] = []
        for agent in self._agents:
            forecasts.append(
                await self._forecast(
                    prompt_name="blind_forecast",
                    phase=ForecastPhase.BLIND,
                    agent=agent,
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
        critiques: list[Critique] = []
        for forecast in forecasts:
            rendered = self._prompts.get("critique").render(
                {
                    "question_json": _json(question),
                    "evidence_json": _json(evidence),
                    "forecast_json": _json(forecast),
                    "current_date": _current_date(),
                }
            )
            try:
                draft = await self._client.complete_schema(
                    prompt_name=rendered.name,
                    prompt_version=rendered.version,
                    messages=rendered.messages,
                    response_model=CritiqueDraft,
                    metadata={
                        "phase": ForecastPhase.BLIND_REVISION.value,
                        "target_forecast_id": forecast.forecast_id,
                        "input_hash": rendered.input_hash,
                    },
                )
            except RuntimeError as exc:
                critiques.append(_fallback_critique(forecast, rendered.input_hash, exc))
                continue
            critiques.append(
                Critique(
                    critique_id=_stable_id("critique", forecast.forecast_id, rendered.input_hash),
                    critic_agent_id=f"critic:{forecast.agent_id}",
                    target_forecast_id=forecast.forecast_id,
                    issues=draft.issues,
                    missed_evidence_ids=draft.missed_evidence_ids,
                    overconfidence_risk=draft.overconfidence_risk,
                    settlement_rule_risk=draft.settlement_rule_risk,
                    recommended_revision=draft.recommended_revision,
                )
            )
        return tuple(critiques)

    async def blind_revisions(
        self,
        question: ForecastQuestion,
        evidence: EvidenceGraph,
        forecasts: tuple[ForecastEstimate, ...],
        critiques: tuple[Critique, ...],
    ) -> tuple[ForecastEstimate, ...]:
        by_forecast_id = _critiques_by_forecast_id(critiques)
        revisions: list[ForecastEstimate] = []
        for forecast in forecasts:
            revisions.append(
                await self._forecast(
                    prompt_name="blind_revision",
                    phase=ForecastPhase.BLIND_REVISION,
                    agent=_agent_for(self._agents, forecast.agent_id),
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
        forecasts: list[ForecastEstimate] = []
        for agent in self._agents:
            forecasts.append(
                await self._forecast(
                    prompt_name="market_aware_revision",
                    phase=ForecastPhase.MARKET_AWARE,
                    agent=agent,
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
        context: Mapping[str, str],
    ) -> ForecastEstimate:
        rendered = self._prompts.get(prompt_name).render(context)
        draft = await self._client.complete_schema(
            prompt_name=rendered.name,
            prompt_version=rendered.version,
            messages=rendered.messages,
            response_model=ForecastDraft,
            metadata={
                "agent_id": agent.agent_id,
                "phase": phase.value,
                "input_hash": rendered.input_hash,
            },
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
            interval_lower=draft.interval_lower,
            interval_upper=draft.interval_upper,
            raw_aggregation=raw_aggregation,
        )
        return ForecastEstimate(
            forecast_id=_stable_id("forecast", agent.agent_id, phase.value, rendered.input_hash),
            agent_id=agent.agent_id,
            role=agent.role,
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
            reasoning_summary=_summary_with_probability_note(
                draft.reasoning_summary,
                probability_note,
            ),
            estimated_calibration=draft.estimated_calibration,
            evidence_ids=draft.evidence_ids,
            locked=True,
    )


def _fallback_critique(
    forecast: ForecastEstimate,
    input_hash: str,
    error: RuntimeError,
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


def _summary_with_probability_note(summary: str, note: str | None) -> str:
    if note is None:
        return summary
    return f"{summary} {note}"


def _sanitized_interval(
    *,
    phase: ForecastPhase,
    probability: float,
    interval_lower: float,
    interval_upper: float,
    raw_aggregation: AggregationResult | None,
) -> tuple[float, float]:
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
