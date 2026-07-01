from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_text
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
                }
            )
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
        return ForecastEstimate(
            forecast_id=_stable_id("forecast", agent.agent_id, phase.value, rendered.input_hash),
            agent_id=agent.agent_id,
            role=agent.role,
            phase=phase,
            probability=draft.probability,
            interval_lower=draft.interval_lower,
            interval_upper=draft.interval_upper,
            confidence=draft.confidence,
            effective_sample_size=draft.effective_sample_size,
            agent_weight=agent.weight,
            major_assumptions=draft.major_assumptions,
            key_uncertainties=draft.key_uncertainties,
            strongest_supporting_evidence=draft.strongest_supporting_evidence,
            strongest_opposing_evidence=draft.strongest_opposing_evidence,
            failure_modes=draft.failure_modes,
            important_unknowns=draft.important_unknowns,
            reasoning_summary=draft.reasoning_summary,
            estimated_calibration=draft.estimated_calibration,
            evidence_ids=draft.evidence_ids,
            locked=True,
        )


def _json(model: BaseModel) -> str:
    return model.model_dump_json(indent=2)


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
