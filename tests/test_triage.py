from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TypeVar, cast

import pytest

from oracle.core.types import ForecastPhase, JsonValue
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.forecasting.schemas import GenerationMode
from oracle.forecasting.triage import RuleRiskFlag, TriageDraft, TriageRejectedError
from oracle.forecasting.triage_engine import StructuredLLMTriageEngine
from oracle.llm.prompts import PromptRegistry
from oracle.market.quarantine import PriceLeakageError
from oracle.observability.telemetry import InMemoryTelemetrySink
from oracle.orchestration.workflow import OracleWorkflow
from oracle.research.schemas import ResearchPlan
from oracle.trading.schemas import ForecastPolicy, RiskCaps
from oracle.venue.kalshi.schemas import ForecastQuestion
from tests.support.fakes import DeterministicForecastingEngine, DeterministicResearchEngine
from tests.test_workflow import _market_client

T = TypeVar("T")


class _TriageClient:
    def __init__(self, *drafts: TriageDraft | Exception) -> None:
        self.drafts = list(drafts)
        self.calls: list[dict[str, JsonValue]] = []
        self.messages: list[tuple[str, ...]] = []

    async def complete_schema(
        self,
        *,
        prompt_name: str,
        prompt_version: str,
        messages: tuple[str, ...],
        response_model: type[T],
        metadata: Mapping[str, JsonValue],
    ) -> T:
        assert (prompt_name, response_model) == ("triage", TriageDraft)
        del prompt_version
        self.calls.append(dict(metadata))
        self.messages.append(messages)
        draft = self.drafts.pop(0)
        if isinstance(draft, Exception):
            raise draft
        return cast(T, draft)


class _CountingResearch(DeterministicResearchEngine):
    def __init__(self) -> None:
        super().__init__()
        self.plans = 0

    async def plan(self, question: ForecastQuestion) -> ResearchPlan:
        self.plans += 1
        return await super().plan(question)


def _engine(client: _TriageClient) -> StructuredLLMTriageEngine:
    return StructuredLLMTriageEngine(
        client=client, prompts=PromptRegistry.from_dir(Path("prompts"))
    )


def _question(**changes: object) -> ForecastQuestion:
    base = ForecastQuestion(
        market_ticker="KXABC-26DEC31-T1",
        title="Will the event happen?",
        proposition="Will the event happen?",
        resolution_criteria="Resolves Yes if the event happens.",
        settlement_sources=("Official source",),
    )
    return base.model_copy(update=changes)


_FLAGGED = TriageDraft(
    worth_forecasting=True,
    rule_risk_flags=(
        RuleRiskFlag.STRICT_INEQUALITY_AT_PRECISION,
        RuleRiskFlag.DEATH_OR_INCAPACITY,
        RuleRiskFlag.STRICT_INEQUALITY_AT_PRECISION,
    ),
    reason="The threshold is strict at the source's rounding.",
)
_SKIP = TriageDraft(worth_forecasting=False, reason="A live in-game outcome nobody can research.")


async def test_triage_reads_only_the_blind_question_and_returns_fixed_flags() -> None:
    client = _TriageClient(_FLAGGED)

    verdict = await _engine(client).triage(_question())

    assert verdict.worth_forecasting
    assert verdict.rule_risk_flags == (
        RuleRiskFlag.STRICT_INEQUALITY_AT_PRECISION,
        RuleRiskFlag.DEATH_OR_INCAPACITY,
    )
    assert client.calls[0]["phase"] == "triage"
    rendered = "\n".join(client.messages[0])
    assert "Resolves Yes if the event happens." in rendered
    assert "yes_bid" not in rendered and "orderbook" not in rendered.split("Question:")[1]


async def test_triage_rejects_a_price_bearing_question_before_any_call() -> None:
    client = _TriageClient(_FLAGGED)
    leaked = _question(resolution_criteria="Kalshi traders give 62% chance this resolves Yes.")

    with pytest.raises(PriceLeakageError):
        await _engine(client).triage(leaked)

    assert client.calls == []


async def test_triage_re_asks_once_when_its_reason_leaks_a_price() -> None:
    leaky = TriageDraft(worth_forecasting=True, reason="Kalshi traders give 62% chance of Yes.")
    client = _TriageClient(leaky, _FLAGGED)

    verdict = await _engine(client).triage(_question())

    assert verdict.reason == _FLAGGED.reason
    assert [call.get("retry_reason") for call in client.calls] == [None, "blind_text_quarantine"]
    with pytest.raises(PriceLeakageError):
        await _engine(_TriageClient(leaky, leaky)).triage(_question())


async def test_a_triage_skip_stops_the_run_before_any_research() -> None:
    research = _CountingResearch()
    telemetry = InMemoryTelemetrySink()
    workflow = OracleWorkflow(
        market_client=_market_client(),
        research_engine=research,
        forecasting_engine=DeterministicForecastingEngine(),
        telemetry_sink=telemetry,
        profile=ForecastProfile(),
        triage_engine=_engine(_TriageClient(_SKIP)),
    )

    with pytest.raises(TriageRejectedError, match="live in-game outcome"):
        await workflow.run("KXABC-26DEC31-T1")

    assert research.plans == 0
    assert workflow.checkpoint.triage is not None
    assert not workflow.checkpoint.triage.worth_forecasting
    assert [event.stage_name for event in telemetry.events if event.status == "completed"][-1] == (
        "triage"
    )


async def test_a_lean_triaged_run_carries_the_blind_forecasts_through_every_phase() -> None:
    workflow = OracleWorkflow(
        market_client=_market_client(),
        research_engine=DeterministicResearchEngine(),
        forecasting_engine=DeterministicForecastingEngine(),
        profile=ForecastProfile.preset(ForecastStagePreset.LEAN),
        triage_engine=_engine(_TriageClient(_FLAGGED)),
    )

    result = await workflow.run("KXABC-26DEC31-T1")

    assert result.triage is not None and result.triage.rule_risk_flags
    assert result.critiques == ()
    blind = {forecast.agent_id: forecast.probability for forecast in result.blind_forecasts}
    for phase, forecasts in (
        (ForecastPhase.BLIND_REVISION, result.blind_revisions),
        (ForecastPhase.MARKET_AWARE, result.market_aware_revisions),
    ):
        assert {forecast.agent_id: forecast.probability for forecast in forecasts} == blind
        assert {forecast.phase for forecast in forecasts} == {phase}
        assert {forecast.generation_mode for forecast in forecasts} == {
            GenerationMode.DETERMINISTIC
        }
    assert result.final_aggregation.probability == result.raw_aggregation.probability


def test_a_triaged_profile_needs_a_triage_engine() -> None:
    with pytest.raises(ValueError, match="needs a triage engine"):
        OracleWorkflow(
            market_client=_market_client(),
            research_engine=DeterministicResearchEngine(),
            forecasting_engine=DeterministicForecastingEngine(),
            profile=ForecastProfile(),
        )


def test_rule_risk_flags_shrink_the_market_cap_through_the_multiplier() -> None:
    caps = RiskCaps()
    policy = ForecastPolicy()

    assert policy.market_cap_bps(caps, flagged=False) == 500
    assert policy.market_cap_bps(caps, flagged=True) == 100
    assert (
        ForecastPolicy(rule_risk_cap_multiplier_bps=5_000).market_cap_bps(caps, flagged=True) == 250
    )
