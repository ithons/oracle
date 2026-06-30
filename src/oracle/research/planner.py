from __future__ import annotations

from oracle.core.hashing import sha256_text
from oracle.market.schemas import ForecastQuestion
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority


class DeterministicResearchPlanner:
    def plan(self, question: ForecastQuestion) -> ResearchPlan:
        task_texts = (
            (
                "resolution",
                SourcePriority.PRIMARY,
                "Find authoritative settlement criteria and resolution source details.",
            ),
            (
                "base_rates",
                SourcePriority.SECONDARY,
                "Find historical base rates for closely comparable events.",
            ),
            (
                "current_state",
                SourcePriority.PRIMARY,
                "Find the freshest direct evidence about the current state of the event.",
            ),
            (
                "counterevidence",
                SourcePriority.SECONDARY,
                "Find plausible reasons the market proposition could fail.",
            ),
        )
        tasks = tuple(
            ResearchTask(
                task_id=sha256_text(f"{question.market_ticker}:{key}")[:16],
                question=text,
                priority=priority,
                tool_domains=("web", "api", "python"),
                dedup_key=f"{question.market_ticker}:{key}",
            )
            for key, priority, text in task_texts
        )
        return ResearchPlan(
            market_ticker=question.market_ticker,
            tasks=tasks,
            notes=("Deterministic bootstrap plan. LLM planner can replace this component.",),
        )
