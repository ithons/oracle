from __future__ import annotations

from oracle.core.hashing import sha256_text
from oracle.market.schemas import ForecastQuestion
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority

BASE_TOOL_DOMAINS = ("web", "api", "python")

DOMAIN_KEYWORDS = {
    "weather": (
        "weather",
        "temperature",
        "precipitation",
        "rain",
        "snow",
        "hurricane",
        "storm",
        "climate",
    ),
    "sports": (
        "sports",
        "football",
        "basketball",
        "baseball",
        "soccer",
        "nfl",
        "nba",
        "mlb",
        "nhl",
        "epl",
    ),
    "finance": (
        "earnings",
        "revenue",
        "company",
        "sec",
        "filing",
        "ipo",
        "merger",
        "financial",
    ),
    "government": (
        "government",
        "federal",
        "regulation",
        "regulatory",
        "law",
        "court",
        "agency",
        "election",
    ),
    "academic": (
        "science",
        "research",
        "paper",
        "study",
        "clinical",
        "technology",
        "artificial intelligence",
    ),
}


class DeterministicResearchPlanner:
    def plan(self, question: ForecastQuestion) -> ResearchPlan:
        tool_domains = _tool_domains(question)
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
                tool_domains=tool_domains,
                dedup_key=f"{question.market_ticker}:{key}",
            )
            for key, priority, text in task_texts
        )
        return ResearchPlan(
            market_ticker=question.market_ticker,
            tasks=tasks,
            notes=("Deterministic bootstrap plan. LLM planner can replace this component.",),
        )


def _tool_domains(question: ForecastQuestion) -> tuple[str, ...]:
    inferred = set(question.domain_tags)
    searchable_text = " ".join(
        part
        for part in (
            question.title,
            question.proposition,
            question.resolution_criteria,
            question.category,
            " ".join(question.domain_tags),
        )
        if part
    ).lower()
    for domain, keywords in DOMAIN_KEYWORDS.items():
        if any(keyword in searchable_text for keyword in keywords):
            inferred.add(domain)
    return (*BASE_TOOL_DOMAINS, *tuple(sorted(inferred - set(BASE_TOOL_DOMAINS))))
