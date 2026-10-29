from __future__ import annotations

import re

from oracle.core.hashing import sha256_text
from oracle.research.schemas import ResearchPlan, ResearchTask, SourcePriority
from oracle.venue.kalshi.schemas import ForecastQuestion

BASE_TOOL_DOMAINS = ("web",)

DOMAIN_KEYWORDS = {
    "news": (
        "news",
        "current",
        "freshest",
        "latest",
        "recent",
        "campaign",
        "election",
        "primary",
        "candidate",
        "world cup",
        "fifa",
    ),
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
        "world cup",
        "fifa",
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
        "president",
        "presidential",
        "candidate",
        "campaign",
        "primary",
    ),
    "wikipedia": (
        "wikipedia",
        "background",
        "biography",
        "person",
        "president",
        "presidential",
        "candidate",
        "campaign",
        "gavin newsom",
    ),
    "academic": (
        "science",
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
                question=_task_question(text, question),
                priority=priority,
                tool_domains=tool_domains,
                freshness_required=key != "base_rates",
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
    inferred.update(_domains_for_text(searchable_text))
    return (*BASE_TOOL_DOMAINS, *tuple(sorted(inferred - set(BASE_TOOL_DOMAINS))))


def expand_tool_domains_for_text(
    tool_domains: tuple[str, ...],
    text: str,
) -> tuple[str, ...]:
    existing = tuple(dict.fromkeys(domain.strip().lower() for domain in tool_domains if domain))
    base = tuple(dict.fromkeys((*BASE_TOOL_DOMAINS, *existing)))
    inferred = _domains_for_text(text.lower())
    return (*base, *tuple(sorted(inferred - set(base))))


def _keyword_pattern(keywords: tuple[str, ...]) -> re.Pattern[str]:
    alternatives = "|".join(re.escape(keyword) for keyword in keywords)
    # Whole words only, so "rain" never matches "Ukraine"; plurals still count.
    return re.compile(rf"\b(?:{alternatives})(?:e?s)?\b")


_DOMAIN_PATTERNS = {
    domain: _keyword_pattern(keywords) for domain, keywords in DOMAIN_KEYWORDS.items()
}


def _domains_for_text(text: str) -> set[str]:
    return {domain for domain, pattern in _DOMAIN_PATTERNS.items() if pattern.search(text)}


def _task_question(text: str, question: ForecastQuestion) -> str:
    return contextualized_research_question(text, question)


def contextualized_research_question(text: str, question: ForecastQuestion) -> str:
    normalized = text.lower()
    context_parts = (
        question.title,
        question.proposition,
        question.resolution_criteria,
    )
    missing_context = tuple(
        part for part in context_parts if part and part.lower() not in normalized
    )
    if not missing_context:
        return text
    return (
        f"{text} Market title: {question.title}. "
        f"Proposition: {question.proposition}. "
        f"Resolution criteria: {question.resolution_criteria}"
    )
