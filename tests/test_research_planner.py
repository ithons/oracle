from __future__ import annotations

from pathlib import Path

from oracle.core.types import ForecastPhase
from oracle.market.schemas import ForecastQuestion
from oracle.research.planner import (
    DeterministicResearchPlanner,
    contextualized_research_question,
    expand_tool_domains_for_text,
)
from oracle.tools.registry import ToolRegistry


def test_deterministic_research_planner_includes_question_domain_tags() -> None:
    plan = DeterministicResearchPlanner().plan(
        ForecastQuestion(
            market_ticker="KXWEATHER-26JUN30-T1",
            title="Will Boston receive more than one inch of rain?",
            proposition="Will Boston receive more than one inch of rain?",
            resolution_criteria="Resolves from official weather station data.",
            settlement_sources=("Official weather station",),
            domain_tags=("weather",),
        )
    )

    assert all("weather" in task.tool_domains for task in plan.tasks)


def test_deterministic_base_rate_research_does_not_require_freshness() -> None:
    plan = DeterministicResearchPlanner().plan(
        ForecastQuestion(
            market_ticker="KXABC-26DEC31-T1",
            title="Will the event happen?",
            proposition="Will the event happen?",
            resolution_criteria="Resolves from the official event record.",
            settlement_sources=("Official record",),
        )
    )

    freshness_by_key = {
        task.dedup_key.rsplit(":", maxsplit=1)[-1]: task.freshness_required
        for task in plan.tasks
    }
    assert freshness_by_key["base_rates"] is False
    assert all(
        required
        for key, required in freshness_by_key.items()
        if key != "base_rates"
    )


def test_deterministic_research_planner_infers_specialized_domains() -> None:
    plan = DeterministicResearchPlanner().plan(
        ForecastQuestion(
            market_ticker="KXCOMPANY-26JUN30-T1",
            title="Will Apple report revenue above guidance?",
            proposition="Will Apple report revenue above guidance?",
            resolution_criteria="Resolves from company SEC filings.",
            settlement_sources=("SEC filings",),
        )
    )

    assert all("finance" in task.tool_domains for task in plan.tasks)
    assert all("web" in task.tool_domains for task in plan.tasks)


def test_deterministic_research_planner_preserves_market_context_in_queries() -> None:
    plan = DeterministicResearchPlanner().plan(
        ForecastQuestion(
            market_ticker="KXMENWORLDCUP-26-FR",
            title="Will France win the 2026 FIFA World Cup?",
            proposition="France wins the 2026 FIFA World Cup.",
            resolution_criteria="Resolves from FIFA tournament results.",
            settlement_sources=("FIFA",),
        )
    )

    assert all("France" in task.question for task in plan.tasks)
    assert all("FIFA World Cup" in task.question for task in plan.tasks)
    assert all("sports" in task.tool_domains for task in plan.tasks)


def test_expand_tool_domains_for_text_adds_specialized_domains() -> None:
    domains = expand_tool_domains_for_text(
        ("web",),
        "Find current FIFA World Cup evidence for France.",
    )

    assert domains == ("web", "news", "sports")


def test_expand_tool_domains_for_text_adds_political_background_domains() -> None:
    domains = expand_tool_domains_for_text(
        ("government",),
        "Find current evidence about Gavin Newsom as a 2028 presidential candidate.",
    )

    assert "government" in domains
    assert "news" in domains
    assert "wikipedia" in domains


def test_news_only_draft_retains_firecrawl_search_domain() -> None:
    domains = expand_tool_domains_for_text(
        ("news",),
        "Find the latest reporting about the event.",
    )
    registry = ToolRegistry.from_toml(Path("config/tools.toml"))

    selected = registry.allowed_for_domains(domains, ForecastPhase.BLIND)

    assert domains == ("web", "news")
    assert [spec.tool_id for spec in selected] == ["web_search"]


def test_expand_tool_domains_for_text_does_not_treat_generic_research_as_academic() -> None:
    domains = expand_tool_domains_for_text(
        ("web",),
        "Research base rates for a presidential election candidate.",
    )

    assert "academic" not in domains


def test_contextualized_research_question_keeps_person_market_resolution() -> None:
    question = ForecastQuestion(
        market_ticker="KXPRESPERSON-28-GNEWS",
        title="Who will win the next presidential election?",
        proposition=":: Democratic",
        resolution_criteria=(
            "If Gavin Newsom is the next person inaugurated as President for the "
            "term beginning in 2029, then the market resolves to Yes."
        ),
        settlement_sources=(),
    )

    text = contextualized_research_question("Find current campaign evidence.", question)

    assert "Gavin Newsom" in text
    assert "term beginning in 2029" in text


def test_domain_inference_matches_whole_words_only() -> None:
    domains = expand_tool_domains_for_text(
        ("web",),
        "Will Ukraine accept the budget constraint in the second quarter?",
    )

    assert domains == ("web",)
    assert "weather" in expand_tool_domains_for_text(("web",), "Heavy rains in NYC")
