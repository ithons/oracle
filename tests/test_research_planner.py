from __future__ import annotations

from oracle.market.schemas import ForecastQuestion
from oracle.research.planner import DeterministicResearchPlanner, expand_tool_domains_for_text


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

    assert domains == ("web", "sports")
