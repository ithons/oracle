from __future__ import annotations

from oracle.market.schemas import ForecastQuestion
from oracle.research.planner import DeterministicResearchPlanner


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
