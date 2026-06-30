from __future__ import annotations

from oracle.orchestration.workflow import ForecastRunResult


def render_markdown_report(result: ForecastRunResult) -> str:
    recommendation = result.recommendation
    lines = [
        f"# Forecast: {result.question.title}",
        "",
        f"- Market: `{result.question.market_ticker}`",
        f"- Raw blind probability: {result.raw_aggregation.probability:.1%}",
        f"- Final probability: {result.final_aggregation.probability:.1%}",
        f"- Recommendation: {recommendation.action.value}",
        f"- Expected edge: {recommendation.expected_edge:.2%}",
        f"- Conservative edge: {recommendation.conservative_edge:.2%}",
        "",
        "## Key Uncertainties",
    ]
    uncertainties = {
        uncertainty
        for forecast in result.market_aware_revisions
        for uncertainty in forecast.key_uncertainties
    }
    if uncertainties:
        lines.extend(f"- {uncertainty}" for uncertainty in sorted(uncertainties))
    else:
        lines.append("- No explicit uncertainties were returned.")
    return "\n".join(lines) + "\n"
