from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import datetime

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import JsonValue
from oracle.evidence.schemas import EvidenceClaim, EvidenceGraph, Source
from oracle.forecasting.schemas import ForecastEstimate
from oracle.orchestration.workflow import ForecastRunResult


def render_markdown_report(result: ForecastRunResult) -> str:
    lines = [
        f"# Forecast: {result.question.title}",
        "",
        f"- Market: `{result.question.market_ticker}`",
        f"- Event: `{result.question.event_ticker or 'unknown'}`",
        f"- Category: {result.question.category or 'unknown'}",
        f"- Close time: {_format_optional(result.question.close_time)}",
        f"- Expected expiration: {_format_optional(result.question.expected_expiration_time)}",
        "",
        "## Resolution",
        "",
        result.question.resolution_criteria or "No resolution criteria were provided.",
        "",
        "Settlement sources: "
        + (
            ", ".join(result.question.settlement_sources)
            if result.question.settlement_sources
            else "none provided"
        ),
        "",
        "## Forecast Summary",
        "",
        "| Phase | Probability | Interval | Disagreement | Consensus |",
        "| --- | ---: | ---: | ---: | ---: |",
        _aggregation_row("Raw blind", result.raw_aggregation),
        _aggregation_row("Final", result.final_aggregation),
        "",
        "## Market Reveal",
        "",
        "| YES bid | YES ask | NO bid | NO ask | Spread | Depth | Staleness |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        (
            f"| {_format_probability(result.market_reveal.yes_bid)} "
            f"| {_format_probability(result.market_reveal.yes_ask)} "
            f"| {_format_probability(result.market_reveal.no_bid)} "
            f"| {_format_probability(result.market_reveal.no_ask)} "
            f"| {_format_probability(result.market_reveal.spread)} "
            f"| {_format_number(result.market_reveal.depth)} "
            f"| {_format_number(result.market_reveal.staleness_seconds)}s |"
        ),
        "",
        "## Recommendation",
        "",
        f"- Action: {result.recommendation.action.value}",
        f"- Executable price: {_format_probability(result.recommendation.executable_price)}",
        f"- Expected edge: {_format_signed_probability(result.recommendation.expected_edge)}",
        (
            "- Conservative edge: "
            f"{_format_signed_probability(result.recommendation.conservative_edge)}"
        ),
        f"- Confidence: {_format_probability(result.recommendation.confidence)}",
        f"- Liquidity: {result.recommendation.liquidity_note or 'not specified'}",
        "",
        "Diagnostics: " + _format_json(result.recommendation.diagnostics),
        "",
        "## Forecaster Summaries",
        "",
        "| Agent | Role | Phase | Probability | Interval | Confidence | Summary |",
        "| --- | --- | --- | ---: | ---: | ---: | --- |",
        *_forecast_rows(result.market_aware_revisions),
        "",
        "## Evidence",
        "",
        *_evidence_section(result.evidence),
        "",
        "## Key Uncertainties",
        "",
        *_unique_bullets(
            uncertainty
            for forecast in result.market_aware_revisions
            for uncertainty in forecast.key_uncertainties
        ),
        "",
        "## Failure Modes",
        "",
        *_unique_bullets(
            failure_mode
            for forecast in result.market_aware_revisions
            for failure_mode in forecast.failure_modes
        ),
    ]
    return "\n".join(lines) + "\n"


def _aggregation_row(label: str, aggregation: AggregationResult) -> str:
    return (
        f"| {label} | {_format_probability(aggregation.probability)} "
        f"| {_format_interval(aggregation.interval_lower, aggregation.interval_upper)} "
        f"| {_format_probability(aggregation.disagreement)} "
        f"| {_format_probability(aggregation.consensus_level)} |"
    )


def _forecast_rows(forecasts: tuple[ForecastEstimate, ...]) -> list[str]:
    if not forecasts:
        return ["| none | none | none | n/a | n/a | n/a | No forecasts returned. |"]
    return [
        (
            f"| {_escape_cell(forecast.agent_id)} "
            f"| {_escape_cell(forecast.role.value)} "
            f"| {_escape_cell(forecast.phase.value)} "
            f"| {_format_probability(forecast.probability)} "
            f"| {_format_interval(forecast.interval_lower, forecast.interval_upper)} "
            f"| {_format_probability(forecast.confidence)} "
            f"| {_escape_cell(forecast.reasoning_summary)} |"
        )
        for forecast in forecasts
    ]


def _evidence_section(graph: EvidenceGraph) -> list[str]:
    lines = [
        "| Claim | Stance | Importance | Confidence | Source |",
        "| --- | --- | ---: | ---: | --- |",
    ]
    source_by_id = {source.source_id: source for source in graph.sources}
    claims = sorted(graph.claims, key=lambda claim: claim.importance, reverse=True)[:8]
    if not claims:
        lines.append("| No evidence claims were extracted. | n/a | n/a | n/a | n/a |")
    else:
        lines.extend(_evidence_row(claim, source_by_id.get(claim.source_id)) for claim in claims)
    lines.extend(
        [
            "",
            "## Sources",
            "",
            "| Source | Publisher | Credibility | URI |",
            "| --- | --- | ---: | --- |",
        ]
    )
    if not graph.sources:
        lines.append("| none | n/a | n/a | n/a |")
    else:
        lines.extend(_source_row(source) for source in graph.sources[:12])
    return lines


def _evidence_row(claim: EvidenceClaim, source: Source | None) -> str:
    source_label = (
        source.title or source.publisher or source.source_id if source else claim.source_id
    )
    return (
        f"| {_escape_cell(claim.text)} "
        f"| {_escape_cell(claim.stance.value)} "
        f"| {_format_probability(claim.importance)} "
        f"| {_format_probability(claim.confidence)} "
        f"| {_escape_cell(source_label)} |"
    )


def _source_row(source: Source) -> str:
    return (
        f"| {_escape_cell(source.source_id)} "
        f"| {_escape_cell(source.publisher or 'unknown')} "
        f"| {_format_probability(source.credibility)} "
        f"| {_escape_cell(source.uri)} |"
    )


def _unique_bullets(items: Iterable[object]) -> list[str]:
    unique = sorted({str(item) for item in items if str(item)})
    if not unique:
        return ["- None returned."]
    return [f"- {item}" for item in unique]


def _format_interval(lower: float, upper: float) -> str:
    return f"{_format_probability(lower)} to {_format_probability(upper)}"


def _format_probability(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.1%}"


def _format_signed_probability(value: float) -> str:
    return f"{value:+.2%}"


def _format_number(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.2f}"


def _format_optional(value: datetime | None) -> str:
    if value is None:
        return "unknown"
    return value.isoformat()


def _format_json(value: dict[str, JsonValue]) -> str:
    if not value:
        return "{}"
    return f"`{_escape_cell(json.dumps(value, sort_keys=True))}`"


def _escape_cell(value: object) -> str:
    return str(value).replace("\n", " ").replace("|", "\\|")
