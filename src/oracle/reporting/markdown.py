from __future__ import annotations

import json
import textwrap
from collections.abc import Iterable, Sequence
from datetime import datetime
from urllib.parse import urlparse

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import JsonValue
from oracle.evidence.schemas import EvidenceClaim, EvidenceGraph, Source
from oracle.forecasting.schemas import ForecastEstimate
from oracle.orchestration.workflow import ForecastRunResult


def render_terminal_report(result: ForecastRunResult, *, width: int = 100) -> str:
    width = max(72, width)
    lines: list[str] = [
        "ORACLE FORECAST",
        "=" * 15,
        f"Market: {result.question.market_ticker}",
        f"Title:  {result.question.title}",
        f"Event:  {result.question.event_ticker or 'unknown'}",
        f"Close:  {_format_optional(result.question.close_time)}",
        f"Settle: {_format_optional(result.question.expected_expiration_time)}",
        "",
        "PROBABILITY",
        "-" * 11,
        _summary_line("Raw blind", result.raw_aggregation),
        _summary_line("Final", result.final_aggregation),
        "",
        "MARKET",
        "-" * 6,
        (
            f"YES {_format_probability(result.market_reveal.yes_bid)} bid / "
            f"{_format_probability(result.market_reveal.yes_ask)} ask"
        ),
        (
            f"NO  {_format_probability(result.market_reveal.no_bid)} bid / "
            f"{_format_probability(result.market_reveal.no_ask)} ask"
        ),
        (
            f"Spread {_format_probability(result.market_reveal.spread)} | "
            f"Depth {_format_number(result.market_reveal.depth)} | "
            f"Staleness {_format_number(result.market_reveal.staleness_seconds)}s"
        ),
        "",
        "PRODUCTION RECOMMENDATION",
        "-" * 25,
        f"Action: {result.recommendation.action.value}",
        f"Executable price: {_format_probability(result.recommendation.executable_price)}",
        f"Expected edge: {_format_signed_probability(result.recommendation.expected_edge)}",
        f"Conservative edge: {_format_signed_probability(result.recommendation.conservative_edge)}",
        f"Confidence: {_format_probability(result.recommendation.confidence)}",
        f"Liquidity: {result.recommendation.liquidity_note or 'not specified'}",
        *_paper_candidate_lines(result.recommendation.diagnostics),
        *_edge_audit_lines(result.recommendation.diagnostics),
        "",
        "RESEARCH",
        "-" * 8,
        _research_quality_line(result),
        *_wrapped_text(
            _tool_summary_line(result),
            width=width,
            initial_indent="",
            subsequent_indent="  ",
        ),
        "",
        "AGENTS",
        "-" * 6,
    ]
    blind_by_agent = {forecast.agent_id: forecast for forecast in result.blind_revisions}
    for forecast in result.market_aware_revisions:
        lines.extend(
            _forecast_transition_block(
                forecast,
                blind_forecast=blind_by_agent.get(forecast.agent_id),
                width=width,
            )
        )
    lines.extend(
        [
            "",
            "CRITIQUE THEMES",
            "-" * 15,
            *_critique_blocks(result, width=width),
            "",
            "EVIDENCE",
            "-" * 8,
            *_evidence_blocks(result.evidence, width=width),
            "",
            "SOURCES",
            "-" * 7,
            *_source_blocks(result.evidence, width=width),
            "",
            "KEY UNCERTAINTIES",
            "-" * 17,
            *_wrapped_bullets(
                _limited_unique(
                    uncertainty
                    for forecast in result.market_aware_revisions
                    for uncertainty in forecast.key_uncertainties
                ),
                width=width,
            ),
            "",
            "FAILURE MODES",
            "-" * 13,
            *_wrapped_bullets(
                _limited_unique(
                    failure_mode
                    for forecast in result.market_aware_revisions
                    for failure_mode in forecast.failure_modes
                ),
                width=width,
            ),
        ]
    )
    return "\n".join(lines) + "\n"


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


def _summary_line(label: str, aggregation: AggregationResult) -> str:
    return (
        f"{label}: {_format_probability(aggregation.probability)} "
        f"[{_format_interval(aggregation.interval_lower, aggregation.interval_upper)}], "
        f"disagreement {_format_probability(aggregation.disagreement)}, "
        f"consensus {_format_probability(aggregation.consensus_level)}"
    )


def _aggregation_row(label: str, aggregation: AggregationResult) -> str:
    return (
        f"| {label} | {_format_probability(aggregation.probability)} "
        f"| {_format_interval(aggregation.interval_lower, aggregation.interval_upper)} "
        f"| {_format_probability(aggregation.disagreement)} "
        f"| {_format_probability(aggregation.consensus_level)} |"
    )


def _research_quality_line(result: ForecastRunResult) -> str:
    succeeded = sum(1 for tool_result in result.tool_results if tool_result.succeeded)
    total = len(result.tool_results)
    return (
        f"{len(result.evidence.claims)} claims, {len(result.evidence.sources)} sources, "
        f"{succeeded}/{total} tool calls succeeded"
    )


def _tool_summary_line(result: ForecastRunResult) -> str:
    if not result.tool_results:
        return "Tools: none recorded"
    counts: dict[str, dict[str, int]] = {}
    for tool_result in result.tool_results:
        tool_id = tool_result.request.tool_id
        count = counts.setdefault(tool_id, {"calls": 0, "ok": 0, "docs": 0})
        count["calls"] += 1
        if tool_result.succeeded:
            count["ok"] += 1
        count["docs"] += len(tool_result.payload.documents)
    parts = [
        f"{tool_id} {values['ok']}/{values['calls']} ok, {values['docs']} docs"
        for tool_id, values in sorted(counts.items())
    ]
    return "Tools: " + "; ".join(parts)


def _edge_audit_lines(diagnostics: dict[str, JsonValue]) -> list[str]:
    audit = diagnostics.get("edge_audit")
    if not isinstance(audit, dict):
        return []
    primary_reason = audit.get("primary_rejection_reason")
    primary_side = audit.get("primary_blocked_side")
    lines = ["", "EDGE DETAILS", "-" * 12]
    if isinstance(primary_reason, str):
        lines.append(
            "NO EDGE because: "
            + _friendly_rejection_reason(primary_reason)
            + (f" {primary_side}" if isinstance(primary_side, str) else "")
        )
    else:
        lines.append("NO EDGE because: not applicable, production found an actionable edge")
    yes = audit.get("yes")
    no = audit.get("no")
    if isinstance(yes, dict):
        lines.append(_side_audit_line("YES", yes))
    if isinstance(no, dict):
        lines.append(_side_audit_line("NO", no))
    return lines


def _paper_candidate_lines(diagnostics: dict[str, JsonValue]) -> list[str]:
    candidate = diagnostics.get("trade_candidate")
    lines = ["", "PAPER CANDIDATES", "-" * 16]
    if not isinstance(candidate, dict):
        lines.append("None.")
        return lines
    lines.append(_trade_candidate_line(candidate))
    return lines


def _trade_candidate_line(candidate: dict[str, JsonValue]) -> str:
    action = candidate.get("action")
    point_edge = _format_optional_signed_probability(candidate.get("point_edge"))
    conservative_edge = _format_optional_signed_probability(candidate.get("conservative_edge"))
    shortfall = _format_optional_probability(candidate.get("conservative_shortfall"))
    price = _format_optional_probability(candidate.get("executable_price"))
    if not isinstance(action, str):
        action = "unknown"
    return (
        f"TRADE CANDIDATE: {action} paper only, point edge {point_edge}, "
        f"conservative edge {conservative_edge}, shortfall {shortfall}, price {price}"
    )


def _side_audit_line(label: str, audit: dict[str, JsonValue]) -> str:
    return (
        f"{label}: point edge {_format_optional_signed_probability(audit.get('expected_edge'))}, "
        "conservative edge "
        f"{_format_optional_signed_probability(audit.get('conservative_edge'))}, "
        "break-even "
        f"{_format_optional_probability(audit.get('break_even_probability'))}, "
        "actionable "
        f"{_format_optional_probability(audit.get('actionable_probability'))}"
    )


def _shadow_policy_line(policies: Sequence[JsonValue]) -> str:
    parts: list[str] = []
    for item in policies:
        if not isinstance(item, dict):
            continue
        policy_id = item.get("policy_id")
        action = item.get("action")
        if isinstance(policy_id, str) and isinstance(action, str):
            parts.append(f"{_short_policy_id(policy_id)}={action}")
    return ", ".join(parts) if parts else "none recorded"


def _friendly_rejection_reason(reason: str) -> str:
    labels = {
        "NO_BELIEF_EDGE": "no belief edge",
        "UNCERTAINTY_BLOCKED": "uncertainty blocked",
        "SPREAD_FEE_BLOCKED": "spread or fee blocked",
        "LIQUIDITY_BLOCKED": "liquidity blocked",
        "MISSING_EXECUTABLE_PRICE": "missing executable price",
        "MARKET_PULL_COLLAPSED_EDGE": "market pull collapsed edge",
    }
    return labels.get(reason, reason.lower().replace("_", " "))


def _short_policy_id(policy_id: str) -> str:
    labels = {
        "current_conservative": "current",
        "point_edge_only": "point",
        "half_interval": "half",
        "raw_blind_only": "raw",
        "no_depth_allowed": "no-depth",
    }
    return labels.get(policy_id, policy_id)


def _forecast_transition_block(
    forecast: ForecastEstimate,
    *,
    blind_forecast: ForecastEstimate | None,
    width: int,
) -> list[str]:
    if blind_forecast is None:
        movement = _format_probability(forecast.probability)
    else:
        delta = forecast.probability - blind_forecast.probability
        movement = (
            f"blind {_format_probability(blind_forecast.probability)} -> "
            f"final {_format_probability(forecast.probability)} "
            f"({_format_signed_probability(delta)})"
        )
    header = (
        f"- {forecast.agent_id} ({forecast.role.value}): "
        f"{movement}, "
        f"[{_format_interval(forecast.interval_lower, forecast.interval_upper)}], "
        f"confidence {_format_probability(forecast.confidence)}"
    )
    return [
        header,
        *_wrapped_text(
            _shorten(forecast.reasoning_summary, 360),
            width=width,
            initial_indent="  ",
            subsequent_indent="  ",
        ),
    ]


def _critique_blocks(result: ForecastRunResult, *, width: int) -> list[str]:
    if not result.critiques:
        return ["- No critiques returned."]
    forecast_by_id = {forecast.forecast_id: forecast for forecast in result.blind_forecasts}
    lines: list[str] = []
    for critique in result.critiques[:6]:
        target = forecast_by_id.get(critique.target_forecast_id)
        target_label = target.agent_id if target is not None else critique.target_forecast_id
        issues = "; ".join(critique.issues[:2]) or "No issue text returned."
        revision = (
            f" Recommended revision: {critique.recommended_revision}"
            if critique.recommended_revision
            else ""
        )
        text = (
            f"{target_label}: {issues}{revision} "
            f"Overconfidence risk {_format_probability(critique.overconfidence_risk)}, "
            f"rules risk {_format_probability(critique.settlement_rule_risk)}."
        )
        lines.extend(_wrapped_bullet(text, width=width))
    return lines


def _evidence_blocks(graph: EvidenceGraph, *, width: int) -> list[str]:
    source_by_id = {source.source_id: source for source in graph.sources}
    claims = sorted(graph.claims, key=lambda claim: claim.importance, reverse=True)[:8]
    if not claims:
        return ["- No evidence claims were extracted."]
    lines: list[str] = []
    for claim in claims:
        source = source_by_id.get(claim.source_id)
        source_label = (
            source.title or source.publisher or source.source_id
            if source
            else claim.source_id
        )
        text = (
            f"{claim.text} "
            f"({claim.stance.value}, importance {_format_probability(claim.importance)}, "
            f"confidence {_format_probability(claim.confidence)}, source {source_label})"
        )
        lines.extend(_wrapped_bullet(text, width=width))
    return lines


def _source_blocks(graph: EvidenceGraph, *, width: int) -> list[str]:
    if not graph.sources:
        return ["- No sources returned."]
    lines: list[str] = []
    for source in graph.sources[:12]:
        text = (
            f"{source.publisher or 'unknown'} | credibility "
            f"{_format_probability(source.credibility)} | "
            f"{source.title or 'untitled'} | {_compact_uri(source.uri)}"
        )
        lines.extend(_wrapped_bullet(text, width=width))
    return lines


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


def _format_optional_signed_probability(value: object) -> str:
    if not isinstance(value, int | float):
        return "n/a"
    return f"{float(value):+.2%}"


def _format_optional_probability(value: object) -> str:
    if not isinstance(value, int | float):
        return "n/a"
    return _format_probability(float(value))


def _format_number(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.2f}"


def _format_optional(value: datetime | None) -> str:
    if value is None:
        return "unknown"
    return value.isoformat()


def _compact_uri(uri: str, *, limit: int = 72) -> str:
    parsed = urlparse(uri)
    if parsed.netloc == "news.google.com":
        return "news.google.com/rss article"
    compact = (
        f"{parsed.netloc}{parsed.path}" if parsed.scheme and parsed.netloc else uri.strip()
    )
    compact = compact.rstrip("/") or uri.strip()
    if len(compact) <= limit:
        return compact
    return textwrap.shorten(compact, width=limit, placeholder="...")


def _format_json(value: dict[str, JsonValue]) -> str:
    if not value:
        return "{}"
    return f"`{_escape_cell(json.dumps(value, sort_keys=True))}`"


def _escape_cell(value: object) -> str:
    return str(value).replace("\n", " ").replace("|", "\\|")


def _limited_unique(items: Iterable[object], *, limit: int = 8) -> list[str]:
    unique: dict[str, str] = {}
    for item in items:
        value = " ".join(str(item).split())
        if not value:
            continue
        key = value.lower().rstrip(".")
        unique.setdefault(key, value)
    return sorted(unique.values())[:limit]


def _wrapped_bullets(items: Iterable[str], *, width: int) -> list[str]:
    values = list(items)
    if not values:
        return ["- None returned."]
    lines: list[str] = []
    for value in values:
        lines.extend(_wrapped_bullet(value, width=width))
    return lines


def _wrapped_bullet(value: str, *, width: int) -> list[str]:
    return _wrapped_text(
        value,
        width=width,
        initial_indent="- ",
        subsequent_indent="  ",
    )


def _wrapped_text(
    value: str,
    *,
    width: int,
    initial_indent: str,
    subsequent_indent: str,
) -> list[str]:
    return textwrap.wrap(
        value,
        width=width,
        initial_indent=initial_indent,
        subsequent_indent=subsequent_indent,
        break_long_words=False,
        break_on_hyphens=False,
    ) or [initial_indent.rstrip()]


def _shorten(value: str, limit: int) -> str:
    normalized = " ".join(value.split())
    if len(normalized) <= limit:
        return normalized
    return textwrap.shorten(normalized, width=limit, placeholder="...")
