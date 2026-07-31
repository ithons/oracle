from __future__ import annotations

from collections import Counter
from collections.abc import Sequence

from oracle.evaluation.policy import (
    TRADE_CANDIDATE_POLICY_ID,
    PolicyDecisionEvaluation,
    PolicyPerformanceSummary,
)
from oracle.recommendation.schemas import EdgeAuditRejectionReason


def render_policy_report(
    summaries: Sequence[PolicyPerformanceSummary],
    evaluations: Sequence[PolicyDecisionEvaluation],
) -> str:
    lines = [
        "POLICY REPORT",
        "=" * 13,
        "",
        "POLICY REPLAY",
        "-" * 13,
        "Counterfactual one-contract quote returns. Oracle does not observe fills.",
        "",
    ]
    if not summaries:
        lines.append("No policy decisions have been recorded.")
        return "\n".join(lines) + "\n"
    columns = [
        ("policy", 24),
        ("dec", 5),
        ("res", 5),
        ("act", 5),
        ("act rate", 8),
        ("hit", 7),
        ("ret/cost", 8),
        ("quote ret", 9),
        ("drawdown", 9),
        ("avg edge", 9),
    ]
    widths = [width for _, width in columns]
    lines.append(_row([name for name, _ in columns], widths))
    lines.append(_row(["-" * width for _, width in columns], widths))
    for summary in sorted(summaries, key=_summary_sort_key):
        lines.append(
            _row(
                [
                    summary.policy_id,
                    str(summary.decision_count),
                    str(summary.resolved_count),
                    str(summary.action_count),
                    _format_probability(summary.action_rate),
                    _format_probability(summary.hit_rate),
                    _format_signed(summary.return_on_cost),
                    _format_signed(summary.total_return),
                    _format_number(summary.max_drawdown),
                    _format_signed(summary.average_expected_edge),
                ],
                widths,
            )
        )
    lines.extend(
        [
            "",
            "UNCERTAINTY-BLOCKED ACTIONS",
            "-" * 27,
            *_uncertainty_blocked_lines(evaluations),
            "",
            "PAPER CANDIDATES",
            "-" * 16,
            *_paper_candidate_lines(evaluations),
        ]
    )
    return "\n".join(lines) + "\n"


def _uncertainty_blocked_lines(
    evaluations: Sequence[PolicyDecisionEvaluation],
) -> list[str]:
    blocked = [
        evaluation
        for evaluation in evaluations
        if evaluation.primary_rejection_reason is EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED
        and evaluation.realized_return is not None
    ]
    if not blocked:
        return ["No resolved uncertainty-blocked actions yet."]
    by_policy: dict[str, list[PolicyDecisionEvaluation]] = {}
    for evaluation in blocked:
        by_policy.setdefault(evaluation.policy_id, []).append(evaluation)
    lines: list[str] = []
    for policy_id, rows in sorted(by_policy.items()):
        returns = [row.realized_return for row in rows if row.realized_return is not None]
        wins = sum(1 for row in rows if row.hit is True)
        quote_cost = sum((row.executable_price or 0.0) + row.fee_per_contract for row in rows)
        lines.append(
            "- "
            f"{policy_id}: {len(rows)} actions, {wins} wins, "
            f"quote return {_format_signed(sum(returns))}, "
            f"return/cost {_format_signed(_ratio(sum(returns), quote_cost))}"
        )
    return lines


def _paper_candidate_lines(
    evaluations: Sequence[PolicyDecisionEvaluation],
) -> list[str]:
    candidates = [
        evaluation
        for evaluation in evaluations
        if evaluation.policy_id == TRADE_CANDIDATE_POLICY_ID
        and evaluation.realized_return is not None
    ]
    if not candidates:
        return ["No resolved paper candidates yet."]
    actions = Counter(evaluation.action.value for evaluation in candidates)
    returns = [
        evaluation.realized_return
        for evaluation in candidates
        if evaluation.realized_return is not None
    ]
    wins = sum(1 for evaluation in candidates if evaluation.hit is True)
    quote_cost = sum(
        (evaluation.executable_price or 0.0) + evaluation.fee_per_contract
        for evaluation in candidates
    )
    return [
        (
            f"{len(candidates)} resolved candidates, {wins} wins, "
            f"quote return {_format_signed(sum(returns))}, "
            f"return/cost {_format_signed(_ratio(sum(returns), quote_cost))}"
        ),
        "Actions: " + ", ".join(f"{action}: {count}" for action, count in sorted(actions.items())),
    ]


def _summary_sort_key(summary: PolicyPerformanceSummary) -> tuple[int, float, str]:
    unresolved_rank = 1 if summary.resolved_count == 0 else 0
    return_on_cost = (
        summary.return_on_cost if summary.return_on_cost is not None else float("-inf")
    )
    return unresolved_rank, -return_on_cost, summary.policy_id


def _row(values: Sequence[str], widths: Sequence[int]) -> str:
    return "  ".join(_fit(value, width) for value, width in zip(values, widths, strict=True))


def _fit(value: object, width: int) -> str:
    text = str(value)
    if len(text) <= width:
        return text.ljust(width)
    return text[: max(0, width - 3)] + "..."


def _format_probability(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:.1%}"


def _format_signed(value: float | None) -> str:
    if value is None:
        return "n/a"
    return f"{value:+.2%}"


def _format_number(value: float) -> str:
    return f"{value:.2f}"


def _ratio(numerator: float, denominator: float) -> float | None:
    if denominator == 0:
        return None
    return numerator / denominator
