from __future__ import annotations

import json
import tomllib
from collections.abc import Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol, cast

from pydantic import Field

from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, RecommendationAction
from oracle.orchestration.workflow import ForecastRunResult
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    ShadowPolicyId,
    ShadowPolicyResult,
    TradeCandidate,
)


class EdgeAuditMarketSpec(OracleModel):
    ticker: str
    label: str | None = None
    domain: str | None = None
    series_ticker: str | None = None
    replacements: tuple[str, ...] = ()


class EdgeAuditExperimentConfig(OracleModel):
    experiment_id: str = "edge_audit_v1"
    output_dir: Path = Path("data/experiments/edge_audit_v1")
    min_valid_markets: int = Field(default=12, ge=1)
    markets: tuple[EdgeAuditMarketSpec, ...]


class EdgeAuditExperimentRecord(OracleModel):
    experiment_id: str
    requested_ticker: str
    market_ticker: str
    run_id: str
    label: str | None = None
    domain: str | None = None
    created_at: datetime
    raw_probability: float
    final_probability: float
    market_probability: float | None
    production_action: RecommendationAction
    primary_rejection_reason: EdgeAuditRejectionReason | None
    shadow_actions: dict[str, str]
    shadow_policies: tuple[ShadowPolicyResult, ...]
    trade_candidate: TradeCandidate | None = None
    recommendation_diagnostics: dict[str, JsonValue]


class EdgeAuditFailure(OracleModel):
    requested_ticker: str
    resolved_ticker: str | None = None
    error_type: str
    message: str


class EdgeAuditExperimentSummary(OracleModel):
    experiment_id: str
    output_path: Path
    valid_records: int
    failures: tuple[EdgeAuditFailure, ...]
    rejection_reason_counts: dict[str, int]
    production_action_counts: dict[str, int]
    shadow_action_counts: dict[str, dict[str, int]]
    trade_candidate_count: int
    trade_candidate_action_counts: dict[str, int]
    success: bool


class MarketListingClient(Protocol):
    async def get_markets_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        raise NotImplementedError


def load_edge_audit_config(path: Path) -> EdgeAuditExperimentConfig:
    with path.open("rb") as file:
        raw = tomllib.load(file)
    return EdgeAuditExperimentConfig.model_validate(raw)


async def resolve_edge_audit_ticker(
    spec: EdgeAuditMarketSpec,
    client: MarketListingClient,
) -> str:
    payload = await client.get_markets_payload(
        status="open",
        series_ticker=spec.series_ticker,
        limit=200,
    )
    open_tickers = _open_market_tickers(payload)
    preferred = (spec.ticker, *spec.replacements)
    for ticker in preferred:
        if ticker in open_tickers:
            return ticker
    executable = _first_executable_market(payload)
    if executable is not None:
        return executable
    if open_tickers:
        return open_tickers[0]
    return spec.ticker


def record_from_result(
    *,
    experiment_id: str,
    requested_ticker: str,
    run_id: str,
    result: ForecastRunResult,
    label: str | None = None,
    domain: str | None = None,
    created_at: datetime | None = None,
) -> EdgeAuditExperimentRecord:
    diagnostics = result.recommendation.diagnostics
    shadow_policies = _shadow_policy_results(diagnostics)
    return EdgeAuditExperimentRecord(
        experiment_id=experiment_id,
        requested_ticker=requested_ticker,
        market_ticker=result.question.market_ticker,
        run_id=run_id,
        label=label,
        domain=domain,
        created_at=created_at or utc_now(),
        raw_probability=result.raw_aggregation.probability,
        final_probability=result.final_aggregation.probability,
        market_probability=_market_probability(result),
        production_action=result.recommendation.action,
        primary_rejection_reason=_primary_rejection_reason(diagnostics),
        shadow_actions={
            policy.policy_id.value: policy.action.value for policy in shadow_policies
        },
        shadow_policies=shadow_policies,
        trade_candidate=_trade_candidate(diagnostics),
        recommendation_diagnostics=diagnostics,
    )


def write_jsonl_record(path: Path, record: EdgeAuditExperimentRecord) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(record.model_dump_json() + "\n")


def build_experiment_summary(
    *,
    experiment_id: str,
    output_path: Path,
    records: Sequence[EdgeAuditExperimentRecord],
    failures: Sequence[EdgeAuditFailure],
    min_valid_markets: int,
) -> EdgeAuditExperimentSummary:
    return EdgeAuditExperimentSummary(
        experiment_id=experiment_id,
        output_path=output_path,
        valid_records=len(records),
        failures=tuple(failures),
        rejection_reason_counts=_rejection_reason_counts(records),
        production_action_counts=_action_counts(
            record.production_action.value for record in records
        ),
        shadow_action_counts=_shadow_action_counts(records),
        trade_candidate_count=sum(1 for record in records if record.trade_candidate is not None),
        trade_candidate_action_counts=_candidate_action_counts(records),
        success=len(records) >= min_valid_markets and _no_edge_reasons_are_complete(records),
    )


def render_edge_audit_table(
    records: Sequence[EdgeAuditExperimentRecord],
    summary: EdgeAuditExperimentSummary,
) -> str:
    columns = [
        ("market", 28),
        ("raw", 7),
        ("final", 7),
        ("market", 7),
        ("action", 9),
        ("reason", 23),
        ("candidate", 16),
        ("pt edge", 8),
        ("shadow actions", 32),
    ]
    lines = [
        "EDGE AUDIT EXPERIMENT",
        "=" * 21,
        f"Experiment: {summary.experiment_id}",
        f"Records: {summary.valid_records} valid, {len(summary.failures)} failed",
        f"JSONL: {summary.output_path}",
        "",
        _table_row([name for name, _ in columns], [width for _, width in columns]),
        _table_row(["-" * width for _, width in columns], [width for _, width in columns]),
    ]
    for record in records:
        lines.append(
            _table_row(
                [
                    record.market_ticker,
                    _format_probability(record.raw_probability),
                    _format_probability(record.final_probability),
                    _format_probability(record.market_probability),
                    record.production_action.value,
                    (
                        record.primary_rejection_reason.value
                        if record.primary_rejection_reason is not None
                        else "ACTIONABLE"
                    ),
                    _candidate_action(record),
                    _candidate_point_edge(record),
                    _shadow_action_summary(record),
                ],
                [width for _, width in columns],
            )
        )
    lines.extend(
        [
            "",
            "NO EDGE rejection reasons:",
            _count_summary(summary.rejection_reason_counts),
            "",
            "Production actions:",
            _count_summary(summary.production_action_counts),
            "",
            "Shadow policy actions:",
            *_shadow_count_lines(summary.shadow_action_counts),
            "",
            "Trade candidates:",
            (
                f"{summary.trade_candidate_count} paper candidates; "
                f"{_count_summary(summary.trade_candidate_action_counts)}"
            ),
            *_candidate_rank_lines(records),
        ]
    )
    if summary.failures:
        lines.extend(["", "Failures:"])
        lines.extend(
            f"- {failure.requested_ticker}: {failure.error_type}: {failure.message}"
            for failure in summary.failures
        )
    return "\n".join(lines) + "\n"


def shadow_policy_return(
    policy: ShadowPolicyResult,
    *,
    outcome: bool,
    fee_per_contract: float = 0.0,
) -> float | None:
    if policy.action is RecommendationAction.NO_EDGE:
        return None
    if policy.executable_price is None:
        return None
    cost = policy.executable_price + fee_per_contract
    if policy.action is RecommendationAction.BUY_YES:
        return 1.0 - cost if outcome else -cost
    return 1.0 - cost if not outcome else -cost


def _open_market_tickers(payload: dict[str, JsonValue]) -> list[str]:
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return []
    tickers: list[str] = []
    for market in markets:
        if not isinstance(market, dict):
            continue
        ticker = market.get("ticker")
        if isinstance(ticker, str) and ticker:
            tickers.append(ticker)
    return tickers


def _first_executable_market(payload: dict[str, JsonValue]) -> str | None:
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return None
    for market in markets:
        if not isinstance(market, dict):
            continue
        ticker = market.get("ticker")
        if not isinstance(ticker, str) or not ticker:
            continue
        yes_ask = _probability_field(market, "yes_ask_dollars", "yes_ask")
        no_ask = _probability_field(market, "no_ask_dollars", "no_ask")
        yes_bid = _probability_field(market, "yes_bid_dollars", "yes_bid")
        no_bid = _probability_field(market, "no_bid_dollars", "no_bid")
        if (yes_ask is not None or no_ask is not None) and (
            yes_bid is not None or no_bid is not None
        ):
            return ticker
    return None


def _probability_field(payload: dict[Any, Any], *keys: str) -> float | None:
    for key in keys:
        value = payload.get(key)
        if isinstance(value, int | float):
            number = float(value)
        elif isinstance(value, str):
            try:
                number = float(value)
            except ValueError:
                continue
        else:
            continue
        if key.endswith("_dollars"):
            return number
        return number / 100.0 if number > 1.0 else number
    return None


def _market_probability(result: ForecastRunResult) -> float | None:
    reveal = result.market_reveal
    if reveal.yes_bid is not None and reveal.yes_ask is not None:
        return (reveal.yes_bid + reveal.yes_ask) / 2.0
    if reveal.yes_ask is not None:
        return reveal.yes_ask
    if reveal.yes_bid is not None:
        return reveal.yes_bid
    return None


def _shadow_policy_results(
    diagnostics: dict[str, JsonValue],
) -> tuple[ShadowPolicyResult, ...]:
    raw = diagnostics.get("shadow_policies")
    if not isinstance(raw, list):
        return ()
    policies: list[ShadowPolicyResult] = []
    for item in raw:
        if isinstance(item, dict):
            policies.append(ShadowPolicyResult.model_validate(item))
    return tuple(policies)


def _trade_candidate(diagnostics: dict[str, JsonValue]) -> TradeCandidate | None:
    raw = diagnostics.get("trade_candidate")
    if not isinstance(raw, dict):
        return None
    return TradeCandidate.model_validate(raw)


def _primary_rejection_reason(
    diagnostics: dict[str, JsonValue],
) -> EdgeAuditRejectionReason | None:
    audit = diagnostics.get("edge_audit")
    if not isinstance(audit, dict):
        return None
    raw_reason = audit.get("primary_rejection_reason")
    if not isinstance(raw_reason, str):
        return None
    return EdgeAuditRejectionReason(raw_reason)


def _rejection_reason_counts(records: Sequence[EdgeAuditExperimentRecord]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for record in records:
        if record.production_action is not RecommendationAction.NO_EDGE:
            continue
        reason = (
            record.primary_rejection_reason.value
            if record.primary_rejection_reason is not None
            else "MISSING_REASON"
        )
        counts[reason] = counts.get(reason, 0) + 1
    return dict(sorted(counts.items()))


def _shadow_action_counts(
    records: Sequence[EdgeAuditExperimentRecord],
) -> dict[str, dict[str, int]]:
    counts: dict[str, dict[str, int]] = {policy.value: {} for policy in ShadowPolicyId}
    for record in records:
        for policy_id, action in record.shadow_actions.items():
            policy_counts = counts.setdefault(policy_id, {})
            policy_counts[action] = policy_counts.get(action, 0) + 1
    return {
        policy_id: dict(sorted(policy_counts.items()))
        for policy_id, policy_counts in sorted(counts.items())
    }


def _candidate_action_counts(records: Sequence[EdgeAuditExperimentRecord]) -> dict[str, int]:
    return _action_counts(
        record.trade_candidate.action.value
        for record in records
        if record.trade_candidate is not None
    )


def _action_counts(actions: Iterable[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for action in actions:
        counts[action] = counts.get(action, 0) + 1
    return dict(sorted(counts.items()))


def _no_edge_reasons_are_complete(records: Sequence[EdgeAuditExperimentRecord]) -> bool:
    return all(
        record.production_action is not RecommendationAction.NO_EDGE
        or record.primary_rejection_reason is not None
        for record in records
    )


def _table_row(values: Sequence[str], widths: Sequence[int]) -> str:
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


def _candidate_action(record: EdgeAuditExperimentRecord) -> str:
    if record.trade_candidate is None:
        return "none"
    return f"TRADE CANDIDATE {record.trade_candidate.action.value}"


def _candidate_point_edge(record: EdgeAuditExperimentRecord) -> str:
    if record.trade_candidate is None:
        return "n/a"
    return _format_signed_probability(record.trade_candidate.point_edge)


def _shadow_action_summary(record: EdgeAuditExperimentRecord) -> str:
    labels = {
        ShadowPolicyId.CURRENT_CONSERVATIVE.value: "cur",
        ShadowPolicyId.POINT_EDGE_ONLY.value: "point",
        ShadowPolicyId.HALF_INTERVAL.value: "half",
        ShadowPolicyId.RAW_BLIND_ONLY.value: "raw",
        ShadowPolicyId.NO_DEPTH_ALLOWED.value: "depth",
    }
    parts = [
        f"{labels.get(policy_id, policy_id)}={action}"
        for policy_id, action in record.shadow_actions.items()
    ]
    return ", ".join(parts)


def _candidate_rank_lines(records: Sequence[EdgeAuditExperimentRecord]) -> list[str]:
    candidates = sorted(
        (record for record in records if record.trade_candidate is not None),
        key=lambda record: record.trade_candidate.point_edge
        if record.trade_candidate is not None
        else float("-inf"),
        reverse=True,
    )
    if not candidates:
        return ["- none"]
    lines: list[str] = []
    for index, record in enumerate(candidates[:10], start=1):
        candidate = record.trade_candidate
        if candidate is None:
            continue
        lines.append(
            "- "
            f"{index}. {record.market_ticker}: {candidate.action.value}, "
            f"point {_format_signed_probability(candidate.point_edge)}, "
            f"conservative {_format_signed_probability(candidate.conservative_edge)}, "
            f"shortfall {_format_probability(candidate.conservative_shortfall)}, "
            f"price {_format_probability(candidate.executable_price)}"
        )
    return lines


def _format_signed_probability(value: float) -> str:
    return f"{value:+.2%}"


def _count_summary(counts: dict[str, int]) -> str:
    if not counts:
        return "none"
    return ", ".join(f"{key}: {value}" for key, value in counts.items())


def _shadow_count_lines(counts: dict[str, dict[str, int]]) -> list[str]:
    if not counts:
        return ["- none"]
    return [
        f"- {policy_id}: {_count_summary(policy_counts)}"
        for policy_id, policy_counts in counts.items()
    ]


def json_payload(value: object) -> dict[str, JsonValue]:
    return cast(dict[str, JsonValue], json.loads(json.dumps(value, default=str)))
