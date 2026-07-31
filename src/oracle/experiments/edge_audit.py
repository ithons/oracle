from __future__ import annotations

import asyncio
import json
import tomllib
from collections.abc import Callable, Iterable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Annotated, Literal, Protocol, cast

from pydantic import Field, field_validator, model_validator

from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, RecommendationAction
from oracle.market.urls import parse_market_identifier
from oracle.orchestration.workflow import ForecastRunResult
from oracle.recommendation.schemas import (
    EdgeAuditRejectionReason,
    ShadowPolicyId,
    ShadowPolicyResult,
    TradeCandidate,
)

_MAX_MARKET_LISTING_PAGES = 100
NonNegativeCount = Annotated[int, Field(ge=0)]


class EdgeAuditMarketSpec(OracleModel):
    ticker: str = Field(min_length=1, max_length=128)
    label: str | None = Field(default=None, max_length=200)
    domain: str | None = Field(default=None, max_length=80)
    series_ticker: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("ticker")
    @classmethod
    def ticker_is_canonical(cls, value: str) -> str:
        identifier = parse_market_identifier(value)
        if identifier.source != "ticker" or identifier.ticker != value:
            raise ValueError("experiment markets require canonical uppercase Kalshi tickers")
        return value

    @field_validator("series_ticker")
    @classmethod
    def series_ticker_is_canonical(cls, value: str | None) -> str | None:
        if value is not None and (value != value.upper() or not value.isalnum()):
            raise ValueError("experiment series tickers must be uppercase alphanumeric values")
        return value


class EdgeAuditExperimentConfig(OracleModel):
    experiment_id: str = Field(default="edge_audit_v1", min_length=1, max_length=100)
    output_dir: Path = Path("data/experiments/edge_audit_v1")
    min_valid_markets: int = Field(default=12, ge=1)
    markets: tuple[EdgeAuditMarketSpec, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_basket(self) -> EdgeAuditExperimentConfig:
        tickers = [market.ticker for market in self.markets]
        duplicates = sorted(
            ticker for ticker in set(tickers) if tickers.count(ticker) > 1
        )
        if duplicates:
            raise ValueError(
                f"experiment market set contains duplicate tickers: {', '.join(duplicates)}"
            )
        return self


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
    shadow_policies: tuple[ShadowPolicyResult, ...]
    trade_candidate: TradeCandidate | None = None


class EdgeAuditFailure(OracleModel):
    requested_ticker: str
    resolved_ticker: str | None = None
    error_type: str
    message: str


class EdgeAuditExperimentSummary(OracleModel):
    experiment_id: str
    output_path: Path | None
    valid_records: NonNegativeCount
    failures: tuple[EdgeAuditFailure, ...]
    rejection_reason_counts: dict[str, NonNegativeCount]
    production_action_counts: dict[str, NonNegativeCount]
    shadow_action_counts: dict[str, dict[str, NonNegativeCount]]
    trade_candidate_count: NonNegativeCount
    trade_candidate_action_counts: dict[str, NonNegativeCount]
    cohort_complete: bool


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


class EdgeAuditForecastExecution(OracleModel):
    run_id: str = Field(min_length=1, max_length=64)
    created_at: datetime
    result: ForecastRunResult

    @field_validator("created_at")
    @classmethod
    def created_at_is_timezone_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("experiment run timestamps must include a UTC offset")
        return value


class EdgeAuditCompletedMarket(OracleModel):
    requested: EdgeAuditMarketSpec
    resolved_ticker: str
    execution: EdgeAuditForecastExecution
    record: EdgeAuditExperimentRecord


class EdgeAuditProgress(OracleModel):
    stage: Literal["started", "resolved", "completed", "failed"]
    market_index: int = Field(ge=1)
    market_count: int = Field(ge=1)
    requested_ticker: str
    resolved_ticker: str | None = None
    completed_markets: int = Field(ge=0)
    failed_markets: int = Field(ge=0)


class EdgeAuditBasketExecution(OracleModel):
    completed: tuple[EdgeAuditCompletedMarket, ...]
    failures: tuple[EdgeAuditFailure, ...]

    @property
    def records(self) -> tuple[EdgeAuditExperimentRecord, ...]:
        return tuple(market.record for market in self.completed)


class EdgeAuditMarketRunner(Protocol):
    async def run_market(
        self,
        spec: EdgeAuditMarketSpec,
        resolved_ticker: str,
    ) -> EdgeAuditForecastExecution:
        raise NotImplementedError


def load_edge_audit_config(path: Path) -> EdgeAuditExperimentConfig:
    with path.open("rb") as file:
        raw = tomllib.load(file)
    return EdgeAuditExperimentConfig.model_validate(raw)


async def resolve_edge_audit_ticker(
    spec: EdgeAuditMarketSpec,
    client: MarketListingClient,
) -> str:
    cursor: str | None = None
    seen_cursors: set[str] = set()
    for _ in range(_MAX_MARKET_LISTING_PAGES):
        payload = await client.get_markets_payload(
            status="open",
            series_ticker=spec.series_ticker,
            limit=200,
            cursor=cursor,
        )
        if spec.ticker in _open_market_tickers(payload):
            return spec.ticker
        cursor_value = payload.get("cursor")
        if cursor_value is None or cursor_value == "":
            break
        if not isinstance(cursor_value, str):
            raise ValueError("market listing returned a malformed pagination cursor")
        if cursor_value in seen_cursors:
            raise ValueError("market listing repeated its pagination cursor")
        seen_cursors.add(cursor_value)
        cursor = cursor_value
    else:
        raise ValueError("market listing exceeded its bounded pagination limit")
    raise ValueError(
        f"configured market is not open: {spec.ticker}; update the campaign explicitly"
    )


async def run_edge_audit_basket(
    config: EdgeAuditExperimentConfig,
    *,
    listing_client: MarketListingClient,
    market_runner: EdgeAuditMarketRunner,
    on_progress: Callable[[EdgeAuditProgress], None] | None = None,
    is_cancelled: Callable[[], bool] | None = None,
    is_fatal: Callable[[Exception], bool] | None = None,
    failure_message: Callable[[Exception], str] | None = None,
    verified_tickers: tuple[str, ...] | None = None,
) -> EdgeAuditBasketExecution:
    configured_tickers = tuple(spec.ticker for spec in config.markets)
    if verified_tickers is not None and verified_tickers != configured_tickers:
        raise ValueError("checked experiment market set does not match the configured market set")
    completed: list[EdgeAuditCompletedMarket] = []
    failures: list[EdgeAuditFailure] = []
    market_count = len(config.markets)
    for index, spec in enumerate(config.markets, start=1):
        _raise_if_cancelled(is_cancelled)
        _emit_progress(
            on_progress,
            stage="started",
            market_index=index,
            market_count=market_count,
            spec=spec,
            resolved_ticker=None,
            completed=len(completed),
            failed=len(failures),
        )
        resolved_ticker: str | None = None
        try:
            resolved_ticker = (
                spec.ticker
                if verified_tickers is not None
                else await resolve_edge_audit_ticker(spec, listing_client)
            )
        except Exception as exc:
            if is_fatal is not None and is_fatal(exc):
                raise
            failures.append(
                _market_failure(
                    spec,
                    resolved_ticker=None,
                    exc=exc,
                    failure_message=failure_message,
                )
            )
            _emit_progress(
                on_progress,
                stage="failed",
                market_index=index,
                market_count=market_count,
                spec=spec,
                resolved_ticker=None,
                completed=len(completed),
                failed=len(failures),
            )
            continue

        _emit_progress(
            on_progress,
            stage="resolved",
            market_index=index,
            market_count=market_count,
            spec=spec,
            resolved_ticker=resolved_ticker,
            completed=len(completed),
            failed=len(failures),
        )
        _raise_if_cancelled(is_cancelled)
        try:
            execution = await market_runner.run_market(spec, resolved_ticker)
            _raise_if_cancelled(is_cancelled)
            if execution.result.question.market_ticker != resolved_ticker:
                raise ValueError(
                    "experiment runner returned a forecast for "
                    f"{execution.result.question.market_ticker}, expected {resolved_ticker}"
                )
            record = record_from_result(
                experiment_id=config.experiment_id,
                requested_ticker=spec.ticker,
                run_id=execution.run_id,
                result=execution.result,
                label=spec.label,
                domain=spec.domain,
                created_at=execution.created_at,
            )
        except Exception as exc:
            if is_fatal is not None and is_fatal(exc):
                raise
            failures.append(
                _market_failure(
                    spec,
                    resolved_ticker=resolved_ticker,
                    exc=exc,
                    failure_message=failure_message,
                )
            )
            _emit_progress(
                on_progress,
                stage="failed",
                market_index=index,
                market_count=market_count,
                spec=spec,
                resolved_ticker=resolved_ticker,
                completed=len(completed),
                failed=len(failures),
            )
            continue

        completed.append(
            EdgeAuditCompletedMarket(
                requested=spec,
                resolved_ticker=resolved_ticker,
                execution=execution,
                record=record,
            )
        )
        _emit_progress(
            on_progress,
            stage="completed",
            market_index=index,
            market_count=market_count,
            spec=spec,
            resolved_ticker=resolved_ticker,
            completed=len(completed),
            failed=len(failures),
        )
    return EdgeAuditBasketExecution(completed=tuple(completed), failures=tuple(failures))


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
        shadow_policies=shadow_policies,
        trade_candidate=_trade_candidate(diagnostics),
    )


def write_jsonl_record(path: Path, record: EdgeAuditExperimentRecord) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as file:
        file.write(record.model_dump_json() + "\n")


def build_experiment_summary(
    *,
    experiment_id: str,
    output_path: Path | None,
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
        cohort_complete=(
            len(records) >= min_valid_markets and _no_edge_reasons_are_complete(records)
        ),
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
        ("candidate", 9),
        ("pt edge", 8),
        ("shadow actions", 32),
    ]
    lines = [
        "EDGE AUDIT EXPERIMENT",
        "=" * 21,
        f"Experiment: {summary.experiment_id}",
        f"Records: {summary.valid_records} valid, {len(summary.failures)} failed",
        f"JSONL: {summary.output_path}" if summary.output_path is not None else "JSONL: n/a",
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
        for policy_id, action in _shadow_actions(record).items():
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
    return record.trade_candidate.action.value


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
    }
    parts = [
        f"{labels.get(policy_id, policy_id)}={action}"
        for policy_id, action in _shadow_actions(record).items()
    ]
    return ", ".join(parts)


def _shadow_actions(record: EdgeAuditExperimentRecord) -> dict[str, str]:
    return {
        policy.policy_id.value: policy.action.value for policy in record.shadow_policies
    }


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


def _raise_if_cancelled(is_cancelled: Callable[[], bool] | None) -> None:
    if is_cancelled is not None and is_cancelled():
        raise asyncio.CancelledError


def _emit_progress(
    callback: Callable[[EdgeAuditProgress], None] | None,
    *,
    stage: Literal["started", "resolved", "completed", "failed"],
    market_index: int,
    market_count: int,
    spec: EdgeAuditMarketSpec,
    resolved_ticker: str | None,
    completed: int,
    failed: int,
) -> None:
    if callback is None:
        return
    callback(
        EdgeAuditProgress(
            stage=stage,
            market_index=market_index,
            market_count=market_count,
            requested_ticker=spec.ticker,
            resolved_ticker=resolved_ticker,
            completed_markets=completed,
            failed_markets=failed,
        )
    )


def _market_failure(
    spec: EdgeAuditMarketSpec,
    *,
    resolved_ticker: str | None,
    exc: Exception,
    failure_message: Callable[[Exception], str] | None,
) -> EdgeAuditFailure:
    return EdgeAuditFailure(
        requested_ticker=spec.ticker,
        resolved_ticker=resolved_ticker,
        error_type=type(exc).__name__,
        message=failure_message(exc) if failure_message is not None else str(exc),
    )
