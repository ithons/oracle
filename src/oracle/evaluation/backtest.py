from __future__ import annotations

import json
import tomllib
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Protocol

from pydantic import Field, model_validator

from oracle.core.hashing import sha256_bytes, sha256_json
from oracle.core.types import JsonValue, OracleModel
from oracle.evaluation.schemas import AgentForecastEvaluation, ForecastEvaluation, MarketOutcome
from oracle.evaluation.service import evaluate_agent_forecast, evaluate_probability
from oracle.forecasting.schemas import ForecastEstimate
from oracle.market.ingestion import MarketIngestionService
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import (
    ForecastRunResult,
    OracleWorkflow,
    RunExecutionMode,
)
from oracle.persistence.blob_store import BlobStore
from oracle.recommendation.schemas import Recommendation
from oracle.research.source_cache import SourceCache


class BacktestLeakageError(ValueError):
    pass


class BacktestInputRecord(OracleModel):
    raw_market: dict[str, JsonValue] = Field(alias="market")
    raw_orderbook: dict[str, JsonValue] | None = None
    case_id: str | None = None
    as_of: str | None = None
    snapshot_at: str | None = None
    outcome: bool | None = None
    resolved_at: str | None = None

    @model_validator(mode="after")
    def resolved_outcomes_need_resolution_time(self) -> BacktestInputRecord:
        if self.outcome is not None and self.resolved_at is None:
            raise ValueError("backtest outcomes must include resolved_at")
        return self


class BacktestDatasetManifest(OracleModel):
    record_files: tuple[Path, ...]
    dataset_id: str | None = None
    name: str | None = None
    description: str | None = None
    source: str | None = None
    temporal_policy: str | None = None
    tags: tuple[str, ...] = ()

    @model_validator(mode="after")
    def record_files_must_not_be_empty(self) -> BacktestDatasetManifest:
        if not self.record_files:
            raise ValueError("backtest dataset manifest must include record_files")
        return self


class BacktestDatasetMetadata(OracleModel):
    dataset_id: str
    content_hash: str | None = None
    source_path: str
    name: str | None = None
    description: str | None = None
    source: str | None = None
    temporal_policy: str | None = None
    tags: tuple[str, ...] = ()
    record_files: tuple[str, ...] = ()


class BacktestDataset(OracleModel):
    metadata: BacktestDatasetMetadata
    records: tuple[BacktestInputRecord, ...]


class BacktestDatasetValidationIssue(OracleModel):
    severity: str
    message: str
    record_index: int | None = None
    case_id: str | None = None


class BacktestDatasetValidation(OracleModel):
    dataset: BacktestDatasetMetadata
    total_records: int
    scored_records: int
    valid: bool
    issues: tuple[BacktestDatasetValidationIssue, ...] = ()


class BacktestCaseResult(OracleModel):
    case_id: str
    run_id: str
    market_ticker: str
    raw_probability: float
    final_probability: float
    market_probability: float
    recommendation: Recommendation
    market_evaluation: ForecastEvaluation | None = None
    raw_evaluation: ForecastEvaluation | None = None
    final_evaluation: ForecastEvaluation | None = None
    raw_brier_improvement: float | None = None
    final_brier_improvement: float | None = None
    agent_evaluations: tuple[AgentForecastEvaluation, ...] = ()


class AgentBacktestScore(OracleModel):
    agent_id: str
    phase: str
    count: int
    mean_brier: float
    mean_log_loss: float


class BacktestSummary(OracleModel):
    mode: str = "deterministic_pipeline_replay"
    dataset: BacktestDatasetMetadata | None = None
    total_cases: int
    scored_cases: int
    mean_market_brier: float | None = None
    mean_raw_brier: float | None = None
    mean_final_brier: float | None = None
    mean_raw_brier_improvement: float | None = None
    mean_final_brier_improvement: float | None = None
    mean_market_log_loss: float | None = None
    mean_raw_log_loss: float | None = None
    mean_final_log_loss: float | None = None
    agent_scores: tuple[AgentBacktestScore, ...] = ()
    cases: tuple[BacktestCaseResult, ...]


class ReplayRunner(Protocol):
    async def run(
        self,
        record: BacktestInputRecord,
        *,
        blob_store: BlobStore,
    ) -> ForecastRunResult:
        raise NotImplementedError


class DeterministicPipelineReplayRunner:
    async def run(
        self,
        record: BacktestInputRecord,
        *,
        blob_store: BlobStore,
    ) -> ForecastRunResult:
        ingestion = MarketIngestionService(blob_store=blob_store).ingest_payload(
            raw_market=record.raw_market,
            raw_orderbook=record.raw_orderbook,
        )
        return await OracleWorkflow(
            market_client=StaticMarketClient(ingestion.market),
            research_engine=DeterministicResearchEngine(source_cache=SourceCache(blob_store)),
            forecasting_engine=DeterministicForecastingEngine(),
            execution_mode=RunExecutionMode.REPLAY,
        ).run(ingestion.market.ticker)


def load_backtest_records(path: Path) -> tuple[BacktestInputRecord, ...]:
    records: list[BacktestInputRecord] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSONL at line {line_number}: {path}") from exc
        records.append(BacktestInputRecord.model_validate(payload))
    return tuple(records)


def build_backtest_record_payload(
    *,
    raw_market: dict[str, JsonValue],
    raw_orderbook: dict[str, JsonValue] | None = None,
    case_id: str | None = None,
    as_of: str | None = None,
    snapshot_at: str | None = None,
    outcome: bool | None = None,
    resolved_at: str | None = None,
) -> dict[str, JsonValue]:
    record = BacktestInputRecord(
        raw_market=raw_market,
        raw_orderbook=raw_orderbook,
        case_id=case_id,
        as_of=as_of,
        snapshot_at=snapshot_at,
        outcome=outcome,
        resolved_at=resolved_at,
    )
    return record.model_dump(
        mode="json",
        by_alias=True,
        exclude_none=True,
    )


def load_backtest_dataset(path: Path) -> tuple[BacktestInputRecord, ...]:
    return load_backtest_dataset_bundle(path).records


def load_backtest_dataset_bundle(path: Path) -> BacktestDataset:
    if path.is_dir():
        toml_manifest = path / "manifest.toml"
        json_manifest = path / "manifest.json"
        if toml_manifest.exists():
            return _load_manifest_dataset(toml_manifest)
        if json_manifest.exists():
            return _load_manifest_dataset(json_manifest)
        records = _load_directory_jsonl_records(path)
        record_files = tuple(str(record_file) for record_file in sorted(path.glob("*.jsonl")))
        return BacktestDataset(
            metadata=_dataset_metadata(
                path=path,
                record_files=record_files,
                name=path.name,
            ),
            records=records,
        )

    if path.suffix == ".jsonl":
        return BacktestDataset(
            metadata=_dataset_metadata(
                path=path,
                record_files=(str(path),),
                name=path.stem,
            ),
            records=load_backtest_records(path),
        )
    if path.suffix in {".json", ".toml"}:
        return _load_manifest_dataset(path)
    raise ValueError(f"unsupported backtest dataset path: {path}")


def validate_backtest_dataset(dataset: BacktestDataset) -> BacktestDatasetValidation:
    issues: list[BacktestDatasetValidationIssue] = []
    if not dataset.records:
        issues.append(_validation_issue("error", "dataset has no records"))
    seen_case_ids: dict[str, int] = {}
    scored_records = 0
    for index, record in enumerate(dataset.records):
        if record.case_id is None:
            issues.append(
                _validation_issue(
                    "error",
                    "record is missing case_id",
                    record_index=index,
                    case_id=None,
                )
            )
        elif record.case_id in seen_case_ids:
            issues.append(
                _validation_issue(
                    "error",
                    f"duplicate case_id also seen at index {seen_case_ids[record.case_id]}",
                    record_index=index,
                    case_id=record.case_id,
                )
            )
        else:
            seen_case_ids[record.case_id] = index

        if record.outcome is None:
            issues.append(
                _validation_issue(
                    "warning",
                    "record has no outcome and will not contribute scoring metrics",
                    record_index=index,
                    case_id=record.case_id,
                )
            )
        else:
            scored_records += 1

        if _market_probability(record.raw_market) is None:
            issues.append(
                _validation_issue(
                    "error",
                    "record has no usable market probability baseline",
                    record_index=index,
                    case_id=record.case_id,
                )
            )

        issues.extend(_temporal_validation_issues(record, index=index))

    return BacktestDatasetValidation(
        dataset=dataset.metadata,
        total_records=len(dataset.records),
        scored_records=scored_records,
        valid=not any(issue.severity == "error" for issue in issues),
        issues=tuple(issues),
    )


async def run_backtest(
    records: tuple[BacktestInputRecord, ...],
    *,
    blob_store: BlobStore,
    dataset: BacktestDatasetMetadata | None = None,
    runner: ReplayRunner | None = None,
) -> BacktestSummary:
    validation_dataset = BacktestDataset(
        metadata=dataset or _in_memory_dataset_metadata(records),
        records=records,
    )
    validation = validate_backtest_dataset(validation_dataset)
    errors = tuple(issue.message for issue in validation.issues if issue.severity == "error")
    if errors:
        raise BacktestLeakageError(f"invalid replay dataset: {'; '.join(errors)}")

    replay_runner = runner or DeterministicPipelineReplayRunner()
    cases: list[BacktestCaseResult] = []
    for index, record in enumerate(records):
        cases.append(
            await _run_case(
                record,
                index=index,
                blob_store=blob_store,
                runner=replay_runner,
            )
        )
    agent_scores = _agent_scores(cases)
    return BacktestSummary(
        dataset=dataset,
        total_cases=len(cases),
        scored_cases=sum(1 for case in cases if case.final_evaluation is not None),
        mean_market_brier=_mean_evaluation_metric(cases, "market", "brier_score"),
        mean_raw_brier=_mean_evaluation_metric(cases, "raw", "brier_score"),
        mean_final_brier=_mean_evaluation_metric(cases, "final", "brier_score"),
        mean_raw_brier_improvement=_mean_case_metric(cases, "raw_brier_improvement"),
        mean_final_brier_improvement=_mean_case_metric(cases, "final_brier_improvement"),
        mean_market_log_loss=_mean_evaluation_metric(cases, "market", "log_loss"),
        mean_raw_log_loss=_mean_evaluation_metric(cases, "raw", "log_loss"),
        mean_final_log_loss=_mean_evaluation_metric(cases, "final", "log_loss"),
        agent_scores=agent_scores,
        cases=tuple(cases),
    )


def _load_manifest_dataset(path: Path) -> BacktestDataset:
    manifest = _load_backtest_manifest(path)
    records: list[BacktestInputRecord] = []
    record_files: list[str] = []
    for record_file in manifest.record_files:
        shard_path = record_file if record_file.is_absolute() else path.parent / record_file
        record_files.append(str(shard_path))
        records.extend(load_backtest_records(shard_path))
    return BacktestDataset(
        metadata=_dataset_metadata(
            path=path,
            record_files=tuple(record_files),
            manifest=manifest,
        ),
        records=tuple(records),
    )


def _load_backtest_manifest(path: Path) -> BacktestDatasetManifest:
    if path.suffix == ".json":
        raw = json.loads(path.read_text(encoding="utf-8"))
    elif path.suffix == ".toml":
        with path.open("rb") as handle:
            raw = tomllib.load(handle)
    else:
        raise ValueError(f"unsupported backtest manifest type: {path}")
    return BacktestDatasetManifest.model_validate(raw)


def _load_directory_jsonl_records(path: Path) -> tuple[BacktestInputRecord, ...]:
    record_files = tuple(sorted(path.glob("*.jsonl")))
    if not record_files:
        raise ValueError(f"backtest directory has no JSONL shards: {path}")
    records: list[BacktestInputRecord] = []
    for record_file in record_files:
        records.extend(load_backtest_records(record_file))
    return tuple(records)


def _dataset_metadata(
    *,
    path: Path,
    record_files: tuple[str, ...],
    name: str | None = None,
    manifest: BacktestDatasetManifest | None = None,
) -> BacktestDatasetMetadata:
    dataset_id = manifest.dataset_id if manifest is not None else None
    if dataset_id is None:
        dataset_id = _dataset_id(path=path, record_files=record_files)
    return BacktestDatasetMetadata(
        dataset_id=dataset_id,
        content_hash=_dataset_content_hash(record_files),
        source_path=str(path),
        name=manifest.name if manifest is not None else name,
        description=manifest.description if manifest is not None else None,
        source=manifest.source if manifest is not None else None,
        temporal_policy=manifest.temporal_policy if manifest is not None else None,
        tags=manifest.tags if manifest is not None else (),
        record_files=record_files,
    )


def _dataset_id(*, path: Path, record_files: tuple[str, ...]) -> str:
    del path
    digest = _dataset_content_hash(record_files)
    return f"dataset_{digest[:24]}"


def _dataset_content_hash(record_files: tuple[str, ...]) -> str:
    return sha256_json(
        {
            "record_content_hashes": [
                sha256_bytes(Path(record_file).read_bytes()) for record_file in record_files
            ],
        }
    )


def _in_memory_dataset_metadata(
    records: tuple[BacktestInputRecord, ...],
) -> BacktestDatasetMetadata:
    digest = sha256_json(
        [record.model_dump(mode="json", by_alias=True) for record in records]
    )
    return BacktestDatasetMetadata(
        dataset_id=f"dataset_{digest[:24]}",
        content_hash=digest,
        source_path="<memory>",
        name="in-memory replay",
    )


def _temporal_validation_issues(
    record: BacktestInputRecord,
    *,
    index: int,
) -> tuple[BacktestDatasetValidationIssue, ...]:
    issues: list[BacktestDatasetValidationIssue] = []
    if record.as_of is None:
        issues.append(
            _validation_issue(
                "error",
                "record has no as_of timestamp for temporal leakage checks",
                record_index=index,
                case_id=record.case_id,
            )
        )
        return tuple(issues)
    try:
        as_of = _parse_iso_datetime(record.as_of)
    except ValueError:
        issues.append(
            _validation_issue(
                "error",
                "record has invalid as_of timestamp",
                record_index=index,
                case_id=record.case_id,
            )
        )
        return tuple(issues)
    if record.snapshot_at is None:
        issues.append(
            _validation_issue(
                "error",
                "record has no snapshot_at provenance timestamp",
                record_index=index,
                case_id=record.case_id,
            )
        )
    else:
        try:
            snapshot_at = _parse_iso_datetime(record.snapshot_at)
        except ValueError:
            issues.append(
                _validation_issue(
                    "error",
                    "record has invalid snapshot_at timestamp",
                    record_index=index,
                    case_id=record.case_id,
                )
            )
        else:
            if snapshot_at > as_of:
                issues.append(
                    _validation_issue(
                        "error",
                        "record snapshot was captured after replay as_of",
                        record_index=index,
                        case_id=record.case_id,
                    )
                )

    leaked_fields = _resolved_market_fields(record.raw_market)
    if leaked_fields:
        issues.append(
            _validation_issue(
                "error",
                f"record market payload contains resolution fields: {', '.join(leaked_fields)}",
                record_index=index,
                case_id=record.case_id,
            )
        )
    if record.resolved_at is None:
        return tuple(issues)
    try:
        resolved_at = _parse_iso_datetime(record.resolved_at)
    except ValueError:
        issues.append(
            _validation_issue(
                "error",
                "record has invalid resolved_at timestamp",
                record_index=index,
                case_id=record.case_id,
            )
        )
        return tuple(issues)
    if resolved_at <= as_of:
        issues.append(
            _validation_issue(
                "error",
                "record resolves before replay as_of",
                record_index=index,
                case_id=record.case_id,
            )
        )
    return tuple(issues)


def _validation_issue(
    severity: str,
    message: str,
    *,
    record_index: int | None = None,
    case_id: str | None = None,
) -> BacktestDatasetValidationIssue:
    return BacktestDatasetValidationIssue(
        severity=severity,
        message=message,
        record_index=record_index,
        case_id=case_id,
    )


async def _run_case(
    record: BacktestInputRecord,
    *,
    index: int,
    blob_store: BlobStore,
    runner: ReplayRunner,
) -> BacktestCaseResult:
    result = await runner.run(record, blob_store=blob_store)
    market_ticker = result.question.market_ticker
    market_probability = _required_market_probability(record.raw_market)
    run_id = _backtest_run_id(record, index=index, market_ticker=market_ticker)
    outcome = _outcome_for(record, market_ticker)
    market_evaluation = None
    raw_evaluation = None
    final_evaluation = None
    agent_evaluations: tuple[AgentForecastEvaluation, ...] = ()
    if outcome is not None:
        market_evaluation = evaluate_probability(
            run_id=run_id,
            market_ticker=market_ticker,
            phase="market_baseline",
            probability=market_probability,
            outcome=outcome,
        )
        raw_evaluation = evaluate_probability(
            run_id=run_id,
            market_ticker=market_ticker,
            phase=result.raw_aggregation.phase.value,
            probability=result.raw_aggregation.probability,
            outcome=outcome,
        )
        final_evaluation = evaluate_probability(
            run_id=run_id,
            market_ticker=market_ticker,
            phase=result.final_aggregation.phase.value,
            probability=result.final_aggregation.probability,
            outcome=outcome,
        )
        agent_evaluations = (
            *_agent_evaluations_for(
                run_id=run_id,
                market_ticker=market_ticker,
                forecasts=result.blind_revisions,
                outcome=outcome,
            ),
            *_agent_evaluations_for(
                run_id=run_id,
                market_ticker=market_ticker,
                forecasts=result.market_aware_revisions,
                outcome=outcome,
            ),
        )
    return BacktestCaseResult(
        case_id=record.case_id or f"case-{index + 1}",
        run_id=run_id,
        market_ticker=market_ticker,
        raw_probability=result.raw_aggregation.probability,
        final_probability=result.final_aggregation.probability,
        market_probability=market_probability,
        recommendation=result.recommendation,
        market_evaluation=market_evaluation,
        raw_evaluation=raw_evaluation,
        final_evaluation=final_evaluation,
        raw_brier_improvement=_brier_improvement(market_evaluation, raw_evaluation),
        final_brier_improvement=_brier_improvement(market_evaluation, final_evaluation),
        agent_evaluations=agent_evaluations,
    )


def _outcome_for(record: BacktestInputRecord, market_ticker: str) -> MarketOutcome | None:
    if record.outcome is None or record.resolved_at is None:
        return None
    return MarketOutcome(
        market_ticker=market_ticker,
        resolved_at=_parse_iso_datetime(record.resolved_at),
        outcome=record.outcome,
    )


def _backtest_run_id(record: BacktestInputRecord, *, index: int, market_ticker: str) -> str:
    digest = sha256_json(
        {
            "index": index,
            "case_id": record.case_id,
            "market_ticker": market_ticker,
            "raw_market": record.raw_market,
            "raw_orderbook": record.raw_orderbook,
            "as_of": record.as_of,
        }
    )
    return f"backtest_{digest[:24]}"


def _parse_iso_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("replay timestamps must include a UTC offset")
    return parsed


def _resolved_market_fields(raw_market: dict[str, JsonValue]) -> tuple[str, ...]:
    resolution_fields = (
        "result",
        "settlement_ts",
        "settlement_value",
        "settlement_value_dollars",
    )
    fields = [
        field
        for field in resolution_fields
        if raw_market.get(field) not in (None, "", "not_determined")
    ]
    status = raw_market.get("status")
    if isinstance(status, str) and status.lower() in {
        "determined",
        "disputed",
        "amended",
        "finalized",
        "settled",
    }:
        fields.append("status")
    return tuple(fields)


def _market_probability(raw_market: dict[str, JsonValue]) -> float | None:
    yes_bid = _market_price(raw_market, "yes_bid_dollars", "yes_bid")
    yes_ask = _market_price(raw_market, "yes_ask_dollars", "yes_ask")
    if yes_bid is not None and yes_ask is not None:
        return (yes_bid + yes_ask) / 2.0
    last = _market_price(raw_market, "last_price_dollars", "last_price")
    return last if last is not None else yes_ask if yes_ask is not None else yes_bid


def _required_market_probability(raw_market: dict[str, JsonValue]) -> float:
    probability = _market_probability(raw_market)
    if probability is None:
        raise BacktestLeakageError("replay record has no usable market probability baseline")
    return probability


def _market_price(
    raw_market: dict[str, JsonValue],
    fixed_point_key: str,
    legacy_cent_key: str,
) -> float | None:
    fixed_point = raw_market.get(fixed_point_key)
    if fixed_point is not None:
        return _probability_value(fixed_point, legacy_cents=False)
    legacy = raw_market.get(legacy_cent_key)
    if legacy is not None:
        return _probability_value(legacy, legacy_cents=True)
    return None


def _probability_value(value: JsonValue, *, legacy_cents: bool) -> float | None:
    if isinstance(value, bool) or not isinstance(value, str | int | float):
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation:
        return None
    if not parsed.is_finite():
        return None
    if legacy_cents:
        if parsed != parsed.to_integral_value():
            return None
        parsed /= Decimal(100)
    if not Decimal(0) <= parsed <= Decimal(1):
        return None
    return float(parsed)


def _brier_improvement(
    baseline: ForecastEvaluation | None,
    candidate: ForecastEvaluation | None,
) -> float | None:
    if baseline is None or candidate is None:
        return None
    return baseline.brier_score - candidate.brier_score


def _mean_evaluation_metric(
    cases: list[BacktestCaseResult],
    phase: str,
    metric: str,
) -> float | None:
    values: list[float] = []
    for case in cases:
        if phase == "market":
            evaluation = case.market_evaluation
        elif phase == "raw":
            evaluation = case.raw_evaluation
        else:
            evaluation = case.final_evaluation
        if evaluation is None:
            continue
        values.append(float(getattr(evaluation, metric)))
    return _mean(tuple(values))


def _mean_case_metric(cases: list[BacktestCaseResult], metric: str) -> float | None:
    values = tuple(
        float(value)
        for case in cases
        if (value := getattr(case, metric)) is not None
    )
    return _mean(values)


def _agent_evaluations_for(
    *,
    run_id: str,
    market_ticker: str,
    forecasts: tuple[ForecastEstimate, ...],
    outcome: MarketOutcome,
) -> tuple[AgentForecastEvaluation, ...]:
    return tuple(
        evaluate_agent_forecast(
            run_id=run_id,
            market_ticker=market_ticker,
            forecast=forecast,
            outcome=outcome,
        )
        for forecast in forecasts
    )


def _agent_scores(cases: list[BacktestCaseResult]) -> tuple[AgentBacktestScore, ...]:
    grouped: dict[tuple[str, str], list[AgentForecastEvaluation]] = {}
    for case in cases:
        for evaluation in case.agent_evaluations:
            grouped.setdefault((evaluation.agent_id, evaluation.phase), []).append(evaluation)
    return tuple(
        AgentBacktestScore(
            agent_id=agent_id,
            phase=phase,
            count=len(evaluations),
            mean_brier=_required_mean(tuple(row.brier_score for row in evaluations)),
            mean_log_loss=_required_mean(tuple(row.log_loss for row in evaluations)),
        )
        for (agent_id, phase), evaluations in sorted(grouped.items())
    )


def _required_mean(values: tuple[float, ...]) -> float:
    result = _mean(values)
    if result is None:
        raise ValueError("cannot score an empty evaluation set")
    return result


def _mean(values: tuple[float, ...]) -> float | None:
    if not values:
        return None
    return sum(values) / len(values)
