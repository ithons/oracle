from __future__ import annotations

import asyncio
import json
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Protocol

from pydantic import Field, model_validator

from oracle.core.hashing import sha256_bytes, sha256_json
from oracle.core.types import JsonValue, OracleModel
from oracle.evaluation.schemas import AgentForecastEvaluation, ForecastEvaluation, MarketOutcome
from oracle.evaluation.service import evaluate_agent_forecast, evaluate_probability
from oracle.evidence.schemas import EvidenceGraph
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
from oracle.research.quality import ResearchQualityReport, evaluate_research_quality
from oracle.research.schemas import ResearchPlan
from oracle.research.source_cache import SourceCache

MAX_REPLAY_SHARD_BYTES = 64 * 1024 * 1024
MAX_REPLAY_RECORD_BYTES = 1024 * 1024
MAX_REPLAY_DATASET_BYTES = 256 * 1024 * 1024
MAX_REPLAY_DATASET_RECORDS = 10_000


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


class BacktestProgress(OracleModel):
    completed_records: int = Field(ge=0)
    total_records: int = Field(ge=0)
    case_id: str | None = None

    @model_validator(mode="after")
    def completed_records_cannot_exceed_total(self) -> BacktestProgress:
        if self.completed_records > self.total_records:
            raise ValueError("completed replay records cannot exceed the total")
        return self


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
        replay_time = _replay_time(record)
        ingestion = MarketIngestionService(blob_store=blob_store).ingest_payload(
            raw_market=record.raw_market,
            raw_orderbook=record.raw_orderbook,
            fetched_at=replay_time,
        )
        return await OracleWorkflow(
            market_client=StaticMarketClient(ingestion.market),
            research_engine=DeterministicResearchEngine(source_cache=SourceCache(blob_store)),
            forecasting_engine=DeterministicForecastingEngine(),
            execution_mode=RunExecutionMode.REPLAY,
            research_quality_evaluator=_ReplayResearchQualityEvaluator(replay_time),
        ).run(ingestion.market.ticker)


class _ReplayResearchQualityEvaluator:
    def __init__(self, generated_at: datetime) -> None:
        self._generated_at = generated_at

    def evaluate(
        self,
        *,
        plan: ResearchPlan,
        evidence: EvidenceGraph,
    ) -> ResearchQualityReport:
        return evaluate_research_quality(
            plan=plan,
            evidence=evidence,
            generated_at=self._generated_at,
        )


def _replay_time(record: BacktestInputRecord) -> datetime:
    if record.as_of is None:
        return datetime(1970, 1, 1, tzinfo=UTC)
    return _parse_iso_datetime(record.as_of)


@dataclass(frozen=True, slots=True)
class _LoadedReplayShard:
    path: Path
    byte_count: int
    content_hash: str
    records: tuple[BacktestInputRecord, ...]


def load_backtest_records(path: Path) -> tuple[BacktestInputRecord, ...]:
    return _load_replay_shard(path).records


def _load_replay_shard(path: Path) -> _LoadedReplayShard:
    raw = _read_replay_shard(path)
    records: list[BacktestInputRecord] = []
    for line_number, line in enumerate(raw.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        if len(stripped) > MAX_REPLAY_RECORD_BYTES:
            raise ValueError(
                f"replay record exceeds {MAX_REPLAY_RECORD_BYTES} bytes at line "
                f"{line_number}: {path}"
            )
        try:
            text = stripped.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"invalid UTF-8 at line {line_number}: {path}") from exc
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSONL at line {line_number}: {path}") from exc
        try:
            record = BacktestInputRecord.model_validate(payload)
        except ValueError as exc:
            raise ValueError(f"invalid replay record at line {line_number}: {path}") from exc
        records.append(record)
        if len(records) > MAX_REPLAY_DATASET_RECORDS:
            raise ValueError(
                f"replay shard exceeds {MAX_REPLAY_DATASET_RECORDS} records: {path}"
            )
    return _LoadedReplayShard(
        path=path,
        byte_count=len(raw),
        content_hash=sha256_bytes(raw),
        records=tuple(records),
    )


def _read_replay_shard(path: Path) -> bytes:
    try:
        with path.open("rb") as file:
            raw = file.read(MAX_REPLAY_SHARD_BYTES + 1)
    except OSError as exc:
        raise ValueError(f"cannot read replay shard: {path}") from exc
    if len(raw) > MAX_REPLAY_SHARD_BYTES:
        raise ValueError(
            f"replay shard exceeds {MAX_REPLAY_SHARD_BYTES} bytes: {path}"
        )
    return raw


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
        shard_paths = tuple(sorted(path.glob("*.jsonl")))
        if not shard_paths:
            raise ValueError(f"backtest directory has no JSONL shards: {path}")
        shards = _load_replay_shards(shard_paths)
        return BacktestDataset(
            metadata=_dataset_metadata(
                path=path,
                shards=shards,
                name=path.name,
            ),
            records=_records_from_shards(shards),
        )

    if path.suffix == ".jsonl":
        shards = _load_replay_shards((path,))
        return BacktestDataset(
            metadata=_dataset_metadata(
                path=path,
                shards=shards,
                name=path.stem,
            ),
            records=_records_from_shards(shards),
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
    on_progress: Callable[[BacktestProgress], None] | None = None,
    is_cancelled: Callable[[], bool] | None = None,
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
    _report_backtest_progress(
        on_progress,
        completed_records=0,
        total_records=len(records),
    )
    _raise_if_replay_cancelled(is_cancelled)
    for index, record in enumerate(records):
        _raise_if_replay_cancelled(is_cancelled)
        cases.append(
            await _run_case(
                record,
                index=index,
                blob_store=blob_store,
                runner=replay_runner,
            )
        )
        _report_backtest_progress(
            on_progress,
            completed_records=index + 1,
            total_records=len(records),
            case_id=record.case_id or f"case-{index + 1}",
        )
        _raise_if_replay_cancelled(is_cancelled)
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


def _report_backtest_progress(
    callback: Callable[[BacktestProgress], None] | None,
    *,
    completed_records: int,
    total_records: int,
    case_id: str | None = None,
) -> None:
    if callback is None:
        return
    callback(
        BacktestProgress(
            completed_records=completed_records,
            total_records=total_records,
            case_id=case_id,
        )
    )


def _raise_if_replay_cancelled(callback: Callable[[], bool] | None) -> None:
    if callback is not None and callback():
        raise asyncio.CancelledError


def _load_manifest_dataset(path: Path) -> BacktestDataset:
    manifest = _load_backtest_manifest(path)
    shard_paths = tuple(
        record_file if record_file.is_absolute() else path.parent / record_file
        for record_file in manifest.record_files
    )
    shards = _load_replay_shards(shard_paths)
    return BacktestDataset(
        metadata=_dataset_metadata(
            path=path,
            shards=shards,
            manifest=manifest,
        ),
        records=_records_from_shards(shards),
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


def _load_replay_shards(paths: tuple[Path, ...]) -> tuple[_LoadedReplayShard, ...]:
    shards: list[_LoadedReplayShard] = []
    byte_count = 0
    record_count = 0
    for path in paths:
        shard = _load_replay_shard(path)
        byte_count += shard.byte_count
        record_count += len(shard.records)
        if byte_count > MAX_REPLAY_DATASET_BYTES:
            raise ValueError(
                f"replay dataset exceeds {MAX_REPLAY_DATASET_BYTES} bytes"
            )
        if record_count > MAX_REPLAY_DATASET_RECORDS:
            raise ValueError(
                f"replay dataset exceeds {MAX_REPLAY_DATASET_RECORDS} records"
            )
        shards.append(shard)
    return tuple(shards)


def _records_from_shards(
    shards: tuple[_LoadedReplayShard, ...],
) -> tuple[BacktestInputRecord, ...]:
    records: list[BacktestInputRecord] = []
    for shard in shards:
        records.extend(shard.records)
    return tuple(records)


def _dataset_metadata(
    *,
    path: Path,
    shards: tuple[_LoadedReplayShard, ...],
    name: str | None = None,
    manifest: BacktestDatasetManifest | None = None,
) -> BacktestDatasetMetadata:
    content_hash = _dataset_content_hash(shards)
    dataset_id = manifest.dataset_id if manifest is not None else None
    if dataset_id is None:
        dataset_id = f"dataset_{content_hash[:24]}"
    return BacktestDatasetMetadata(
        dataset_id=dataset_id,
        content_hash=content_hash,
        source_path=str(path),
        name=manifest.name if manifest is not None else name,
        description=manifest.description if manifest is not None else None,
        source=manifest.source if manifest is not None else None,
        temporal_policy=manifest.temporal_policy if manifest is not None else None,
        tags=manifest.tags if manifest is not None else (),
        record_files=tuple(str(shard.path) for shard in shards),
    )


def _dataset_content_hash(shards: tuple[_LoadedReplayShard, ...]) -> str:
    return sha256_json(
        {
            "record_content_hashes": [shard.content_hash for shard in shards],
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
