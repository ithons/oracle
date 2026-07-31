from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

from oracle.persistence.datetime_type import UTCDateTime


class Base(DeclarativeBase):
    pass


class OperationKind(StrEnum):
    FORECAST = "forecast"
    OUTCOME_SYNC = "outcome_sync"
    REPLAY = "replay"
    EXPERIMENT = "experiment"


class OperationStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    CANCEL_REQUESTED = "cancel_requested"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"

    @property
    def is_terminal(self) -> bool:
        return self in {
            OperationStatus.SUCCEEDED,
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.INTERRUPTED,
        }


class OperationEventKind(StrEnum):
    STATUS = "status"
    STAGE = "stage"


class MarketRow(Base):
    __tablename__ = "markets"

    ticker: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_ticker: Mapped[str | None] = mapped_column(String(128))
    title: Mapped[str] = mapped_column(Text)
    rules: Mapped[str | None] = mapped_column(Text)
    settlement_sources: Mapped[list[str]] = mapped_column(JSON, default=list)
    category: Mapped[str | None] = mapped_column(String(128))
    close_time: Mapped[datetime | None] = mapped_column(UTCDateTime())
    expected_expiration_time: Mapped[datetime | None] = mapped_column(UTCDateTime())


class MarketSnapshotRow(Base):
    __tablename__ = "market_snapshots"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    fetched_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    visibility_phase: Mapped[str] = mapped_column(String(32), index=True)
    raw_artifact_hash: Mapped[str] = mapped_column(String(64))
    price_fields: Mapped[dict[str, float | None]] = mapped_column(JSON, default=dict)
    orderbook_artifact_hash: Mapped[str | None] = mapped_column(String(64))


class ForecastRunRow(Base):
    __tablename__ = "forecast_runs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    requested_market: Mapped[str] = mapped_column(String(512))
    market_ticker: Mapped[str | None] = mapped_column(ForeignKey("markets.ticker"), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    execution_mode: Mapped[str] = mapped_column(String(32), index=True, default="unspecified")
    config_hash: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    error_type: Mapped[str | None] = mapped_column(String(256))
    error_message: Mapped[str | None] = mapped_column(Text)


class OperationRow(Base):
    __tablename__ = "operations"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('forecast', 'outcome_sync', 'replay', 'experiment')",
            name="ck_operation_kind",
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'cancel_requested', 'succeeded', "
            "'failed', 'cancelled', 'interrupted')",
            name="ck_operation_status",
        ),
        Index(
            "uq_operations_retry_of_operation_id",
            "retry_of_operation_id",
            unique=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    idempotency_key: Mapped[str] = mapped_column(String(128), unique=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    request_payload: Mapped[dict[str, object]] = mapped_column(JSON)
    result_hash: Mapped[str | None] = mapped_column(String(64))
    result_payload: Mapped[dict[str, object] | None] = mapped_column(JSON)
    run_id: Mapped[str | None] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    current_stage: Mapped[str | None] = mapped_column(String(128))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    cancel_requested_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    error_type: Mapped[str | None] = mapped_column(String(256))
    error_message: Mapped[str | None] = mapped_column(Text)
    acknowledged_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    retry_of_operation_id: Mapped[str | None] = mapped_column(
        ForeignKey("operations.id"),
    )


class OperationEventRow(Base):
    __tablename__ = "operation_events"
    __table_args__ = (
        CheckConstraint("sequence > 0", name="ck_operation_event_sequence_positive"),
        CheckConstraint(
            "event_kind IN ('status', 'stage')",
            name="ck_operation_event_kind",
        ),
        CheckConstraint(
            "operation_status IS NULL OR operation_status IN "
            "('queued', 'running', 'cancel_requested', 'succeeded', 'failed', "
            "'cancelled', 'interrupted')",
            name="ck_operation_event_status",
        ),
        CheckConstraint(
            "stage_status IS NULL OR stage_status IN "
            "('pending', 'running', 'completed', 'failed', 'skipped')",
            name="ck_operation_event_stage_status",
        ),
    )

    operation_id: Mapped[str] = mapped_column(
        ForeignKey("operations.id"),
        primary_key=True,
    )
    sequence: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_kind: Mapped[str] = mapped_column(String(32))
    operation_status: Mapped[str | None] = mapped_column(String(32))
    stage_name: Mapped[str | None] = mapped_column(String(128))
    stage_status: Mapped[str | None] = mapped_column(String(32))
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    previous_hash: Mapped[str | None] = mapped_column(String(64))
    event_hash: Mapped[str] = mapped_column(String(64))


class RunStageRow(Base):
    __tablename__ = "run_stages"
    __table_args__ = (UniqueConstraint("run_id", "name", name="uq_run_stage_name"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    name: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(32), index=True)
    input_hash: Mapped[str | None] = mapped_column(String(64))
    output_hash: Mapped[str | None] = mapped_column(String(64))
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    duration_ms: Mapped[int | None] = mapped_column(Integer)
    error_type: Mapped[str | None] = mapped_column(String(256))
    error_message: Mapped[str | None] = mapped_column(Text)


class ArtifactRow(Base):
    __tablename__ = "artifacts"

    sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    content_type: Mapped[str] = mapped_column(String(128))
    byte_count: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class SourceRow(Base):
    __tablename__ = "sources"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    canonical_uri: Mapped[str] = mapped_column(Text, unique=True)
    publisher: Mapped[str | None] = mapped_column(String(256))
    title: Mapped[str | None] = mapped_column(Text)
    credibility_prior: Mapped[float] = mapped_column(Float, default=0.5)


class SourceFetchRow(Base):
    __tablename__ = "source_fetches"

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_id: Mapped[str] = mapped_column(ForeignKey("sources.id"), index=True)
    fetched_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    published_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    content_hash: Mapped[str] = mapped_column(String(64))
    raw_artifact_hash: Mapped[str] = mapped_column(String(64))
    metadata_json: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class ResearchTaskRow(Base):
    __tablename__ = "research_tasks"

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    question: Mapped[str] = mapped_column(Text)
    tool_policy: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(32), index=True)
    coverage_json: Mapped[dict[str, object] | None] = mapped_column(JSON)
    result_artifact_hash: Mapped[str | None] = mapped_column(String(64))


class EvidenceClaimRow(Base):
    __tablename__ = "evidence_claims"
    __table_args__ = (
        ForeignKeyConstraint(
            ("run_id", "fetch_id"),
            ("source_fetches.run_id", "source_fetches.id"),
            name="fk_evidence_claim_fetch",
        ),
    )

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_id: Mapped[str] = mapped_column(ForeignKey("sources.id"), index=True)
    fetch_id: Mapped[str | None] = mapped_column(String(64))
    text: Mapped[str] = mapped_column(Text)
    supporting_excerpt: Mapped[str] = mapped_column(Text, default="", server_default="")
    excerpt_verified: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    provenance_issue: Mapped[str | None] = mapped_column(String(32), index=True)
    stance: Mapped[str] = mapped_column(String(32), index=True)
    confidence: Mapped[float] = mapped_column(Float)
    credibility: Mapped[float] = mapped_column(Float)
    recency: Mapped[float] = mapped_column(Float)
    importance: Mapped[float] = mapped_column(Float)
    extracted_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class ResearchQualityReportRow(Base):
    __tablename__ = "research_quality_reports"
    __table_args__ = (
        CheckConstraint("version > 0", name="ck_research_quality_version_positive"),
        CheckConstraint(
            "status IN ('PASS', 'DEGRADED', 'FAIL')",
            name="ck_research_quality_status",
        ),
    )

    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), primary_key=True)
    version: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), index=True)
    issues_json: Mapped[list[dict[str, object]]] = mapped_column(JSON, default=list)
    metrics_json: Mapped[dict[str, object]] = mapped_column(JSON)
    generated_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class EvidenceEdgeRow(Base):
    __tablename__ = "evidence_edges"
    __table_args__ = (
        ForeignKeyConstraint(
            ("run_id", "source_claim_id"),
            ("evidence_claims.run_id", "evidence_claims.id"),
            name="fk_evidence_edge_source_claim",
        ),
        ForeignKeyConstraint(
            ("run_id", "target_claim_id"),
            ("evidence_claims.run_id", "evidence_claims.id"),
            name="fk_evidence_edge_target_claim",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    source_claim_id: Mapped[str] = mapped_column(String(64), index=True)
    target_claim_id: Mapped[str] = mapped_column(String(64), index=True)
    edge_type: Mapped[str] = mapped_column(String(32))
    confidence: Mapped[float] = mapped_column(Float)


class AgentRow(Base):
    __tablename__ = "agents"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(256))
    role: Mapped[str] = mapped_column(String(64), index=True)
    version: Mapped[str] = mapped_column(String(64))


class AgentRunRow(Base):
    __tablename__ = "agent_runs"

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    agent_id: Mapped[str] = mapped_column(ForeignKey("agents.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    generation_mode: Mapped[str] = mapped_column(String(32), index=True, default="unknown")
    llm_call_sequence: Mapped[int | None] = mapped_column(Integer)
    agent_spec_hash: Mapped[str | None] = mapped_column(String(64))
    input_hash: Mapped[str] = mapped_column(String(64))
    output_hash: Mapped[str] = mapped_column(String(64))
    model: Mapped[str | None] = mapped_column(String(128))
    latency_ms: Mapped[int | None] = mapped_column(Integer)


class ForecastRow(Base):
    __tablename__ = "forecasts"
    __table_args__ = (
        ForeignKeyConstraint(
            ("run_id", "agent_run_id"),
            ("agent_runs.run_id", "agent_runs.id"),
            name="fk_forecast_agent_run",
        ),
    )

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    agent_run_id: Mapped[str] = mapped_column(String(64), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    probability: Mapped[float] = mapped_column(Float)
    interval_lower: Mapped[float] = mapped_column(Float)
    interval_upper: Mapped[float] = mapped_column(Float)
    confidence: Mapped[float] = mapped_column(Float)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    locked: Mapped[int] = mapped_column(Integer, default=1)


class CritiqueRow(Base):
    __tablename__ = "critiques"
    __table_args__ = (
        ForeignKeyConstraint(
            ("run_id", "target_forecast_id"),
            ("forecasts.run_id", "forecasts.id"),
            name="fk_critique_target_forecast",
        ),
    )

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    critic_agent_id: Mapped[str] = mapped_column(ForeignKey("agents.id"), index=True)
    target_forecast_id: Mapped[str] = mapped_column(String(64), index=True)
    generation_mode: Mapped[str] = mapped_column(String(32), index=True, default="unknown")
    llm_call_sequence: Mapped[int | None] = mapped_column(Integer)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class LLMCallRow(Base):
    __tablename__ = "llm_calls"
    __table_args__ = (
        CheckConstraint("sequence > 0", name="ck_llm_call_sequence_positive"),
        CheckConstraint("latency_ms >= 0", name="ck_llm_call_latency_nonnegative"),
        CheckConstraint("input_tokens IS NULL OR input_tokens >= 0", name="ck_llm_input_tokens"),
        CheckConstraint("output_tokens IS NULL OR output_tokens >= 0", name="ck_llm_output_tokens"),
        CheckConstraint("retry_count >= 0", name="ck_llm_retry_count_nonnegative"),
        CheckConstraint(
            "provider_request_count IS NULL OR provider_request_count >= 0",
            name="ck_llm_provider_request_count_nonnegative",
        ),
    )

    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"), primary_key=True, index=True
    )
    sequence: Mapped[int] = mapped_column(Integer, primary_key=True)
    prompt_name: Mapped[str] = mapped_column(String(256))
    prompt_version: Mapped[str] = mapped_column(String(128))
    provider: Mapped[str] = mapped_column(String(128))
    model: Mapped[str] = mapped_column(String(256))
    input_hash: Mapped[str] = mapped_column(String(64))
    output_hash: Mapped[str | None] = mapped_column(String(64))
    latency_ms: Mapped[int] = mapped_column(Integer)
    input_tokens: Mapped[int | None] = mapped_column(Integer)
    output_tokens: Mapped[int | None] = mapped_column(Integer)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    provider_request_count: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(32), index=True)
    error_type: Mapped[str | None] = mapped_column(String(256))
    error_message: Mapped[str | None] = mapped_column(Text)
    raw_artifact_hash: Mapped[str | None] = mapped_column(String(64))
    metadata_json: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class AggregationRow(Base):
    __tablename__ = "aggregations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    method: Mapped[str] = mapped_column(String(128))
    probability: Mapped[float] = mapped_column(Float)
    interval_lower: Mapped[float] = mapped_column(Float)
    interval_upper: Mapped[float] = mapped_column(Float)
    weights: Mapped[dict[str, float]] = mapped_column(JSON, default=dict)
    diagnostics: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    payload: Mapped[dict[str, object] | None] = mapped_column(JSON)


class MarketRevealRow(Base):
    __tablename__ = "market_reveals"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    purpose: Mapped[str] = mapped_column(
        String(32),
        default="forecast",
        server_default="forecast",
    )
    revealed_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    yes_bid: Mapped[float | None] = mapped_column(Float)
    yes_ask: Mapped[float | None] = mapped_column(Float)
    no_bid: Mapped[float | None] = mapped_column(Float)
    no_ask: Mapped[float | None] = mapped_column(Float)
    depth: Mapped[float | None] = mapped_column(Float)
    spread: Mapped[float | None] = mapped_column(Float)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class RecommendationRow(Base):
    __tablename__ = "recommendations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    action: Mapped[str] = mapped_column(String(32), index=True)
    executable_price: Mapped[float | None] = mapped_column(Float)
    expected_edge: Mapped[float] = mapped_column(Float)
    conservative_edge: Mapped[float] = mapped_column(Float)
    diagnostics: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class PolicyDecisionRow(Base):
    __tablename__ = "policy_decisions"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    policy_id: Mapped[str] = mapped_column(String(64), index=True)
    source: Mapped[str] = mapped_column(String(32), index=True)
    action: Mapped[str] = mapped_column(String(32), index=True)
    side: Mapped[str | None] = mapped_column(String(16))
    executable_price: Mapped[float | None] = mapped_column(Float)
    fee_per_contract: Mapped[float] = mapped_column(Float, default=0.0)
    point_edge: Mapped[float | None] = mapped_column(Float)
    conservative_edge: Mapped[float | None] = mapped_column(Float)
    primary_rejection_reason: Mapped[str | None] = mapped_column(String(64), index=True)
    domain: Mapped[str | None] = mapped_column(String(128), index=True)
    decided_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    diagnostics: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class PolicyEvaluationRow(Base):
    __tablename__ = "policy_evaluations"

    decision_id: Mapped[str] = mapped_column(
        ForeignKey("policy_decisions.id"),
        primary_key=True,
    )
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    policy_id: Mapped[str] = mapped_column(String(64), index=True)
    source: Mapped[str] = mapped_column(String(32), index=True)
    action: Mapped[str] = mapped_column(String(32), index=True)
    side: Mapped[str | None] = mapped_column(String(16))
    outcome: Mapped[int] = mapped_column(Integer)
    resolved_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    decided_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    executable_price: Mapped[float | None] = mapped_column(Float)
    fee_per_contract: Mapped[float] = mapped_column(Float, default=0.0)
    point_edge: Mapped[float | None] = mapped_column(Float)
    conservative_edge: Mapped[float | None] = mapped_column(Float)
    primary_rejection_reason: Mapped[str | None] = mapped_column(String(64), index=True)
    realized_return: Mapped[float | None] = mapped_column(Float)
    hit: Mapped[int | None] = mapped_column(Integer)


class OutcomeObservationRow(Base):
    __tablename__ = "outcome_observations"
    __table_args__ = (
        UniqueConstraint(
            "operation_id",
            "market_ticker",
            name="uq_outcome_observation_operation_market",
        ),
        CheckConstraint(
            "http_status IS NULL OR (http_status >= 100 AND http_status <= 599)",
            name="ck_outcome_observation_http_status",
        ),
        CheckConstraint(
            "observed_outcome IS NULL OR observed_outcome IN (0, 1)",
            name="ck_outcome_observation_binary",
        ),
        CheckConstraint(
            "provider IS NULL OR provider IN ('kalshi')",
            name="ck_outcome_observation_provider",
        ),
        CheckConstraint(
            "endpoint_tier IS NULL OR endpoint_tier IN ('live', 'historical')",
            name="ck_outcome_observation_endpoint_tier",
        ),
        CheckConstraint(
            "fetch_status IS NULL OR fetch_status IN "
            "('fetched', 'not_found', 'http_error', 'fetch_error')",
            name="ck_outcome_observation_fetch_status",
        ),
        CheckConstraint(
            "disposition IN ('accepted', 'unresolved', 'not_found', 'rejected', 'fetch_failed')",
            name="ck_outcome_observation_disposition",
        ),
        CheckConstraint(
            "issue IS NULL OR issue IN ("
            "'not_found', 'http_error', 'fetch_error', 'invalid_payload', "
            "'ticker_mismatch', 'not_finalized', 'invalid_result', "
            "'invalid_settlement_time', 'settlement_after_fetch')",
            name="ck_outcome_observation_issue",
        ),
    )

    id: Mapped[str] = mapped_column(String(160), primary_key=True)
    operation_id: Mapped[str | None] = mapped_column(
        ForeignKey("operations.id"),
        index=True,
    )
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    payload_ticker: Mapped[str | None] = mapped_column(String(128), index=True)
    provider: Mapped[str | None] = mapped_column(String(64), index=True)
    endpoint_tier: Mapped[str | None] = mapped_column(String(32), index=True)
    attempted_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    fetched_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    http_status: Mapped[int | None] = mapped_column(Integer)
    fetch_status: Mapped[str | None] = mapped_column(String(32), index=True)
    provider_status: Mapped[str | None] = mapped_column(String(128))
    observed_outcome: Mapped[int | None] = mapped_column(Integer)
    provider_resolved_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime(),
        index=True,
    )
    payload_artifact_hash: Mapped[str | None] = mapped_column(ForeignKey("artifacts.sha256"))
    disposition: Mapped[str] = mapped_column(String(32), index=True)
    issue: Mapped[str | None] = mapped_column(String(64), index=True)


class OutcomeRow(Base):
    __tablename__ = "outcomes"
    __table_args__ = (
        CheckConstraint("outcome IN (0, 1)", name="ck_outcome_binary"),
        Index(
            "uq_outcomes_accepted_observation_id",
            "accepted_observation_id",
            unique=True,
        ),
    )

    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), primary_key=True)
    resolved_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    outcome: Mapped[int] = mapped_column(Integer)
    accepted_observation_id: Mapped[str] = mapped_column(
        ForeignKey("outcome_observations.id"),
    )
    accepted_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    settlement_payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class EvaluationRow(Base):
    """Legacy evaluation rows retained only for historical reads."""

    __tablename__ = "evaluations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    brier_score: Mapped[float] = mapped_column(Float)
    log_loss: Mapped[float] = mapped_column(Float)
    calibration_bucket: Mapped[int] = mapped_column(Integer)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class EvaluationRecordRow(Base):
    __tablename__ = "evaluation_records"
    __table_args__ = (
        CheckConstraint("evaluator_version = 2", name="ck_evaluation_record_version"),
        CheckConstraint(
            "target_kind IN ('agent', 'blind_aggregate', "
            "'final_price_exposed_aggregate', 'market_baseline')",
            name="ck_evaluation_record_target_kind",
        ),
        CheckConstraint(
            "phase IS NULL OR phase IN ('blind', 'blind_revision', 'market_aware')",
            name="ck_evaluation_record_phase",
        ),
        CheckConstraint(
            "(target_kind = 'agent' AND agent_id IS NOT NULL AND phase IS NOT NULL) "
            "OR (target_kind != 'agent' AND agent_id IS NULL AND phase IS NULL)",
            name="ck_evaluation_record_target_identity",
        ),
        CheckConstraint(
            "status IN ('scored', 'excluded')",
            name="ck_evaluation_record_status",
        ),
        CheckConstraint(
            "outcome IS NULL OR outcome IN (0, 1)",
            name="ck_evaluation_record_outcome_binary",
        ),
        CheckConstraint(
            "(status = 'scored' AND probability IS NOT NULL "
            "AND outcome IS NOT NULL AND target_timestamp IS NOT NULL "
            "AND resolved_at IS NOT NULL AND outcome_observation_id IS NOT NULL "
            "AND brier_score IS NOT NULL AND log_loss IS NOT NULL "
            "AND calibration_bucket IS NOT NULL AND exclusion_reason IS NULL "
            "AND exclusion_detail IS NULL) OR "
            "(status = 'excluded' AND brier_score IS NULL AND log_loss IS NULL "
            "AND calibration_bucket IS NULL AND exclusion_reason IS NOT NULL "
            "AND exclusion_detail IS NOT NULL)",
            name="ck_evaluation_record_status_fields",
        ),
        CheckConstraint(
            "status = 'scored' OR "
            "((outcome IS NULL AND resolved_at IS NULL "
            "AND outcome_observation_id IS NULL) OR "
            "(outcome IS NOT NULL AND resolved_at IS NOT NULL "
            "AND outcome_observation_id IS NOT NULL))",
            name="ck_evaluation_record_excluded_outcome_provenance",
        ),
        Index("ix_evaluation_records_run_target", "run_id", "target_id"),
        Index("ix_evaluation_records_market_status", "market_ticker", "status"),
        Index("ix_evaluation_records_cohort_target", "cohort_id", "target_id"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    derivation_hash: Mapped[str] = mapped_column(String(64), index=True)
    source_hash: Mapped[str] = mapped_column(String(64), index=True)
    evaluator_version: Mapped[int] = mapped_column(Integer)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    target_kind: Mapped[str] = mapped_column(String(64), index=True)
    target_id: Mapped[str] = mapped_column(String(256), index=True)
    agent_id: Mapped[str | None] = mapped_column(ForeignKey("agents.id"), index=True)
    phase: Mapped[str | None] = mapped_column(String(64), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    probability: Mapped[float | None] = mapped_column(Float)
    outcome: Mapped[int | None] = mapped_column(Integer)
    target_timestamp: Mapped[datetime | None] = mapped_column(UTCDateTime())
    resolved_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)
    outcome_observation_id: Mapped[str | None] = mapped_column(
        ForeignKey("outcome_observations.id"),
        index=True,
    )
    evaluated_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    brier_score: Mapped[float | None] = mapped_column(Float)
    log_loss: Mapped[float | None] = mapped_column(Float)
    calibration_bucket: Mapped[int | None] = mapped_column(Integer)
    exclusion_reason: Mapped[str | None] = mapped_column(String(64), index=True)
    exclusion_detail: Mapped[str | None] = mapped_column(Text)
    cohort_id: Mapped[str] = mapped_column(String(64), index=True)
    manifest_hash: Mapped[str] = mapped_column(String(64), index=True)
    config_hash: Mapped[str] = mapped_column(
        ForeignKey("config_snapshots.hash"),
        index=True,
    )
    actual_model_fingerprint: Mapped[str] = mapped_column(String(64), index=True)
    research_quality_status: Mapped[str] = mapped_column(String(32), index=True)
    research_quality_version: Mapped[int] = mapped_column(Integer)
    execution_mode: Mapped[str] = mapped_column(String(32), index=True)
    domain: Mapped[str | None] = mapped_column(String(128), index=True)
    source_type: Mapped[str] = mapped_column(String(64), index=True)
    source_id: Mapped[str | None] = mapped_column(String(160))
    source_stage_id: Mapped[int | None] = mapped_column(ForeignKey("run_stages.id"))
    derivation_json: Mapped[dict[str, object]] = mapped_column(JSON)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class ToolCallRow(Base):
    __tablename__ = "tool_calls"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    tool_id: Mapped[str] = mapped_column(String(128), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    input_hash: Mapped[str] = mapped_column(String(64))
    output_hash: Mapped[str | None] = mapped_column(String(64))
    cached: Mapped[bool] = mapped_column(Boolean, default=False, server_default="0")
    succeeded: Mapped[bool] = mapped_column(Boolean, default=True, server_default="1")
    error: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)


class CacheEntryRow(Base):
    __tablename__ = "cache_entries"

    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    namespace: Mapped[str] = mapped_column(String(128), index=True)
    visibility_phase: Mapped[str] = mapped_column(String(64), index=True)
    artifact_hash: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), index=True)


class ConfigSnapshotRow(Base):
    __tablename__ = "config_snapshots"

    hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


ForecastRunRow.market = relationship("MarketRow")
