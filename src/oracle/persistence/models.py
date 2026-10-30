from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from sqlalchemy import (
    JSON,
    BigInteger,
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

from oracle.config import HISTORICAL_GEMINI_MODELS
from oracle.persistence.datetime_type import UTCDateTime

_HISTORICAL_GEMINI_MODEL_SQL = ", ".join(f"'{model}'" for model in HISTORICAL_GEMINI_MODELS)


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
    provider_attempt_id: Mapped[str | None] = mapped_column(
        ForeignKey("provider_attempts.attempt_id"),
        index=True,
    )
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


class ProviderAttemptRow(Base):
    __tablename__ = "provider_attempts"
    __table_args__ = (
        CheckConstraint(
            "schema_version = 'oracle.provider-attempt.start.v1'",
            name="ck_provider_attempt_schema_version",
        ),
        CheckConstraint(
            "provider IN ('vertex', 'firecrawl')",
            name="ck_provider_attempt_provider",
        ),
        CheckConstraint(
            "provider_operation IN ('generate_content', 'search', 'scrape')",
            name="ck_provider_attempt_operation",
        ),
        CheckConstraint(
            "authorized_request_limit > 0",
            name="ck_provider_attempt_authorized_requests",
        ),
        CheckConstraint(
            "length(idempotency_key_hash) = 64 AND length(start_hash) = 64 "
            "AND length(authorization_scope_hash) = 64 "
            "AND attempt_id = 'pat_' || substr(idempotency_key_hash, 1, 40)",
            name="ck_provider_attempt_hash_lengths",
        ),
        CheckConstraint(
            "authorized_firecrawl_credit_estimate IS NULL OR "
            "authorized_firecrawl_credit_estimate >= 0",
            name="ck_provider_attempt_credit_estimate",
        ),
        CheckConstraint(
            "authorized_firecrawl_credit_limit IS NULL OR authorized_firecrawl_credit_limit >= 0",
            name="ck_provider_attempt_credit_limit",
        ),
        CheckConstraint(
            "authorized_at <= started_at AND started_at <= recorded_at",
            name="ck_provider_attempt_timestamp_order",
        ),
        # Changing HISTORICAL_GEMINI_MODELS requires a provider_attempts rebuild
        # migration; exact credit envelopes are enforced by the start validator.
        CheckConstraint(
            "(provider = 'vertex' AND provider_operation = 'generate_content' "
            f"AND model IN ({_HISTORICAL_GEMINI_MODEL_SQL}) "
            "AND authorized_firecrawl_credit_estimate IS NULL "
            "AND authorized_firecrawl_credit_limit IS NULL) OR "
            "(provider = 'firecrawl' AND model IS NULL "
            "AND authorized_request_limit = 1 "
            "AND provider_operation IN ('search', 'scrape') "
            "AND authorized_firecrawl_credit_estimate >= 1 "
            "AND authorized_firecrawl_credit_limit >= authorized_firecrawl_credit_estimate)",
            name="ck_provider_attempt_provider_shape",
        ),
        UniqueConstraint(
            "attempt_id",
            "start_hash",
            "authorization_scope_hash",
            name="uq_provider_attempt_terminal_binding",
        ),
        Index("ix_provider_attempts_owner_started", "owner_operation_id", "started_at"),
        Index("ix_provider_attempts_run_started", "run_id", "started_at"),
        Index("ix_provider_attempts_provider_started", "provider", "started_at"),
    )

    attempt_id: Mapped[str] = mapped_column(String(44), primary_key=True)
    idempotency_key_hash: Mapped[str] = mapped_column(String(64), unique=True)
    start_hash: Mapped[str] = mapped_column(String(64), unique=True)
    schema_version: Mapped[str] = mapped_column(String(64))
    owner_operation_id: Mapped[str] = mapped_column(
        ForeignKey("operations.id"),
        index=True,
    )
    run_id: Mapped[str] = mapped_column(
        ForeignKey("forecast_runs.id"),
        index=True,
    )
    provider: Mapped[str] = mapped_column(String(32), index=True)
    model: Mapped[str | None] = mapped_column(String(256))
    provider_operation: Mapped[str] = mapped_column(String(64), index=True)
    authorization_scope_hash: Mapped[str] = mapped_column(String(64), index=True)
    authorized_request_limit: Mapped[int] = mapped_column(Integer)
    authorized_firecrawl_credit_estimate: Mapped[int | None] = mapped_column(Integer)
    authorized_firecrawl_credit_limit: Mapped[int | None] = mapped_column(Integer)
    authorized_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    recorded_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    metadata_json: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class ProviderAttemptReceiptRow(Base):
    __tablename__ = "provider_attempt_receipts"
    __table_args__ = (
        ForeignKeyConstraint(
            ("attempt_id", "start_hash", "authorization_scope_hash"),
            (
                "provider_attempts.attempt_id",
                "provider_attempts.start_hash",
                "provider_attempts.authorization_scope_hash",
            ),
            name="fk_provider_receipt_start_binding",
        ),
        CheckConstraint(
            "schema_version = 'oracle.provider-attempt.terminal.v1'",
            name="ck_provider_receipt_schema_version",
        ),
        CheckConstraint(
            "length(receipt_hash) = 64 AND length(start_hash) = 64 "
            "AND length(authorization_scope_hash) = 64",
            name="ck_provider_receipt_hash_lengths",
        ),
        CheckConstraint(
            "terminal_status IN ('succeeded', 'error', 'cancelled', 'crashed')",
            name="ck_provider_receipt_terminal_status",
        ),
        CheckConstraint(
            "terminal_error_code IS NULL OR terminal_error_code IN "
            "('authentication', 'authorization', 'rate_limit', 'http', 'transport', "
            "'invalid_response', 'cost_ceiling', 'internal', 'worker_crash', 'unknown')",
            name="ck_provider_receipt_terminal_error_code",
        ),
        CheckConstraint(
            "usage_status IN ('exact', 'estimated', 'incomplete')",
            name="ck_provider_receipt_usage_status",
        ),
        CheckConstraint(
            "observed_request_count_min >= 0 AND "
            "(observed_request_count_max IS NULL OR "
            "observed_request_count_max >= observed_request_count_min)",
            name="ck_provider_receipt_request_range",
        ),
        CheckConstraint(
            "firecrawl_unresolved_credits_min IS NULL OR "
            "firecrawl_unresolved_credits_max IS NULL OR "
            "firecrawl_unresolved_credits_max >= firecrawl_unresolved_credits_min",
            name="ck_provider_receipt_credit_range",
        ),
        CheckConstraint(
            "coalesce(gemini_prompt_tokens, 0) >= 0 "
            "AND coalesce(gemini_thought_tokens, 0) >= 0 "
            "AND coalesce(gemini_output_tokens, 0) >= 0 "
            "AND coalesce(gemini_total_tokens, 0) >= 0 "
            "AND coalesce(gemini_cache_tokens, 0) >= 0 "
            "AND coalesce(gemini_tool_tokens, 0) >= 0 "
            "AND coalesce(firecrawl_reported_credits, 0) >= 0 "
            "AND coalesce(firecrawl_estimated_credits, 0) >= 0 "
            "AND coalesce(firecrawl_unresolved_credits_min, 0) >= 0 "
            "AND coalesce(firecrawl_unresolved_credits_max, 0) >= 0",
            name="ck_provider_receipt_usage_nonnegative",
        ),
        CheckConstraint(
            "observed_request_count_max != 0 OR ("
            "coalesce(gemini_prompt_tokens, 0) = 0 "
            "AND coalesce(gemini_thought_tokens, 0) = 0 "
            "AND coalesce(gemini_output_tokens, 0) = 0 "
            "AND coalesce(gemini_total_tokens, 0) = 0 "
            "AND coalesce(gemini_cache_tokens, 0) = 0 "
            "AND coalesce(gemini_tool_tokens, 0) = 0 "
            "AND coalesce(firecrawl_reported_credits, 0) = 0 "
            "AND coalesce(firecrawl_estimated_credits, 0) = 0 "
            "AND coalesce(firecrawl_unresolved_credits_min, 0) = 0 "
            "AND coalesce(firecrawl_unresolved_credits_max, 0) = 0)",
            name="ck_provider_receipt_zero_request_usage",
        ),
        CheckConstraint(
            "finished_at <= recorded_at",
            name="ck_provider_receipt_timestamp_order",
        ),
        CheckConstraint(
            "((terminal_status IN ('error', 'crashed')) "
            "AND terminal_error_code IS NOT NULL) OR "
            "((terminal_status IN ('succeeded', 'cancelled')) "
            "AND terminal_error_code IS NULL)",
            name="ck_provider_receipt_terminal_error",
        ),
        CheckConstraint(
            "terminal_status != 'crashed' OR usage_status = 'incomplete'",
            name="ck_provider_receipt_crash_incomplete",
        ),
        Index("ix_provider_receipts_finished", "finished_at"),
        Index("ix_provider_receipts_terminal_status", "terminal_status"),
    )

    attempt_id: Mapped[str] = mapped_column(String(44), primary_key=True)
    receipt_hash: Mapped[str] = mapped_column(String(64), unique=True)
    schema_version: Mapped[str] = mapped_column(String(64))
    start_hash: Mapped[str] = mapped_column(String(64))
    authorization_scope_hash: Mapped[str] = mapped_column(String(64))
    terminal_status: Mapped[str] = mapped_column(String(32), index=True)
    usage_status: Mapped[str] = mapped_column(String(32), index=True)
    observed_request_count_min: Mapped[int] = mapped_column(Integer)
    observed_request_count_max: Mapped[int | None] = mapped_column(Integer)

    gemini_prompt_tokens: Mapped[int | None] = mapped_column(Integer)
    gemini_thought_tokens: Mapped[int | None] = mapped_column(Integer)
    gemini_output_tokens: Mapped[int | None] = mapped_column(Integer)
    gemini_total_tokens: Mapped[int | None] = mapped_column(Integer)
    gemini_cache_tokens: Mapped[int | None] = mapped_column(Integer)
    gemini_tool_tokens: Mapped[int | None] = mapped_column(Integer)

    firecrawl_reported_credits: Mapped[int | None] = mapped_column(Integer)
    firecrawl_estimated_credits: Mapped[int | None] = mapped_column(Integer)
    firecrawl_unresolved_credits_min: Mapped[int | None] = mapped_column(Integer)
    firecrawl_unresolved_credits_max: Mapped[int | None] = mapped_column(Integer)

    finished_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    recorded_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    terminal_error_code: Mapped[str | None] = mapped_column(String(32))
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


class CampaignMandateRow(Base):
    __tablename__ = "campaign_mandates"
    __table_args__ = (
        CheckConstraint("version > 0", name="ck_campaign_mandate_version_positive"),
        CheckConstraint("bankroll_microdollars > 0", name="ck_campaign_bankroll_positive"),
        UniqueConstraint("id", "version", name="uq_campaign_mandate_version"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    version: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    starts_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    expires_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    bankroll_microdollars: Mapped[int] = mapped_column(BigInteger)
    mandate_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class CampaignMandateEndingRow(Base):
    """Mandates are immutable, so an operator end is recorded beside them."""

    __tablename__ = "campaign_mandate_endings"

    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), primary_key=True)
    ended_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    reason: Mapped[str] = mapped_column(Text)


class CampaignSupervisorStateRow(Base):
    """Latest supervisor health, overwritten each tick; history lives in trading alerts."""

    __tablename__ = "campaign_supervisor_state"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_campaign_supervisor_state_singleton"),
        CheckConstraint(
            "pin_status IN ('unchecked', 'match', 'mismatch', 'error')",
            name="ck_campaign_supervisor_pin_status",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime())
    mandate_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    pin_status: Mapped[str] = mapped_column(String(16))
    pin_checked_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    pin_detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    last_tick_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    last_tick_errors: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_outcome_sync_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class TradingRuntimeStateRow(Base):
    __tablename__ = "trading_runtime_state"
    __table_args__ = (
        CheckConstraint("id = 1", name="ck_trading_runtime_singleton"),
        CheckConstraint("version > 0", name="ck_trading_runtime_version_positive"),
        CheckConstraint(
            "forecast_mode IN ('deterministic', 'replay', 'provider_backed')",
            name="ck_trading_runtime_forecast_mode",
        ),
        CheckConstraint(
            "trading_mode IN ('disabled', 'paper', 'demo', 'live')",
            name="ck_trading_runtime_trading_mode",
        ),
        CheckConstraint(
            "account_environment IN ('none', 'kalshi_demo', 'kalshi_production')",
            name="ck_trading_runtime_account_environment",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    version: Mapped[int] = mapped_column(Integer)
    forecast_mode: Mapped[str] = mapped_column(String(32))
    trading_mode: Mapped[str] = mapped_column(String(32))
    account_environment: Mapped[str] = mapped_column(String(32))
    risk_halted: Mapped[bool] = mapped_column(Boolean, default=False)
    emergency_stopped: Mapped[bool] = mapped_column(Boolean, default=False)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime())


class ContractVersionRow(Base):
    __tablename__ = "contract_versions"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    ticker: Mapped[str] = mapped_column(String(128), index=True)
    event_ticker: Mapped[str] = mapped_column(String(128), index=True)
    category: Mapped[str] = mapped_column(String(128), index=True)
    close_time: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    content_hash: Mapped[str] = mapped_column(String(64), index=True)
    supersedes_id: Mapped[str | None] = mapped_column(ForeignKey("contract_versions.id"))
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class UniverseDecisionRow(Base):
    __tablename__ = "universe_decisions"
    __table_args__ = (
        CheckConstraint("included IN (0, 1)", name="ck_universe_decision_included"),
        CheckConstraint(
            "score_bps IS NULL OR (score_bps >= 0 AND score_bps <= 10000)",
            name="ck_universe_decision_score",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    scan_id: Mapped[str] = mapped_column(String(128), index=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    included: Mapped[bool] = mapped_column(Boolean)
    reason_code: Mapped[str] = mapped_column(String(64), index=True)
    reason_detail: Mapped[str | None] = mapped_column(Text)
    score_bps: Mapped[int | None] = mapped_column(Integer)
    decided_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class UniverseScanRow(Base):
    __tablename__ = "universe_scans"
    __table_args__ = (
        CheckConstraint("page_count >= 0", name="ck_universe_scan_page_count"),
        CheckConstraint(
            "status IN ('running', 'completed', 'failed', 'cancelled')",
            name="ck_universe_scan_status",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    min_close_time: Mapped[datetime] = mapped_column(UTCDateTime())
    max_close_time: Mapped[datetime] = mapped_column(UTCDateTime())
    page_count: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(16), index=True)
    error_code: Mapped[str | None] = mapped_column(String(64))
    funnel: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)


class UniverseObservationRow(Base):
    __tablename__ = "universe_observations"
    __table_args__ = (
        UniqueConstraint("scan_id", "ordinal", name="uq_universe_observation_ordinal"),
        CheckConstraint("ordinal > 0", name="ck_universe_observation_ordinal"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    scan_id: Mapped[str] = mapped_column(ForeignKey("universe_scans.id"), index=True)
    ordinal: Mapped[int] = mapped_column(Integer)
    ticker: Mapped[str | None] = mapped_column(String(128), index=True)
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    payload_hash: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict[str, object]] = mapped_column(JSON)
    parse_error_code: Mapped[str | None] = mapped_column(String(64))


class ProviderBudgetReservationRow(Base):
    __tablename__ = "provider_budget_reservations"
    __table_args__ = (
        UniqueConstraint("mandate_id", "job_id", name="uq_provider_budget_job"),
        CheckConstraint("forecast_count > 0", name="ck_provider_budget_forecasts"),
        CheckConstraint("gemini_calls >= 0", name="ck_provider_budget_gemini"),
        CheckConstraint("provider_attempts >= 0", name="ck_provider_budget_attempts"),
        CheckConstraint("firecrawl_searches >= 0", name="ck_provider_budget_searches"),
        CheckConstraint("firecrawl_scrapes >= 0", name="ck_provider_budget_scrapes"),
        CheckConstraint("firecrawl_credits >= 0", name="ck_provider_budget_credits"),
        CheckConstraint("input_tokens >= 0", name="ck_provider_budget_input_tokens"),
        CheckConstraint("output_tokens >= 0", name="ck_provider_budget_output_tokens"),
        CheckConstraint("cost_microdollars >= 0", name="ck_provider_budget_cost"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    mandate_hash: Mapped[str] = mapped_column(String(64))
    job_id: Mapped[str] = mapped_column(String(128))
    budget_date: Mapped[str] = mapped_column(String(10), index=True)
    reserved_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    forecast_count: Mapped[int] = mapped_column(Integer)
    gemini_calls: Mapped[int] = mapped_column(Integer)
    provider_attempts: Mapped[int] = mapped_column(Integer)
    firecrawl_searches: Mapped[int] = mapped_column(Integer)
    firecrawl_scrapes: Mapped[int] = mapped_column(Integer)
    firecrawl_credits: Mapped[int] = mapped_column(Integer)
    input_tokens: Mapped[int] = mapped_column(BigInteger)
    output_tokens: Mapped[int] = mapped_column(BigInteger)
    cost_microdollars: Mapped[int] = mapped_column(BigInteger)
    reservation_hash: Mapped[str] = mapped_column(String(64), unique=True)


class ProviderBudgetFinalizationRow(Base):
    __tablename__ = "provider_budget_finalizations"
    __table_args__ = (
        CheckConstraint("forecast_count >= 0", name="ck_provider_final_forecasts"),
        CheckConstraint("gemini_calls >= 0", name="ck_provider_final_gemini"),
        CheckConstraint("provider_attempts >= 0", name="ck_provider_final_attempts"),
        CheckConstraint("firecrawl_searches >= 0", name="ck_provider_final_searches"),
        CheckConstraint("firecrawl_scrapes >= 0", name="ck_provider_final_scrapes"),
        CheckConstraint("firecrawl_credits >= 0", name="ck_provider_final_credits"),
        CheckConstraint("input_tokens >= 0", name="ck_provider_final_input_tokens"),
        CheckConstraint("output_tokens >= 0", name="ck_provider_final_output_tokens"),
        CheckConstraint("cost_microdollars >= 0", name="ck_provider_final_cost"),
    )

    reservation_id: Mapped[str] = mapped_column(
        ForeignKey("provider_budget_reservations.id"), primary_key=True
    )
    finalized_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    forecast_count: Mapped[int] = mapped_column(Integer)
    gemini_calls: Mapped[int] = mapped_column(Integer)
    provider_attempts: Mapped[int] = mapped_column(Integer)
    firecrawl_searches: Mapped[int] = mapped_column(Integer)
    firecrawl_scrapes: Mapped[int] = mapped_column(Integer)
    firecrawl_credits: Mapped[int] = mapped_column(Integer)
    input_tokens: Mapped[int] = mapped_column(BigInteger)
    output_tokens: Mapped[int] = mapped_column(BigInteger)
    cost_microdollars: Mapped[int] = mapped_column(BigInteger)
    finalization_hash: Mapped[str] = mapped_column(String(64), unique=True)
    # Promotional credit against cost_microdollars (gross); NULL predates credit pricing.
    credit_microdollars: Mapped[int | None] = mapped_column(BigInteger, nullable=True)


class ForecastJobRow(Base):
    __tablename__ = "forecast_jobs"
    __table_args__ = (
        UniqueConstraint(
            "mandate_id",
            "contract_version_id",
            name="uq_forecast_job_contract",
        ),
        CheckConstraint(
            "status IN ('scheduled', 'running', 'completed', 'failed', 'cancelled', 'invalidated')",
            name="ck_forecast_job_status",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    scan_id: Mapped[str] = mapped_column(ForeignKey("universe_scans.id"), index=True)
    universe_decision_id: Mapped[str] = mapped_column(
        ForeignKey("universe_decisions.id"), unique=True
    )
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"), index=True)
    provider_reservation_id: Mapped[str] = mapped_column(
        ForeignKey("provider_budget_reservations.id"), unique=True
    )
    scheduled_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    rank: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    research_quality: Mapped[str | None] = mapped_column(String(16), nullable=True)
    # Null on jobs scheduled before migration 26; those fall back to the contract close.
    trade_cutoff_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    # A restart can interrupt a dispatch before paid work starts; the job is then
    # re-dispatched under the next generation's idempotency key.
    dispatch_generation: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    dispatched_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    retry_after: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class AlphaSignalRow(Base):
    __tablename__ = "alpha_signals"
    __table_args__ = (
        CheckConstraint("probability_bps BETWEEN 0 AND 10000", name="ck_signal_probability"),
        CheckConstraint("interval_lower_bps BETWEEN 0 AND probability_bps", name="ck_signal_lower"),
        CheckConstraint(
            "interval_upper_bps BETWEEN probability_bps AND 10000",
            name="ck_signal_upper",
        ),
        CheckConstraint("limit_price_units BETWEEN 0 AND 10000", name="ck_signal_price"),
        CheckConstraint("fee_microdollars >= 0", name="ck_signal_fee"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    strategy: Mapped[str] = mapped_column(String(32), index=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    probability_bps: Mapped[int] = mapped_column(Integer)
    interval_lower_bps: Mapped[int] = mapped_column(Integer)
    interval_upper_bps: Mapped[int] = mapped_column(Integer)
    side: Mapped[str] = mapped_column(String(8))
    limit_price_units: Mapped[int] = mapped_column(Integer)
    fee_microdollars: Mapped[int] = mapped_column(BigInteger)
    point_edge_bps: Mapped[int] = mapped_column(Integer)
    conservative_edge_bps: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    signal_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class FavoriteScanSignalRow(Base):
    """A favorite baseline buy signal taken straight from a scan, with no forecast behind it.

    Signals of forecast runs live in alpha_signals, whose run reference is mandatory.
    """

    __tablename__ = "favorite_scan_signals"
    __table_args__ = (
        CheckConstraint("limit_price_units BETWEEN 0 AND 10000", name="ck_favorite_scan_price"),
        CheckConstraint("fee_microdollars >= 0", name="ck_favorite_scan_fee"),
        CheckConstraint("side IN ('yes', 'no')", name="ck_favorite_scan_side"),
        CheckConstraint("length(signal_hash) = 64", name="ck_favorite_scan_hash"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    scan_id: Mapped[str] = mapped_column(ForeignKey("universe_scans.id"), index=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    ticker: Mapped[str] = mapped_column(String(128), index=True)
    event_ticker: Mapped[str] = mapped_column(String(128), index=True)
    side: Mapped[str] = mapped_column(String(8))
    limit_price_units: Mapped[int] = mapped_column(Integer)
    fee_microdollars: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    signal_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class AllocationPlanRow(Base):
    __tablename__ = "allocation_plans"
    __table_args__ = (CheckConstraint("reserved_microdollars >= 0", name="ck_allocation_reserved"),)

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    strategy: Mapped[str] = mapped_column(String(32), index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    expected_profit_microdollars: Mapped[int] = mapped_column(BigInteger)
    conservative_profit_microdollars: Mapped[int] = mapped_column(BigInteger)
    reserved_microdollars: Mapped[int] = mapped_column(BigInteger)
    plan_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class RiskDecisionRow(Base):
    __tablename__ = "risk_decisions"
    __table_args__ = (
        CheckConstraint(
            "disposition IN ('approved', 'reduced', 'rejected')",
            name="ck_risk_decision_disposition",
        ),
        CheckConstraint("approved_quantity_units >= 0", name="ck_risk_quantity"),
        CheckConstraint("approved_reservation_microdollars >= 0", name="ck_risk_reservation"),
        CheckConstraint("risk_state_version > 0", name="ck_risk_state_version"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    allocation_plan_id: Mapped[str] = mapped_column(ForeignKey("allocation_plans.id"), unique=True)
    disposition: Mapped[str] = mapped_column(String(16), index=True)
    approved_quantity_units: Mapped[int] = mapped_column(BigInteger)
    approved_reservation_microdollars: Mapped[int] = mapped_column(BigInteger)
    risk_state_version: Mapped[int] = mapped_column(Integer)
    decided_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    decision_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class OrderIntentRow(Base):
    __tablename__ = "order_intents"
    __table_args__ = (
        CheckConstraint(
            "quantity_units > 0 AND quantity_units <= 922337203685477",
            name="ck_order_intent_quantity",
        ),
        CheckConstraint("limit_price_units BETWEEN 0 AND 10000", name="ck_order_intent_price"),
        CheckConstraint(
            "broker IN ('paper', 'kalshi_demo', 'kalshi_live')",
            name="ck_order_intent_broker",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    client_order_id: Mapped[str] = mapped_column(String(128), unique=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    strategy: Mapped[str] = mapped_column(String(32), index=True)
    allocation_plan_id: Mapped[str] = mapped_column(ForeignKey("allocation_plans.id"))
    risk_decision_id: Mapped[str] = mapped_column(ForeignKey("risk_decisions.id"))
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    ticker: Mapped[str] = mapped_column(String(128), index=True)
    side: Mapped[str] = mapped_column(String(8))
    quantity_units: Mapped[int] = mapped_column(BigInteger)
    limit_price_units: Mapped[int] = mapped_column(Integer)
    broker: Mapped[str] = mapped_column(String(32), index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    mandate_hash: Mapped[str] = mapped_column(String(64))
    intent_hash: Mapped[str] = mapped_column(String(64), unique=True)


class OrderEventRow(Base):
    __tablename__ = "order_events"
    __table_args__ = (
        CheckConstraint("sequence > 0", name="ck_order_event_sequence"),
        CheckConstraint(
            "quantity_units IS NULL OR (quantity_units > 0 AND quantity_units <= 922337203685477)",
            name="ck_order_event_quantity",
        ),
        CheckConstraint(
            "price_units IS NULL OR price_units BETWEEN 0 AND 10000",
            name="ck_order_event_price",
        ),
    )

    order_intent_id: Mapped[str] = mapped_column(ForeignKey("order_intents.id"), primary_key=True)
    sequence: Mapped[int] = mapped_column(Integer, primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), index=True)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    broker_order_id: Mapped[str | None] = mapped_column(String(128), index=True)
    quantity_units: Mapped[int | None] = mapped_column(BigInteger)
    price_units: Mapped[int | None] = mapped_column(Integer)
    detail: Mapped[str | None] = mapped_column(Text)
    previous_hash: Mapped[str | None] = mapped_column(String(64))
    event_hash: Mapped[str] = mapped_column(String(64))


class FillRow(Base):
    __tablename__ = "fills"
    __table_args__ = (
        CheckConstraint(
            "quantity_units > 0 AND quantity_units <= 922337203685477",
            name="ck_fill_quantity",
        ),
        CheckConstraint("price_units BETWEEN 0 AND 10000", name="ck_fill_price"),
        CheckConstraint(
            "principal_microdollars = price_units * quantity_units",
            name="ck_fill_principal",
        ),
        CheckConstraint("fee_microdollars >= 0", name="ck_fill_fee"),
        UniqueConstraint("order_intent_id", "broker_fill_id", name="uq_fill_broker_identity"),
        ForeignKeyConstraint(
            ["order_intent_id", "order_event_sequence"],
            ["order_events.order_intent_id", "order_events.sequence"],
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    order_intent_id: Mapped[str] = mapped_column(String(128), index=True)
    order_event_sequence: Mapped[int] = mapped_column(Integer)
    broker_fill_id: Mapped[str | None] = mapped_column(String(128))
    quantity_units: Mapped[int] = mapped_column(BigInteger)
    price_units: Mapped[int] = mapped_column(Integer)
    principal_microdollars: Mapped[int] = mapped_column(BigInteger)
    fee_microdollars: Mapped[int] = mapped_column(BigInteger)
    filled_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class LedgerPostingRow(Base):
    __tablename__ = "ledger_postings"
    __table_args__ = (
        CheckConstraint("posting_index >= 0", name="ck_ledger_posting_index"),
        CheckConstraint("amount_microdollars != 0", name="ck_ledger_posting_nonzero"),
    )

    transaction_id: Mapped[str] = mapped_column(
        ForeignKey("ledger_transactions.id", deferrable=True, initially="DEFERRED"),
        primary_key=True,
    )
    posting_index: Mapped[int] = mapped_column(Integer, primary_key=True)
    account: Mapped[str] = mapped_column(String(32), index=True)
    amount_microdollars: Mapped[int] = mapped_column(BigInteger)
    reference_type: Mapped[str] = mapped_column(String(64), index=True)
    reference_id: Mapped[str] = mapped_column(String(128), index=True)


class LedgerTransactionRow(Base):
    __tablename__ = "ledger_transactions"
    __table_args__ = (
        CheckConstraint("sequence > 0", name="ck_ledger_transaction_sequence"),
        UniqueConstraint("portfolio_id", "sequence", name="uq_ledger_portfolio_sequence"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    portfolio_id: Mapped[str] = mapped_column(String(128), index=True)
    sequence: Mapped[int] = mapped_column(Integer)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    previous_hash: Mapped[str | None] = mapped_column(String(64))
    transaction_hash: Mapped[str] = mapped_column(String(64), unique=True)


class PositionRow(Base):
    __tablename__ = "positions"
    __table_args__ = (
        CheckConstraint("version > 0", name="ck_position_version"),
        CheckConstraint(
            "quantity_units >= 0 AND quantity_units <= 922337203685477",
            name="ck_position_quantity",
        ),
        CheckConstraint("cost_microdollars >= 0", name="ck_position_cost"),
        CheckConstraint("fees_microdollars >= 0", name="ck_position_fees"),
        UniqueConstraint(
            "portfolio_id",
            "contract_version_id",
            "side",
            name="uq_position_contract_side",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    portfolio_id: Mapped[str] = mapped_column(String(128), index=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    strategy: Mapped[str] = mapped_column(String(32), index=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    side: Mapped[str] = mapped_column(String(8))
    quantity_units: Mapped[int] = mapped_column(BigInteger)
    cost_microdollars: Mapped[int] = mapped_column(BigInteger)
    fees_microdollars: Mapped[int] = mapped_column(BigInteger)
    as_of_ledger_sequence: Mapped[int] = mapped_column(BigInteger)
    version: Mapped[int] = mapped_column(Integer)
    research_quality: Mapped[str | None] = mapped_column(String(16), nullable=True)


class ValuationRow(Base):
    __tablename__ = "valuations"
    __table_args__ = (
        CheckConstraint("exit_fee_microdollars >= 0", name="ck_valuation_fee"),
        CheckConstraint(
            "executable_exit_price_units IS NULL OR "
            "executable_exit_price_units BETWEEN 0 AND 10000",
            name="ck_valuation_price",
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    position_id: Mapped[str] = mapped_column(ForeignKey("positions.id"), index=True)
    valued_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    executable_exit_price_units: Mapped[int | None] = mapped_column(Integer)
    exit_fee_microdollars: Mapped[int] = mapped_column(BigInteger)
    market_value_microdollars: Mapped[int] = mapped_column(BigInteger)
    unrealized_pnl_microdollars: Mapped[int] = mapped_column(BigInteger)
    source_snapshot_hash: Mapped[str] = mapped_column(String(64))


class PortfolioEquityMarkRow(Base):
    """Append-only equity observations; the running peak is the drawdown high-water mark."""

    __tablename__ = "portfolio_equity_marks"
    __table_args__ = (
        CheckConstraint("peak_equity_microdollars >= equity_microdollars", name="ck_equity_peak"),
        CheckConstraint("drawdown_bps BETWEEN 0 AND 10000", name="ck_equity_drawdown"),
        CheckConstraint("fallback_marked_positions >= 0", name="ck_equity_fallbacks"),
        UniqueConstraint("portfolio_id", "sequence", name="uq_equity_mark_sequence"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    portfolio_id: Mapped[str] = mapped_column(String(128), index=True)
    sequence: Mapped[int] = mapped_column(Integer)
    marked_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    equity_microdollars: Mapped[int] = mapped_column(BigInteger)
    peak_equity_microdollars: Mapped[int] = mapped_column(BigInteger)
    drawdown_bps: Mapped[int] = mapped_column(Integer)
    fallback_marked_positions: Mapped[int] = mapped_column(Integer)


class PortfolioRiskHaltRow(Base):
    """A durable drawdown halt for one strategy portfolio; siblings keep trading."""

    __tablename__ = "portfolio_risk_halts"

    portfolio_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    strategy: Mapped[str] = mapped_column(String(64))
    halted_at: Mapped[datetime] = mapped_column(UTCDateTime())
    risk_decision_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    detail: Mapped[str] = mapped_column(Text)


class ForecastTriageRow(Base):
    """The one-call blind triage verdict of a forecast run, written with the run graph."""

    __tablename__ = "forecast_triage_results"

    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), primary_key=True)
    worth_forecasting: Mapped[bool] = mapped_column(Boolean)
    rule_risk_flags: Mapped[list[str]] = mapped_column(JSON)
    llm_call_sequence: Mapped[int | None] = mapped_column(Integer, nullable=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class ForecastJobSelectionRow(Base):
    """How a campaign job was chosen, so selection bias can be measured afterwards."""

    __tablename__ = "forecast_job_selections"
    __table_args__ = (
        CheckConstraint(
            "selection_mode IN ('ranked', 'exploration')", name="ck_job_selection_mode"
        ),
    )

    job_id: Mapped[str] = mapped_column(ForeignKey("forecast_jobs.id"), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    selection_mode: Mapped[str] = mapped_column(String(16), index=True)
    selection_seed: Mapped[str] = mapped_column(String(64))
    eligible_count: Mapped[int] = mapped_column(Integer)
    selected_at: Mapped[datetime] = mapped_column(UTCDateTime())


class ForecastJobRuleRiskRow(Base):
    """The triage verdict and rule-risk flags a finished campaign job carries."""

    __tablename__ = "forecast_job_rule_risks"

    job_id: Mapped[str] = mapped_column(ForeignKey("forecast_jobs.id"), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    worth_forecasting: Mapped[bool] = mapped_column(Boolean)
    rule_risk_flags: Mapped[list[str]] = mapped_column(JSON)
    recorded_at: Mapped[datetime] = mapped_column(UTCDateTime())


class PositionRuleRiskRow(Base):
    """Rule-risk flags behind an order, keyed to the position it opens or adds to."""

    __tablename__ = "position_rule_risks"
    __table_args__ = (
        CheckConstraint("market_cap_bps BETWEEN 0 AND 10000", name="ck_position_rule_risk_cap"),
    )

    order_intent_id: Mapped[str] = mapped_column(ForeignKey("order_intents.id"), primary_key=True)
    portfolio_id: Mapped[str] = mapped_column(String(128), index=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"))
    side: Mapped[str] = mapped_column(String(8))
    rule_risk_flags: Mapped[list[str]] = mapped_column(JSON)
    market_cap_bps: Mapped[int] = mapped_column(Integer)
    recorded_at: Mapped[datetime] = mapped_column(UTCDateTime())


class ForecastMarkoutRow(Base):
    """One market midpoint observation at a fixed horizon around a forecast's reveal."""

    __tablename__ = "forecast_markouts"
    __table_args__ = (
        CheckConstraint(
            "horizon IN ('pre_7d', 'pre_24h', 'post_1h', 'post_6h', 'post_24h', 'cutoff')",
            name="ck_markout_horizon",
        ),
        CheckConstraint(
            "mid_units IS NULL OR mid_units BETWEEN 0 AND 10000", name="ck_markout_mid"
        ),
        UniqueConstraint("run_id", "horizon", name="uq_markout_run_horizon"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    horizon: Mapped[str] = mapped_column(String(16))
    target_at: Mapped[datetime] = mapped_column(UTCDateTime())
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime())
    mid_units: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source: Mapped[str] = mapped_column(String(16))


class ForecastMarkoutAttemptRow(Base):
    """One failed attempt to observe a markout; enough of them abandon the horizon."""

    __tablename__ = "forecast_markout_attempts"
    __table_args__ = (
        CheckConstraint(
            "horizon IN ('pre_7d', 'pre_24h', 'post_1h', 'post_6h', 'post_24h', 'cutoff')",
            name="ck_markout_attempt_horizon",
        ),
        CheckConstraint("attempt > 0", name="ck_markout_attempt_number"),
        UniqueConstraint("run_id", "horizon", "attempt", name="uq_markout_attempt"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    horizon: Mapped[str] = mapped_column(String(16))
    attempt: Mapped[int] = mapped_column(Integer)
    attempted_at: Mapped[datetime] = mapped_column(UTCDateTime())
    error_type: Mapped[str] = mapped_column(String(128))
    error_detail: Mapped[str] = mapped_column(Text)


class DecisionRecentMoveRow(Base):
    """The recent market move an LLM buy was checked against, blocked or not."""

    __tablename__ = "decision_recent_moves"

    risk_decision_id: Mapped[str] = mapped_column(ForeignKey("risk_decisions.id"), primary_key=True)
    signal_id: Mapped[str] = mapped_column(ForeignKey("alpha_signals.id"), index=True)
    forecast_at: Mapped[datetime] = mapped_column(UTCDateTime())
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime())
    move_1h_units: Mapped[int | None] = mapped_column(Integer, nullable=True)
    move_3h_units: Mapped[int | None] = mapped_column(Integer, nullable=True)
    move_6h_units: Mapped[int | None] = mapped_column(Integer, nullable=True)
    threshold_units: Mapped[int] = mapped_column(Integer)
    blocking_horizon: Mapped[str | None] = mapped_column(String(8), nullable=True)
    blocked: Mapped[bool] = mapped_column(Boolean)


class MarketTradePrintRow(Base):
    """One public Kalshi trade print, recorded once by its venue trade id."""

    __tablename__ = "market_trade_prints"
    __table_args__ = (
        CheckConstraint("yes_price_units BETWEEN 0 AND 10000", name="ck_trade_print_yes_price"),
        CheckConstraint("no_price_units BETWEEN 0 AND 10000", name="ck_trade_print_no_price"),
        CheckConstraint(
            "count_units > 0 AND count_units <= 922337203685477", name="ck_trade_print_count"
        ),
        CheckConstraint(
            "taker_outcome_side IN ('yes', 'no')", name="ck_trade_print_taker_outcome_side"
        ),
        CheckConstraint("length(payload_hash) = 64", name="ck_trade_print_payload_hash"),
        Index("ix_market_trade_prints_ticker_created", "ticker", "created_time"),
    )

    trade_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    ticker: Mapped[str] = mapped_column(String(128))
    yes_price_units: Mapped[int] = mapped_column(Integer)
    no_price_units: Mapped[int] = mapped_column(Integer)
    count_units: Mapped[int] = mapped_column(BigInteger)
    taker_outcome_side: Mapped[str] = mapped_column(String(8))
    is_block_trade: Mapped[bool] = mapped_column(Boolean)
    created_time: Mapped[datetime] = mapped_column(UTCDateTime())
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime())
    payload_hash: Mapped[str] = mapped_column(String(64))


class MakerQuoteRow(Base):
    """The book and schedule a resting maker order was posted against."""

    __tablename__ = "maker_quotes"
    __table_args__ = (
        CheckConstraint("fillable_after > posted_at", name="ck_maker_quote_latency"),
        CheckConstraint("queue_ahead_units >= 0", name="ck_maker_quote_queue"),
        CheckConstraint("reserved_microdollars > 0", name="ck_maker_quote_reserved"),
        CheckConstraint("length(orderbook_hash) = 64", name="ck_maker_quote_book_hash"),
    )

    order_intent_id: Mapped[str] = mapped_column(ForeignKey("order_intents.id"), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    event_ticker: Mapped[str] = mapped_column(String(128), index=True)
    event_starts_at: Mapped[datetime] = mapped_column(UTCDateTime())
    milestone_id: Mapped[str] = mapped_column(String(128))
    posted_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    fillable_after: Mapped[datetime] = mapped_column(UTCDateTime())
    yes_mid_units: Mapped[int] = mapped_column(Integer)
    fair_yes_units: Mapped[int] = mapped_column(Integer)
    best_yes_bid_units: Mapped[int] = mapped_column(Integer)
    best_yes_ask_units: Mapped[int] = mapped_column(Integer)
    queue_ahead_units: Mapped[int] = mapped_column(BigInteger)
    reserved_microdollars: Mapped[int] = mapped_column(BigInteger)
    orderbook_hash: Mapped[str] = mapped_column(String(64))


class MakerFillSourceRow(Base):
    """The public trade print that filled one paper maker fill; a print fills an order once."""

    __tablename__ = "maker_fill_sources"
    __table_args__ = (
        UniqueConstraint("order_intent_id", "trade_id", name="uq_maker_fill_source_trade"),
    )

    fill_id: Mapped[str] = mapped_column(ForeignKey("fills.id"), primary_key=True)
    order_intent_id: Mapped[str] = mapped_column(ForeignKey("order_intents.id"), index=True)
    trade_id: Mapped[str] = mapped_column(ForeignKey("market_trade_prints.trade_id"))


class SettlementVersionRow(Base):
    __tablename__ = "settlement_versions"
    __table_args__ = (
        CheckConstraint("version > 0", name="ck_settlement_version"),
        CheckConstraint(
            "result IN ('yes', 'no', 'void', 'scalar')",
            name="ck_settlement_result",
        ),
        CheckConstraint("payout_price_units BETWEEN 0 AND 10000", name="ck_settlement_payout"),
        UniqueConstraint("contract_version_id", "version", name="uq_settlement_contract_version"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    contract_version_id: Mapped[str] = mapped_column(ForeignKey("contract_versions.id"), index=True)
    version: Mapped[int] = mapped_column(Integer)
    result: Mapped[str] = mapped_column(String(8))
    payout_price_units: Mapped[int] = mapped_column(Integer)
    settled_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    observed_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    supersedes_id: Mapped[str | None] = mapped_column(ForeignKey("settlement_versions.id"))
    source_hash: Mapped[str] = mapped_column(String(64))


class ReconciliationRunRow(Base):
    __tablename__ = "reconciliation_runs"

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    broker: Mapped[str] = mapped_column(String(32), index=True)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    status: Mapped[str] = mapped_column(String(16), index=True)
    checked_through: Mapped[datetime | None] = mapped_column(UTCDateTime())
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class TradingAlertRow(Base):
    __tablename__ = "trading_alerts"
    __table_args__ = (CheckConstraint("version > 0", name="ck_trading_alert_version"),)

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    code: Mapped[str] = mapped_column(String(64), index=True)
    severity: Mapped[str] = mapped_column(String(16), index=True)
    status: Mapped[str] = mapped_column(String(16), index=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    detail: Mapped[str] = mapped_column(Text)
    related_type: Mapped[str | None] = mapped_column(String(64))
    related_id: Mapped[str | None] = mapped_column(String(128))
    acknowledged_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    resolved_at: Mapped[datetime | None] = mapped_column(UTCDateTime())
    version: Mapped[int] = mapped_column(Integer)


class BrowserActionReceiptRow(Base):
    __tablename__ = "browser_action_receipts"
    __table_args__ = (
        CheckConstraint("length(idempotency_key_hash) = 64", name="ck_browser_action_key_hash"),
        CheckConstraint("length(request_hash) = 64", name="ck_browser_action_request_hash"),
        CheckConstraint("resource_version > 0", name="ck_browser_action_resource_version"),
        UniqueConstraint("action", "idempotency_key_hash", name="uq_browser_action_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    action: Mapped[str] = mapped_column(String(64), index=True)
    idempotency_key_hash: Mapped[str] = mapped_column(String(64))
    request_hash: Mapped[str] = mapped_column(String(64))
    resource_version: Mapped[int] = mapped_column(Integer)
    status_code: Mapped[int] = mapped_column(Integer)
    response_payload: Mapped[dict[str, object]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)


class TradingEventRow(Base):
    __tablename__ = "trading_events"
    __table_args__ = (
        CheckConstraint("resource_version > 0", name="ck_trading_event_resource_version"),
        CheckConstraint(
            "previous_hash IS NULL OR length(previous_hash) = 64",
            name="ck_trading_event_previous_hash",
        ),
        CheckConstraint("length(event_hash) = 64", name="ck_trading_event_hash"),
    )

    sequence: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    topic: Mapped[str] = mapped_column(String(64), index=True)
    resource_type: Mapped[str] = mapped_column(String(64), index=True)
    resource_id: Mapped[str] = mapped_column(String(128), index=True)
    resource_version: Mapped[int] = mapped_column(Integer)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    previous_hash: Mapped[str | None] = mapped_column(String(64))
    event_hash: Mapped[str] = mapped_column(String(64), unique=True)


class TradingCohortRow(Base):
    __tablename__ = "trading_cohorts"
    __table_args__ = (
        CheckConstraint("strategy IN ('blind', 'price_aware')", name="ck_trading_cohort_strategy"),
        CheckConstraint("length(cohort_hash) = 64", name="ck_trading_cohort_hash"),
        CheckConstraint("length(mandate_hash) = 64", name="ck_trading_cohort_mandate_hash"),
        UniqueConstraint(
            "mandate_id",
            "strategy",
            "cohort_hash",
            name="uq_trading_cohort_identity",
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    mandate_id: Mapped[str] = mapped_column(ForeignKey("campaign_mandates.id"), index=True)
    mandate_hash: Mapped[str] = mapped_column(String(64), index=True)
    strategy: Mapped[str] = mapped_column(String(32), index=True)
    cohort_hash: Mapped[str] = mapped_column(String(64), unique=True)
    registered_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    campaign_started_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    identity_payload: Mapped[dict[str, object]] = mapped_column(JSON)


class ProviderRateCardRow(Base):
    __tablename__ = "provider_rate_cards"
    __table_args__ = (
        CheckConstraint("length(rate_card_hash) = 64", name="ck_provider_rate_card_hash"),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    provider: Mapped[str] = mapped_column(String(64), index=True)
    service: Mapped[str] = mapped_column(String(128), index=True)
    effective_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    captured_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    rate_card_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class CampaignEvaluationSnapshotRow(Base):
    __tablename__ = "campaign_evaluation_snapshots"
    __table_args__ = (
        CheckConstraint("length(snapshot_hash) = 64", name="ck_campaign_snapshot_hash"),
        CheckConstraint("bootstrap_seed >= 0", name="ck_campaign_snapshot_seed"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    cohort_id: Mapped[str] = mapped_column(ForeignKey("trading_cohorts.id"), index=True)
    evaluated_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    data_through: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    bootstrap_seed: Mapped[int] = mapped_column(BigInteger)
    snapshot_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class PromotionReportRow(Base):
    __tablename__ = "promotion_reports"
    __table_args__ = (
        CheckConstraint("eligible IN (0, 1)", name="ck_promotion_report_eligible"),
        CheckConstraint("length(report_hash) = 64", name="ck_promotion_report_hash"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    cohort_id: Mapped[str] = mapped_column(ForeignKey("trading_cohorts.id"), index=True)
    snapshot_id: Mapped[str] = mapped_column(
        ForeignKey("campaign_evaluation_snapshots.id"), index=True
    )
    evaluated_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    eligible: Mapped[bool] = mapped_column(Boolean, index=True)
    report_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


class PromotionCertificateRow(Base):
    __tablename__ = "promotion_certificates"
    __table_args__ = (
        CheckConstraint("length(certificate_hash) = 64", name="ck_promotion_certificate_hash"),
        UniqueConstraint("cohort_id", "report_id", name="uq_promotion_certificate_report"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    cohort_id: Mapped[str] = mapped_column(ForeignKey("trading_cohorts.id"), index=True)
    report_id: Mapped[str] = mapped_column(ForeignKey("promotion_reports.id"), index=True)
    issued_at: Mapped[datetime] = mapped_column(UTCDateTime(), index=True)
    certificate_hash: Mapped[str] = mapped_column(String(64), unique=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)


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
    provider_attempt_id: Mapped[str | None] = mapped_column(
        ForeignKey("provider_attempts.attempt_id"),
        index=True,
    )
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
