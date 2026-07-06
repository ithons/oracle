from __future__ import annotations

from datetime import datetime

from sqlalchemy import JSON, DateTime, Float, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class MarketRow(Base):
    __tablename__ = "markets"

    ticker: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_ticker: Mapped[str | None] = mapped_column(String(128))
    title: Mapped[str] = mapped_column(Text)
    rules: Mapped[str | None] = mapped_column(Text)
    settlement_sources: Mapped[list[str]] = mapped_column(JSON, default=list)
    category: Mapped[str | None] = mapped_column(String(128))
    close_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expected_expiration_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class MarketSnapshotRow(Base):
    __tablename__ = "market_snapshots"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    visibility_phase: Mapped[str] = mapped_column(String(32), index=True)
    raw_artifact_hash: Mapped[str] = mapped_column(String(64))
    price_fields: Mapped[dict[str, float | None]] = mapped_column(JSON, default=dict)
    orderbook_artifact_hash: Mapped[str | None] = mapped_column(String(64))


class ForecastRunRow(Base):
    __tablename__ = "forecast_runs"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), index=True)
    status: Mapped[str] = mapped_column(String(32), index=True)
    config_hash: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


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
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ArtifactRow(Base):
    __tablename__ = "artifacts"

    sha256: Mapped[str] = mapped_column(String(64), primary_key=True)
    content_type: Mapped[str] = mapped_column(String(128))
    byte_count: Mapped[int] = mapped_column(Integer)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)


class SourceRow(Base):
    __tablename__ = "sources"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    canonical_uri: Mapped[str] = mapped_column(Text, unique=True)
    publisher: Mapped[str | None] = mapped_column(String(256))
    title: Mapped[str | None] = mapped_column(Text)
    credibility_prior: Mapped[float] = mapped_column(Float, default=0.5)


class SourceFetchRow(Base):
    __tablename__ = "source_fetches"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_id: Mapped[str] = mapped_column(ForeignKey("sources.id"), index=True)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    content_hash: Mapped[str] = mapped_column(String(64))
    raw_artifact_hash: Mapped[str] = mapped_column(String(64))
    metadata_json: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class ResearchTaskRow(Base):
    __tablename__ = "research_tasks"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    question: Mapped[str] = mapped_column(Text)
    tool_policy: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    status: Mapped[str] = mapped_column(String(32), index=True)
    result_artifact_hash: Mapped[str | None] = mapped_column(String(64))


class EvidenceClaimRow(Base):
    __tablename__ = "evidence_claims"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    source_id: Mapped[str] = mapped_column(ForeignKey("sources.id"), index=True)
    fetch_id: Mapped[str | None] = mapped_column(ForeignKey("source_fetches.id"))
    text: Mapped[str] = mapped_column(Text)
    stance: Mapped[str] = mapped_column(String(32), index=True)
    confidence: Mapped[float] = mapped_column(Float)
    credibility: Mapped[float] = mapped_column(Float)
    recency: Mapped[float] = mapped_column(Float)
    importance: Mapped[float] = mapped_column(Float)
    extracted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)


class EvidenceEdgeRow(Base):
    __tablename__ = "evidence_edges"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source_claim_id: Mapped[str] = mapped_column(ForeignKey("evidence_claims.id"), index=True)
    target_claim_id: Mapped[str] = mapped_column(ForeignKey("evidence_claims.id"), index=True)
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

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    agent_id: Mapped[str] = mapped_column(ForeignKey("agents.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    input_hash: Mapped[str] = mapped_column(String(64))
    output_hash: Mapped[str] = mapped_column(String(64))
    model: Mapped[str | None] = mapped_column(String(128))
    latency_ms: Mapped[int | None] = mapped_column(Integer)


class ForecastRow(Base):
    __tablename__ = "forecasts"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    agent_run_id: Mapped[str] = mapped_column(ForeignKey("agent_runs.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    probability: Mapped[float] = mapped_column(Float)
    interval_lower: Mapped[float] = mapped_column(Float)
    interval_upper: Mapped[float] = mapped_column(Float)
    confidence: Mapped[float] = mapped_column(Float)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)
    locked: Mapped[int] = mapped_column(Integer, default=1)


class CritiqueRow(Base):
    __tablename__ = "critiques"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    critic_agent_id: Mapped[str] = mapped_column(ForeignKey("agents.id"), index=True)
    target_forecast_id: Mapped[str] = mapped_column(ForeignKey("forecasts.id"), index=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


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


class MarketRevealRow(Base):
    __tablename__ = "market_reveals"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    revealed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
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
    decided_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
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
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    decided_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    executable_price: Mapped[float | None] = mapped_column(Float)
    fee_per_contract: Mapped[float] = mapped_column(Float, default=0.0)
    point_edge: Mapped[float | None] = mapped_column(Float)
    conservative_edge: Mapped[float | None] = mapped_column(Float)
    primary_rejection_reason: Mapped[str | None] = mapped_column(String(64), index=True)
    realized_return: Mapped[float | None] = mapped_column(Float)
    hit: Mapped[int | None] = mapped_column(Integer)


class OutcomeRow(Base):
    __tablename__ = "outcomes"

    market_ticker: Mapped[str] = mapped_column(ForeignKey("markets.ticker"), primary_key=True)
    resolved_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    outcome: Mapped[int] = mapped_column(Integer)
    settlement_payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class EvaluationRow(Base):
    __tablename__ = "evaluations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    brier_score: Mapped[float] = mapped_column(Float)
    log_loss: Mapped[float] = mapped_column(Float)
    calibration_bucket: Mapped[int] = mapped_column(Integer)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, default=dict)


class ToolCallRow(Base):
    __tablename__ = "tool_calls"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    run_id: Mapped[str] = mapped_column(ForeignKey("forecast_runs.id"), index=True)
    tool_id: Mapped[str] = mapped_column(String(128), index=True)
    phase: Mapped[str] = mapped_column(String(64), index=True)
    input_hash: Mapped[str] = mapped_column(String(64))
    output_hash: Mapped[str | None] = mapped_column(String(64))
    error: Mapped[str | None] = mapped_column(Text)
    latency_ms: Mapped[int | None] = mapped_column(Integer)


class CacheEntryRow(Base):
    __tablename__ = "cache_entries"

    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    namespace: Mapped[str] = mapped_column(String(128), index=True)
    visibility_phase: Mapped[str] = mapped_column(String(64), index=True)
    artifact_hash: Mapped[str] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)


class ConfigSnapshotRow(Base):
    __tablename__ = "config_snapshots"

    hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    payload: Mapped[dict[str, object]] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)


ForecastRunRow.market = relationship("MarketRow")
