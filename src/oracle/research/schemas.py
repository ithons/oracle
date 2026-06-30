from __future__ import annotations

from enum import StrEnum

from pydantic import Field

from oracle.core.types import OracleModel


class ResearchTaskStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class SourcePriority(StrEnum):
    PRIMARY = "primary"
    SECONDARY = "secondary"
    BACKGROUND = "background"


class ResearchTask(OracleModel):
    task_id: str
    question: str
    priority: SourcePriority
    tool_domains: tuple[str, ...] = ()
    freshness_required: bool = True
    dedup_key: str
    status: ResearchTaskStatus = ResearchTaskStatus.PENDING


class ResearchPlan(OracleModel):
    market_ticker: str
    tasks: tuple[ResearchTask, ...]
    notes: tuple[str, ...] = Field(default_factory=tuple)
