from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal, Protocol

StageTelemetryStatus = Literal["started", "completed", "failed"]


@dataclass(frozen=True, slots=True)
class StageTelemetryEvent:
    stage_name: str
    market_ticker: str
    status: StageTelemetryStatus
    started_at: datetime
    completed_at: datetime | None = None
    duration_ms: int | None = None
    error_type: str | None = None
    error_message: str | None = None


class TelemetrySink(Protocol):
    def emit_stage(self, event: StageTelemetryEvent) -> None:
        raise NotImplementedError


class InMemoryTelemetrySink:
    def __init__(self) -> None:
        self._events: list[StageTelemetryEvent] = []

    @property
    def events(self) -> tuple[StageTelemetryEvent, ...]:
        return tuple(self._events)

    def emit_stage(self, event: StageTelemetryEvent) -> None:
        self._events.append(event)
