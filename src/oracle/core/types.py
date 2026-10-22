from __future__ import annotations

from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

type JsonValue = str | int | float | bool | list[JsonValue] | dict[str, JsonValue] | None

Probability = Annotated[float, Field(ge=0.0, le=1.0)]
PositiveFloat = Annotated[float, Field(gt=0.0)]
NonNegativeFloat = Annotated[float, Field(ge=0.0)]


class OracleModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid",
        frozen=True,
        populate_by_name=True,
        str_strip_whitespace=True,
    )


class ForecastPhase(StrEnum):
    BLIND = "blind"
    BLIND_REVISION = "blind_revision"
    MARKET_REVEAL = "market_reveal"
    MARKET_AWARE = "market_aware"
    FINAL = "final"


class VisibilityPhase(StrEnum):
    PRIVATE = "private"
    BLIND = "blind"
    MARKET_VISIBLE = "market_visible"


class RunStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    INVALIDATED = "invalidated"


class StageStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    SKIPPED = "skipped"


class RecommendationAction(StrEnum):
    BUY_YES = "BUY YES"
    BUY_NO = "BUY NO"
    NO_EDGE = "NO EDGE"
