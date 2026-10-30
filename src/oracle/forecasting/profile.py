"""Which forecasting stages a run executes and how many agents it uses.

A profile changes the paid envelope, so it is bound into the preflight authorization,
the campaign mandate hash and the approval token. Skipped stages are not dropped from
the run graph: their outputs are the previous stage's forecasts carried forward as
deterministic copies, so every downstream consumer still sees all three phases.
"""

from __future__ import annotations

from enum import StrEnum

from pydantic import Field

from oracle.core.types import OracleModel

DEFAULT_AGENT_COUNT = 3
MAX_AGENT_COUNT = 16


class ForecastStagePreset(StrEnum):
    FULL = "full"
    LEAN = "lean"


class ForecastProfile(OracleModel):
    agent_count: int = Field(default=DEFAULT_AGENT_COUNT, ge=1, le=MAX_AGENT_COUNT)
    # Peer critique and the blind revision it feeds run together or not at all.
    debate: bool = True
    market_aware_revision: bool = True
    triage: bool = True

    @classmethod
    def preset(
        cls,
        preset: ForecastStagePreset,
        *,
        agent_count: int = DEFAULT_AGENT_COUNT,
        triage: bool = True,
    ) -> ForecastProfile:
        full = preset is ForecastStagePreset.FULL
        return cls(
            agent_count=agent_count,
            debate=full,
            market_aware_revision=full,
            triage=triage,
        )

    @property
    def stage_preset(self) -> ForecastStagePreset | None:
        if self.debate and self.market_aware_revision:
            return ForecastStagePreset.FULL
        if not self.debate and not self.market_aware_revision:
            return ForecastStagePreset.LEAN
        return None

    def label(self) -> str:
        preset = self.stage_preset
        stages = (
            preset.value
            if preset is not None
            else ("debate" if self.debate else "no debate")
            + (", market-aware" if self.market_aware_revision else ", no market-aware")
        )
        triage = "triage" if self.triage else "no triage"
        return f"{self.agent_count} agents, {stages}, {triage}"
