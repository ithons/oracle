"""The blind triage verdict that decides whether a market earns the full forecast pipeline."""

from __future__ import annotations

from enum import StrEnum

from pydantic import Field

from oracle.core.types import OracleModel

TRIAGE_PROMPT = "triage"
TRIAGE_PHASE = "triage"


class RuleRiskFlag(StrEnum):
    DEATH_OR_INCAPACITY = "death_or_incapacity_carve_out"
    LIVE_BROADCAST_SOURCE = "live_broadcast_settlement_source"
    UNRESOLVABLE_OR_FAIR_PRICE = "unresolvable_or_fair_price_clause"
    STRICT_INEQUALITY_AT_PRECISION = "strict_inequality_at_source_precision"
    TITLE_RULE_MISMATCH = "title_rule_mismatch"


class TriageDraft(OracleModel):
    worth_forecasting: bool
    rule_risk_flags: tuple[RuleRiskFlag, ...] = ()
    reason: str = Field(min_length=1, max_length=600)


class TriageVerdict(OracleModel):
    worth_forecasting: bool
    rule_risk_flags: tuple[RuleRiskFlag, ...]
    reason: str
    input_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    llm_call_sequence: int | None = Field(default=None, ge=1)


class TriageRejectedError(RuntimeError):
    """The triage call judged the market not worth a full forecast; no other stage ran."""

    def __init__(self, verdict: TriageVerdict) -> None:
        self.verdict = verdict
        super().__init__(f"triage rejected the market: {verdict.reason}")
