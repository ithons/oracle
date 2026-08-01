from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AwareDatetime, Field, model_validator

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue, OracleModel

Sha256Digest = Annotated[
    str,
    Field(min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$"),
]
TRADING_EVALUATOR_VERSION: Literal[1] = 1


class TradingStrategy(StrEnum):
    BLIND = "blind"
    PRICE_AWARE = "price_aware"


class TradingCohortIdentity(OracleModel):
    mandate_hash: Sha256Digest
    strategy: TradingStrategy
    forecast_config_hash: Sha256Digest
    model_rate_card_hash: Sha256Digest
    firecrawl_rate_card_hash: Sha256Digest
    allocation_policy_hash: Sha256Digest
    risk_policy_hash: Sha256Digest
    fee_model_hash: Sha256Digest
    fill_model_hash: Sha256Digest
    valuation_policy_hash: Sha256Digest
    evaluator_version: Literal[1] = TRADING_EVALUATOR_VERSION
    provider_cost_attribution: Literal["full_shared_cost_per_strategy"] = (
        "full_shared_cost_per_strategy"
    )


def trading_cohort_hash(identity: TradingCohortIdentity) -> str:
    return sha256_json(identity.model_dump(mode="json"))


class ResolvedEventGroup(OracleModel):
    event_ticker: str = Field(min_length=1, max_length=128)
    settled_position_count: int = Field(ge=0)
    trading_pnl_microdollars: int
    expected_profit_microdollars: int
    capital_committed_microdollars: int = Field(ge=0)


class BootstrapInterval(OracleModel):
    confidence_bps: Literal[9000] = 9000
    lower_bps: int
    median_bps: int
    upper_bps: int
    resamples: int = Field(ge=1)


class TradingEvaluationSnapshot(OracleModel):
    evaluator_version: Literal[1] = TRADING_EVALUATOR_VERSION
    cohort_hash: Sha256Digest
    evaluated_at: AwareDatetime
    campaign_started_at: AwareDatetime
    data_through: AwareDatetime
    starting_bankroll_microdollars: int = Field(gt=0)
    provider_cost_microdollars: int = Field(ge=0)
    provider_cost_finalized: bool
    event_groups: tuple[ResolvedEventGroup, ...]
    trading_roi_bps: int
    all_in_roi_bps: int
    trading_roi_interval: BootstrapInterval | None
    all_in_roi_interval: BootstrapInterval | None
    maximum_drawdown_bps: int = Field(ge=0)
    unresolved_debt_codes: tuple[str, ...] = ()
    risk_policy_breach_count: int = Field(ge=0)
    bootstrap_seed: int = Field(ge=0)
    snapshot_hash: Sha256Digest

    @model_validator(mode="after")
    def hash_matches_payload(self) -> TradingEvaluationSnapshot:
        payload = self.model_dump(mode="json", exclude={"snapshot_hash"})
        if self.snapshot_hash != sha256_json(payload):
            raise ValueError("snapshot_hash does not match the evaluation payload")
        return self

    @property
    def settled_position_count(self) -> int:
        return sum(group.settled_position_count for group in self.event_groups)


class PromotionGateResult(OracleModel):
    code: str
    passed: bool
    observed: str
    required: str


class PromotionReport(OracleModel):
    cohort_hash: Sha256Digest
    snapshot_hash: Sha256Digest
    evaluated_at: AwareDatetime
    eligible: bool
    gates: tuple[PromotionGateResult, ...]
    report_hash: Sha256Digest

    @model_validator(mode="after")
    def report_is_consistent(self) -> PromotionReport:
        if self.eligible != all(gate.passed for gate in self.gates):
            raise ValueError("eligible must equal the conjunction of all gates")
        payload = self.model_dump(mode="json", exclude={"report_hash"})
        if self.report_hash != sha256_json(payload):
            raise ValueError("report_hash does not match the promotion report")
        return self


class PromotionCertificate(OracleModel):
    cohort_hash: Sha256Digest
    report_hash: Sha256Digest
    issued_at: AwareDatetime
    evidence_only: Literal[True] = True
    certificate_hash: Sha256Digest

    @model_validator(mode="after")
    def certificate_hash_matches(self) -> PromotionCertificate:
        payload: dict[str, JsonValue] = self.model_dump(mode="json", exclude={"certificate_hash"})
        if self.certificate_hash != sha256_json(payload):
            raise ValueError("certificate_hash does not match the certificate")
        return self


def elapsed_campaign_days(started_at: datetime, data_through: datetime) -> int:
    return max(0, (data_through - started_at).days)
