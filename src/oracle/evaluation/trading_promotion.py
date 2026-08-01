from __future__ import annotations

from datetime import datetime

from oracle.core.hashing import sha256_json
from oracle.evaluation.clustered_bootstrap import event_clustered_roi_interval, roi_bps
from oracle.evaluation.trading_schemas import (
    PromotionCertificate,
    PromotionGateResult,
    PromotionReport,
    ResolvedEventGroup,
    TradingEvaluationSnapshot,
    elapsed_campaign_days,
)


def build_evaluation_snapshot(
    *,
    cohort_hash: str,
    evaluated_at: datetime,
    campaign_started_at: datetime,
    data_through: datetime,
    starting_bankroll_microdollars: int,
    provider_cost_microdollars: int,
    provider_cost_finalized: bool,
    event_groups: tuple[ResolvedEventGroup, ...],
    maximum_drawdown_bps: int,
    unresolved_debt_codes: tuple[str, ...] = (),
    risk_policy_breach_count: int = 0,
    bootstrap_seed: int = 0,
    bootstrap_resamples: int = 10_000,
) -> TradingEvaluationSnapshot:
    ordered_groups = tuple(sorted(event_groups, key=lambda group: group.event_ticker))
    trading_profit = sum(group.trading_pnl_microdollars for group in ordered_groups)
    trading_roi = roi_bps(trading_profit, starting_bankroll_microdollars)
    all_in_roi = roi_bps(
        trading_profit - provider_cost_microdollars,
        starting_bankroll_microdollars,
    )
    trading_interval = event_clustered_roi_interval(
        ordered_groups,
        starting_bankroll_microdollars=starting_bankroll_microdollars,
        seed=bootstrap_seed,
        resamples=bootstrap_resamples,
    )
    all_in_interval = event_clustered_roi_interval(
        ordered_groups,
        starting_bankroll_microdollars=starting_bankroll_microdollars,
        fixed_cost_microdollars=provider_cost_microdollars,
        seed=bootstrap_seed,
        resamples=bootstrap_resamples,
    )
    debt_codes = tuple(sorted(set(unresolved_debt_codes)))
    unhashed = TradingEvaluationSnapshot.model_construct(
        cohort_hash=cohort_hash,
        evaluated_at=evaluated_at,
        campaign_started_at=campaign_started_at,
        data_through=data_through,
        starting_bankroll_microdollars=starting_bankroll_microdollars,
        provider_cost_microdollars=provider_cost_microdollars,
        provider_cost_finalized=provider_cost_finalized,
        event_groups=ordered_groups,
        trading_roi_bps=trading_roi,
        all_in_roi_bps=all_in_roi,
        trading_roi_interval=trading_interval,
        all_in_roi_interval=all_in_interval,
        maximum_drawdown_bps=maximum_drawdown_bps,
        unresolved_debt_codes=debt_codes,
        risk_policy_breach_count=risk_policy_breach_count,
        bootstrap_seed=bootstrap_seed,
        snapshot_hash="",
    )
    snapshot_hash = sha256_json(unhashed.model_dump(mode="json", exclude={"snapshot_hash"}))
    return TradingEvaluationSnapshot(
        **unhashed.model_dump(exclude={"snapshot_hash"}),
        snapshot_hash=snapshot_hash,
    )


def evaluate_paper_promotion(snapshot: TradingEvaluationSnapshot) -> PromotionReport:
    trading_lower = snapshot.trading_roi_interval.lower_bps if snapshot.trading_roi_interval else 0
    all_in_lower = snapshot.all_in_roi_interval.lower_bps if snapshot.all_in_roi_interval else 0
    gates = (
        _gate(
            "campaign_duration",
            elapsed_campaign_days(snapshot.campaign_started_at, snapshot.data_through) >= 56,
            f"{elapsed_campaign_days(snapshot.campaign_started_at, snapshot.data_through)} days",
            "at least 56 days",
        ),
        _gate(
            "resolved_event_groups",
            len(snapshot.event_groups) >= 100,
            str(len(snapshot.event_groups)),
            "at least 100",
        ),
        _gate(
            "settled_positions",
            snapshot.settled_position_count >= 50,
            str(snapshot.settled_position_count),
            "at least 50",
        ),
        _gate(
            "positive_trading_roi",
            snapshot.trading_roi_bps > 0,
            f"{snapshot.trading_roi_bps} bps",
            "greater than 0 bps",
        ),
        _gate(
            "positive_all_in_roi",
            snapshot.all_in_roi_bps > 0,
            f"{snapshot.all_in_roi_bps} bps",
            "greater than 0 bps",
        ),
        _gate(
            "positive_trading_lower_bound",
            trading_lower > 0,
            f"{trading_lower} bps",
            "90% lower bound greater than 0 bps",
        ),
        _gate(
            "positive_all_in_lower_bound",
            all_in_lower > 0,
            f"{all_in_lower} bps",
            "90% lower bound greater than 0 bps",
        ),
        _gate(
            "drawdown",
            snapshot.maximum_drawdown_bps < 1_000,
            f"{snapshot.maximum_drawdown_bps} bps",
            "less than 1000 bps",
        ),
        _gate(
            "provider_cost_finalized",
            snapshot.provider_cost_finalized,
            str(snapshot.provider_cost_finalized).lower(),
            "true",
        ),
        _gate(
            "unresolved_debt",
            not snapshot.unresolved_debt_codes,
            ", ".join(snapshot.unresolved_debt_codes) or "none",
            "none",
        ),
        _gate(
            "risk_policy_breaches",
            snapshot.risk_policy_breach_count == 0,
            str(snapshot.risk_policy_breach_count),
            "0",
        ),
    )
    unhashed = PromotionReport.model_construct(
        cohort_hash=snapshot.cohort_hash,
        snapshot_hash=snapshot.snapshot_hash,
        evaluated_at=snapshot.evaluated_at,
        eligible=all(gate.passed for gate in gates),
        gates=gates,
        report_hash="",
    )
    report_hash = sha256_json(unhashed.model_dump(mode="json", exclude={"report_hash"}))
    return PromotionReport(
        **unhashed.model_dump(exclude={"report_hash"}),
        report_hash=report_hash,
    )


def issue_promotion_certificate(
    report: PromotionReport, *, issued_at: datetime
) -> PromotionCertificate:
    if not report.eligible:
        raise ValueError("an ineligible report cannot produce a promotion certificate")
    unhashed = PromotionCertificate.model_construct(
        cohort_hash=report.cohort_hash,
        report_hash=report.report_hash,
        issued_at=issued_at,
        evidence_only=True,
        certificate_hash="",
    )
    certificate_hash = sha256_json(unhashed.model_dump(mode="json", exclude={"certificate_hash"}))
    return PromotionCertificate(
        **unhashed.model_dump(exclude={"certificate_hash"}),
        certificate_hash=certificate_hash,
    )


def _gate(code: str, passed: bool, observed: str, required: str) -> PromotionGateResult:
    return PromotionGateResult(code=code, passed=passed, observed=observed, required=required)
