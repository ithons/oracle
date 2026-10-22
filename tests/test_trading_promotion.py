from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session

from oracle.evaluation.clustered_bootstrap import event_clustered_roi_interval, roi_bps
from oracle.evaluation.trading_promotion import (
    build_evaluation_snapshot,
    evaluate_paper_promotion,
    issue_promotion_certificate,
)
from oracle.evaluation.trading_schemas import (
    ResolvedEventGroup,
    TradingCohortIdentity,
    TradingStrategy,
)
from oracle.persistence.models import (
    CampaignEvaluationSnapshotRow,
    CampaignMandateRow,
    PromotionCertificateRow,
    PromotionReportRow,
    TradingCohortRow,
)
from oracle.persistence.session import create_schema
from oracle.persistence.trading_evaluation_repository import TradingEvaluationRepository

_STARTED_AT = datetime(2026, 1, 1, tzinfo=UTC)
_COHORT_HASH = "a" * 64


def test_clustered_bootstrap_samples_events_and_is_deterministic() -> None:
    groups = (
        _group("event-a", profit=10_000_000, positions=20),
        _group("event-b", profit=-2_000_000, positions=20),
    )

    first = event_clustered_roi_interval(
        groups,
        starting_bankroll_microdollars=1_000_000_000,
        seed=7,
        resamples=500,
    )
    second = event_clustered_roi_interval(
        groups,
        starting_bankroll_microdollars=1_000_000_000,
        seed=7,
        resamples=500,
    )

    assert first == second
    assert first is not None
    assert first.resamples == 500
    assert first.lower_bps <= first.median_bps <= first.upper_bps


def test_promotion_fails_closed_with_exact_gate_reasons() -> None:
    snapshot = build_evaluation_snapshot(
        cohort_hash=_COHORT_HASH,
        evaluated_at=_STARTED_AT + timedelta(days=10),
        campaign_started_at=_STARTED_AT,
        data_through=_STARTED_AT + timedelta(days=10),
        starting_bankroll_microdollars=1_000_000_000,
        provider_cost_microdollars=2_000_000,
        provider_cost_finalized=False,
        event_groups=(_group("event-a", profit=1_000_000, positions=1),),
        maximum_drawdown_bps=1_000,
        unresolved_debt_codes=("ledger_mismatch",),
        risk_policy_breach_count=1,
        bootstrap_resamples=100,
    )

    report = evaluate_paper_promotion(snapshot)
    failed = {gate.code for gate in report.gates if not gate.passed}

    assert not report.eligible
    assert {
        "campaign_duration",
        "resolved_event_groups",
        "settled_positions",
        "positive_all_in_roi",
        "positive_all_in_lower_bound",
        "drawdown",
        "provider_cost_finalized",
        "unresolved_debt",
        "risk_policy_breaches",
    } <= failed
    with pytest.raises(ValueError, match="ineligible"):
        issue_promotion_certificate(report, issued_at=snapshot.evaluated_at)


def test_eligible_report_produces_evidence_only_certificate() -> None:
    groups = tuple(
        _group(f"event-{index:03d}", profit=2_000_000, positions=1) for index in range(100)
    )
    evaluated_at = _STARTED_AT + timedelta(days=56)
    snapshot = build_evaluation_snapshot(
        cohort_hash=_COHORT_HASH,
        evaluated_at=evaluated_at,
        campaign_started_at=_STARTED_AT,
        data_through=evaluated_at,
        starting_bankroll_microdollars=1_000_000_000,
        provider_cost_microdollars=10_000_000,
        provider_cost_finalized=True,
        event_groups=groups,
        maximum_drawdown_bps=500,
        bootstrap_seed=19,
        bootstrap_resamples=250,
    )

    report = evaluate_paper_promotion(snapshot)
    certificate = issue_promotion_certificate(report, issued_at=evaluated_at)

    assert report.eligible
    assert all(gate.passed for gate in report.gates)
    assert certificate.evidence_only is True
    assert len(certificate.certificate_hash) == 64


def test_snapshot_order_is_canonical_and_provider_cost_is_fully_attributed() -> None:
    first = build_evaluation_snapshot(
        cohort_hash=_COHORT_HASH,
        evaluated_at=_STARTED_AT + timedelta(days=56),
        campaign_started_at=_STARTED_AT,
        data_through=_STARTED_AT + timedelta(days=56),
        starting_bankroll_microdollars=1_000_000_000,
        provider_cost_microdollars=3_000_000,
        provider_cost_finalized=True,
        maximum_drawdown_bps=100,
        bootstrap_seed=3,
        bootstrap_resamples=100,
        event_groups=(
            _group("event-b", profit=4_000_000, positions=2),
            _group("event-a", profit=5_000_000, positions=2),
        ),
    )
    second = build_evaluation_snapshot(
        cohort_hash=_COHORT_HASH,
        evaluated_at=_STARTED_AT + timedelta(days=56),
        campaign_started_at=_STARTED_AT,
        data_through=_STARTED_AT + timedelta(days=56),
        starting_bankroll_microdollars=1_000_000_000,
        provider_cost_microdollars=3_000_000,
        provider_cost_finalized=True,
        maximum_drawdown_bps=100,
        bootstrap_seed=3,
        bootstrap_resamples=100,
        event_groups=tuple(reversed(first.event_groups)),
    )

    assert first == second
    assert first.snapshot_hash == second.snapshot_hash
    assert first.all_in_roi_bps == 60


def test_promotion_evidence_persists_idempotently_without_mode_authority() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    evaluated_at = _STARTED_AT + timedelta(days=56)
    identity = TradingCohortIdentity(
        mandate_hash="1" * 64,
        strategy=TradingStrategy.BLIND,
        forecast_config_hash="2" * 64,
        model_rate_card_hash="3" * 64,
        firecrawl_rate_card_hash="4" * 64,
        allocation_policy_hash="5" * 64,
        risk_policy_hash="6" * 64,
        fee_model_hash="7" * 64,
        fill_model_hash="8" * 64,
        valuation_policy_hash="9" * 64,
    )
    with Session(engine) as session, session.begin():
        session.add(
            CampaignMandateRow(
                id="mandate-1",
                version=1,
                created_at=_STARTED_AT,
                starts_at=_STARTED_AT,
                expires_at=evaluated_at,
                bankroll_microdollars=1_000_000_000,
                mandate_hash=identity.mandate_hash,
                payload={},
            )
        )
    with Session(engine) as session, session.begin():
        repository = TradingEvaluationRepository(session)
        cohort_hash = repository.register_cohort(
            mandate_id="mandate-1",
            identity=identity,
            registered_at=_STARTED_AT,
            campaign_started_at=_STARTED_AT,
        )
        groups = tuple(
            _group(f"event-{index:03d}", profit=2_000_000, positions=1) for index in range(100)
        )
        snapshot = build_evaluation_snapshot(
            cohort_hash=cohort_hash,
            evaluated_at=evaluated_at,
            campaign_started_at=_STARTED_AT,
            data_through=evaluated_at,
            starting_bankroll_microdollars=1_000_000_000,
            provider_cost_microdollars=10_000_000,
            provider_cost_finalized=True,
            event_groups=groups,
            maximum_drawdown_bps=500,
            bootstrap_resamples=100,
        )
        report = evaluate_paper_promotion(snapshot)
        certificate = issue_promotion_certificate(report, issued_at=evaluated_at)
        for _ in range(2):
            repository.save_snapshot(snapshot)
            session.flush()
            repository.save_report(report)
            session.flush()
            repository.save_certificate(certificate)

    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(TradingCohortRow)) == 1
        assert session.scalar(select(func.count()).select_from(CampaignEvaluationSnapshotRow)) == 1
        assert session.scalar(select(func.count()).select_from(PromotionReportRow)) == 1
        stored_certificate = session.scalar(select(PromotionCertificateRow))
        assert stored_certificate is not None
        assert stored_certificate.payload["evidence_only"] is True


def _group(event_ticker: str, *, profit: int, positions: int) -> ResolvedEventGroup:
    return ResolvedEventGroup(
        event_ticker=event_ticker,
        settled_position_count=positions,
        trading_pnl_microdollars=profit,
        expected_profit_microdollars=profit,
        capital_committed_microdollars=100_000_000,
    )


def test_roi_bps_rounds_symmetrically() -> None:
    assert roi_bps(-99_999, 1_000_000_000) == -1
    assert roi_bps(99_999, 1_000_000_000) == 1
    assert roi_bps(-40_000, 1_000_000_000) == 0
