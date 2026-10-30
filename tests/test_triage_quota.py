"""A triage reject is charged its one call, frees its forecast slot, and counts only as a triage."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import cast

import pytest
from pytest import MonkeyPatch
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
)
from oracle.persistence.models import (
    ForecastJobRow,
    ForecastRunRow,
    ForecastTriageRow,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
    ProviderBudgetFinalizationRow,
    ResearchQualityReportRow,
    TradingAlertRow,
)
from oracle.persistence.rate_cards import ProviderRateCardRepository
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.providers.rate_cards import gemini_flash_list_cost_microdollars
from oracle.services import campaign_usage
from oracle.services.campaign_decisions import CampaignDecisionService
from oracle.services.campaign_mandates import CampaignTerms, _dollars, _triage_lines
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_supervisor import (
    CampaignSupervisor,
    daily_triage_spend_ceiling_microdollars,
    triage_cost_ceiling_microdollars,
)
from oracle.services.campaign_usage import CampaignUsageFinalizer
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.signal_materialization import CampaignSignalMaterializer
from oracle.services.universe import UniverseEngine
from oracle.trading.schemas import CampaignMandate, ForecastPolicy, UniverseRules, hash_model
from tests.test_campaign_supervisor import (
    _CountingPoller,
    _factory,
    _FakeDecisions,
    _FakeDispatcher,
    _FakeMaterializer,
    _paper,
)
from tests.test_campaign_universe import (
    _FORECAST_BUDGET,
    _NOW,
    FakeUniverseClient,
    _mandate,
    _market,
)
from tests.test_campaign_usage import _cards, _vertex_receipt

# One triage call, then a forecast's three calls; token counts as Vertex reports them.
_TRIAGE_TOKENS = (1_200, 300, 150)
_FORECAST_TOKENS = (9_000, 2_000, 700)
_FORECAST_CALLS = 3
_Attempts = tuple[tuple[ProviderAttemptRow, ProviderAttemptReceiptRow | None], ...]


def _call_cost(tokens: tuple[int, int, int], calls: int) -> int:
    prompt, thought, output = tokens
    return gemini_flash_list_cost_microdollars(
        input_tokens=prompt * calls, output_tokens=(thought + output) * calls
    )


def _priced_mandate(factory: sessionmaker[Session], policy: ForecastPolicy) -> CampaignMandate:
    cards = _cards()
    binding = sha256_json(
        {"model": cards.model.rate_card_hash, "firecrawl": cards.firecrawl.rate_card_hash}
    )
    draft = _mandate(max_daily_forecasts=10, max_forecasts=10).model_copy(
        update={
            "rate_card_hash": binding,
            "forecast_policy": policy,
            "universe_rules": UniverseRules(max_daily_forecasts=10),
        }
    )
    mandate = CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )
    with factory.begin() as session:
        ProviderRateCardRepository(session).add(cards.model)
        ProviderRateCardRepository(session).add(cards.firecrawl)
        CampaignMandateRepository(session).save(mandate)
    _paper(factory)
    return mandate


class _Campaign:
    """A supervisor over a 25-market universe whose forecasts finish when told to."""

    def __init__(self, monkeypatch: MonkeyPatch, policy: ForecastPolicy) -> None:
        self.factory = _factory()
        self.mandate = _priced_mandate(self.factory, policy)
        self.now = _NOW
        self.dispatcher = _FakeDispatcher(self.factory)
        self.attempts: dict[str, _Attempts] = {}
        markets = tuple(
            _market(f"KX-TRIAGE-{index:02d}", category=f"Category{index}", volume=900 - index)
            for index in range(25)
        )
        self.supervisor = CampaignSupervisor(
            session_factory=self.factory,
            universe_engine=UniverseEngine(
                session_factory=self.factory,
                market_client=FakeUniverseClient(markets),
                per_forecast_budget=_FORECAST_BUDGET,
            ),
            clock=lambda: self.now,
            settlement_service=cast(CampaignSettlementService, _CountingPoller()),
            valuation_service=cast(CampaignValuationService, _CountingPoller()),
            decision_service=cast(CampaignDecisionService, _FakeDecisions()),
            signal_materializer=cast(CampaignSignalMaterializer, _FakeMaterializer()),
            usage_finalizer=CampaignUsageFinalizer(self.factory),
        )
        self.supervisor.set_dispatcher(self.dispatcher)
        monkeypatch.setattr(
            campaign_usage, "_run_attempts", lambda _session, run_id: self.attempts[run_id]
        )

    async def tick(self) -> None:
        assert await self.supervisor.run_once() == 0
        self.now += timedelta(minutes=15)

    def finish(self, *, rejected: bool) -> str:
        """Finish the one queued forecast as a triage reject or a full forecast."""
        with self.factory.begin() as session:
            operations = OperationRepository(session)
            operation = operations.claim_next(started_at=self.now)
            assert operation is not None
            run_id = f"run-{operation.operation_id}"
            # A run is written open, then sealed; terminal run graphs are immutable.
            run = ForecastRunRow(
                id=run_id,
                requested_market=str(operation.request["market"]),
                market_ticker=None,
                status="running",
                execution_mode="live",
                config_hash=ConfigSnapshotRepository(session).save({"run": run_id}),
                created_at=self.now,
                completed_at=None,
                error_type=None,
                error_message=None,
            )
            session.add(run)
            session.flush()
            session.add(
                ForecastTriageRow(
                    run_id=run_id,
                    worth_forecasting=not rejected,
                    rule_risk_flags=[],
                    llm_call_sequence=1,
                    payload={"reason": "the rules leave the outcome to discretion"},
                    created_at=self.now,
                )
            )
            if not rejected:
                session.add(
                    ResearchQualityReportRow(
                        run_id=run_id,
                        version=1,
                        status="PASS",
                        issues_json=[],
                        metrics_json={},
                        generated_at=self.now,
                    )
                )
            session.flush()
            operations.link_run(operation.operation_id, run_id, linked_at=self.now)
            run.status = "failed" if rejected else "completed"
            run.completed_at = self.now
            run.error_type = "TriageRejectedError" if rejected else None
            session.flush()
            if rejected:
                operations.mark_failed(
                    operation.operation_id,
                    error_type="TriageRejectedError",
                    error_message="triage skipped the market",
                )
            else:
                operations.mark_succeeded(operation.operation_id, result={"run_id": run_id})
        tokens, calls = (_TRIAGE_TOKENS, 1) if rejected else (_FORECAST_TOKENS, _FORECAST_CALLS)
        self.attempts[run_id] = tuple(self._call(tokens) for _ in range(calls))
        return run_id

    def _call(
        self, tokens: tuple[int, int, int]
    ) -> tuple[ProviderAttemptRow, ProviderAttemptReceiptRow]:
        attempt = ProviderAttemptRow(
            provider="vertex",
            provider_operation="generate_content",
            authorized_request_limit=1,
            started_at=self.now,
        )
        return attempt, _vertex_receipt(finished_at=self.now, requests=(1, 1), tokens=tokens)

    def jobs(self) -> dict[str, ForecastJobRow]:
        with self.factory() as session:
            return {job.id: job for job in session.scalars(select(ForecastJobRow))}


@pytest.mark.asyncio
async def test_half_rejected_by_triage_a_ten_a_day_campaign_still_runs_ten_forecasts(
    monkeypatch: MonkeyPatch,
) -> None:
    campaign = _Campaign(monkeypatch, ForecastPolicy())
    outcomes: dict[str, bool] = {}
    for _ in range(40):
        before = len(campaign.dispatcher.submitted)
        await campaign.tick()
        if len(campaign.dispatcher.submitted) == before:
            break
        # Every other dispatched candidate is one triage rejects.
        outcomes[campaign.finish(rejected=before % 2 == 0)] = before % 2 == 0
    else:
        pytest.fail("the campaign never stopped dispatching")

    jobs = campaign.jobs()
    statuses = sorted(job.status for job in jobs.values())
    assert len(campaign.dispatcher.submitted) == len(set(campaign.dispatcher.submitted)) == 20
    assert statuses == ["cancelled"] * 10 + ["completed"] * 10
    assert all(
        (job.last_error or "").startswith("triage skipped the market")
        for job in jobs.values()
        if job.status == "cancelled"
    )
    # All twenty ran on one UTC day.
    assert {job.dispatched_at.date() if job.dispatched_at else None for job in jobs.values()} == {
        _NOW.date()
    }

    triage_cost = _call_cost(_TRIAGE_TOKENS, 1)
    forecast_cost = _call_cost(_FORECAST_TOKENS, _FORECAST_CALLS)
    assert 0 < triage_cost < forecast_cost
    with campaign.factory.begin() as session:
        budgets = CampaignProviderBudgetRepository(session)
        finalized = [budgets.finalization(job.provider_reservation_id) for job in jobs.values()]
        assert all(item is not None for item in finalized)
        consumed = [item.consumed for item in finalized if item is not None]
        rejected = [item for item in consumed if item.forecast_count == 0]
        forecasts = [item for item in consumed if item.forecast_count == 1]
        assert [(item.gemini_calls, item.cost_microdollars) for item in rejected] == [
            (1, triage_cost)
        ] * 10
        assert [(item.gemini_calls, item.cost_microdollars) for item in forecasts] == [
            (_FORECAST_CALLS, forecast_cost)
        ] * 10
        # Exact: the campaign paid ten triage calls and ten forecasts, nothing reserved.
        assert sum(item.cost_microdollars for item in consumed) == 10 * (
            triage_cost + forecast_cost
        )
        today = _NOW.astimezone(UTC).date()
        used = budgets._used(campaign.mandate.id, today)
        assert used.forecast_count == 10
        assert used.cost_microdollars == 10 * forecast_cost
        assert used == budgets._used(campaign.mandate.id, None)
        with pytest.raises(CampaignBudgetExceededError, match="forecast_count"):
            budgets.reserve_forecast(
                reservation_id="budget-eleventh",
                mandate=campaign.mandate,
                job_id="job-eleventh",
                envelope=_FORECAST_BUDGET,
                now=campaign.now,
            )


@pytest.mark.asyncio
async def test_the_daily_triage_cap_stops_a_market_list_triage_keeps_rejecting(
    monkeypatch: MonkeyPatch,
) -> None:
    campaign = _Campaign(monkeypatch, ForecastPolicy(max_daily_triage_calls=4))
    for _ in range(10):
        before = len(campaign.dispatcher.submitted)
        await campaign.tick()
        if len(campaign.dispatcher.submitted) > before:
            campaign.finish(rejected=True)

    assert len(campaign.dispatcher.submitted) == 4
    jobs = campaign.jobs()
    assert (
        sum(job.status == "cancelled" and job.dispatched_at is not None for job in jobs.values())
        == 4
    )
    # The freed slots were refilled, but the cap holds them until the next UTC day.
    assert sum(job.status == "scheduled" for job in jobs.values()) == 10
    tomorrow = datetime(_NOW.year, _NOW.month, _NOW.day, tzinfo=UTC) + timedelta(days=1, hours=1)
    campaign.now = tomorrow
    await campaign.tick()
    assert len(campaign.dispatcher.submitted) == 5


def test_policies_stored_before_the_triage_cap_keep_their_hash() -> None:
    legacy = _mandate(max_daily_forecasts=10, max_forecasts=10).model_copy(
        update={"forecast_policy": ForecastPolicy(), "mandate_hash": "0" * 64}
    )
    sealed = CampaignMandate.model_validate(
        {**legacy.model_dump(), "mandate_hash": hash_model(legacy, "mandate_hash")}
    )
    stored = sealed.model_dump(mode="json")
    del stored["forecast_policy"]["max_daily_triage_calls"]

    reloaded = CampaignMandate.model_validate(stored)

    assert reloaded.forecast_policy is not None
    assert reloaded.forecast_policy.daily_triage_cap(10) == 30
    bound = legacy.model_copy(update={"forecast_policy": ForecastPolicy(max_daily_triage_calls=30)})
    assert hash_model(bound, "mandate_hash") != sealed.mandate_hash


def test_the_printed_reject_bound_counts_every_http_retry() -> None:
    envelope = _FORECAST_BUDGET
    requests_per_call = envelope.provider_attempts // envelope.gemini_calls
    assert requests_per_call == 3
    # Triage and its re-ask, each billed for every dispatched request at the per-call cap.
    requests = 2 * requests_per_call
    expected = gemini_flash_list_cost_microdollars(
        input_tokens=requests * (envelope.input_tokens // envelope.gemini_calls),
        output_tokens=requests * (envelope.output_tokens // envelope.gemini_calls),
    )

    assert triage_cost_ceiling_microdollars(envelope) == expected
    assert daily_triage_spend_ceiling_microdollars(envelope, 4) == 4 * expected
    terms = CampaignTerms(forecasts_per_day=2)
    (line,) = _triage_lines(terms, ForecastPolicy(), envelope)
    assert f"${_dollars(expected)} with its re-ask and every HTTP retry" in line
    assert f"could pass ${_dollars(6 * expected)}" in line


@pytest.mark.asyncio
async def test_rejects_charged_past_their_bound_stop_dispatch_at_the_printed_ceiling(
    monkeypatch: MonkeyPatch,
) -> None:
    campaign = _Campaign(monkeypatch, ForecastPolicy(max_daily_triage_calls=4))
    for _ in range(10):
        before = len(campaign.dispatcher.submitted)
        await campaign.tick()
        if len(campaign.dispatcher.submitted) > before:
            run_id = campaign.finish(rejected=True)
            # Three unanswered calls of three requests each: 1.5x the per-reject bound.
            campaign.attempts[run_id] = tuple(_unanswered(campaign.now) for _ in range(3))

    ceiling = daily_triage_spend_ceiling_microdollars(_FORECAST_BUDGET, 4)
    per_reject = triage_cost_ceiling_microdollars(_FORECAST_BUDGET)
    dispatched = len(campaign.dispatcher.submitted)
    with campaign.factory() as session:
        charges = {
            int(row.cost_microdollars)
            for row in session.scalars(select(ProviderBudgetFinalizationRow))
            if row.forecast_count == 0 and row.cost_microdollars > 0
        }
        alert = session.scalars(
            select(TradingAlertRow).where(TradingAlertRow.code == "campaign_triage_spend_ceiling")
        ).one()
    (charge,) = charges
    assert charge > per_reject
    # The triage cap alone would allow four; each dispatch left room for one worst-case reject.
    assert 1 <= dispatched < 4
    assert (dispatched - 1) * charge + per_reject <= ceiling < dispatched * charge + per_reject
    assert alert.severity == "critical"


def _unanswered(now: datetime) -> tuple[ProviderAttemptRow, ProviderAttemptReceiptRow]:
    attempt = ProviderAttemptRow(
        provider="vertex",
        provider_operation="generate_content",
        authorized_request_limit=3,
        started_at=now,
    )
    return attempt, _vertex_receipt(finished_at=now, requests=(0, 3), tokens=None)
