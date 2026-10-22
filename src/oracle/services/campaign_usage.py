from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.persistence.campaign_repositories import (
    CampaignMandateRepository,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
    ProviderBudgetFinalization,
)
from oracle.persistence.models import (
    ForecastJobRow,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
    ProviderRateCardRow,
)
from oracle.providers.rate_cards import ProviderRateCard, ProviderRateUnit

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class CampaignRunCost:
    """Gross is what the provider bills and what ceilings bound; net is after credits."""

    gross_microdollars: int
    credit_microdollars: int
    net_microdollars: int
    estimated_attempts: int


@dataclass(frozen=True, slots=True)
class _MandateRateCards:
    model: ProviderRateCard
    firecrawl: ProviderRateCard


@dataclass(frozen=True, slots=True)
class _AttemptUsage:
    provider_requests: int
    input_tokens: int
    output_tokens: int
    firecrawl_credits: int
    priced_at: datetime
    estimated: bool


class CampaignUsageFinalizer:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def finalize(
        self, *, job_id: str, run_id: str | None, now: datetime
    ) -> CampaignRunCost:
        """Price a terminal job once; later calls return the persisted result."""
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            repository = CampaignProviderBudgetRepository(session)
            authority = repository.authority(job.provider_reservation_id)
            existing = repository.finalization(authority.reservation_id)
            if existing is not None:
                return _stored_cost(existing)
            if run_id is None:
                consumed = _failed_before_run_usage()
                cost = CampaignRunCost(0, 0, 0, 0)
            else:
                cards = _mandate_rate_cards(session, job.mandate_id)
                consumed, cost = _consumed_usage(
                    session, run_id=run_id, reserved=authority.envelope, cards=cards
                )
            repository.finalize(
                authority,
                consumed=consumed,
                now=now,
                credit_microdollars=cost.credit_microdollars,
            )
        if cost.estimated_attempts:
            logger.warning(
                "campaign job %s charged %d provider attempts at their reserved maximum",
                job_id,
                cost.estimated_attempts,
            )
        return cost

    def release(self, *, job_id: str, now: datetime) -> None:
        """Return an undispatched job's whole reservation, including its forecast slot."""
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            repository = CampaignProviderBudgetRepository(session)
            authority = repository.authority(job.provider_reservation_id)
            if repository.finalization(authority.reservation_id) is not None:
                return
            repository.finalize(
                authority,
                consumed=ProviderBudgetEnvelope(0, 0, 0, 0, 0, 0, 0, 0, 0),
                now=now,
                credit_microdollars=0,
            )


def _stored_cost(finalization: ProviderBudgetFinalization) -> CampaignRunCost:
    gross = finalization.consumed.cost_microdollars
    credit = finalization.credit_microdollars or 0
    return CampaignRunCost(
        gross_microdollars=gross,
        credit_microdollars=credit,
        net_microdollars=gross - credit,
        estimated_attempts=0,
    )


def _mandate_rate_cards(session: Session, mandate_id: str) -> _MandateRateCards:
    mandate = CampaignMandateRepository(session).get(mandate_id)
    if mandate is None:
        raise ValueError(f"unknown campaign mandate {mandate_id!r}")
    cards = tuple(
        ProviderRateCard.model_validate(row.payload)
        for row in session.scalars(
            select(ProviderRateCardRow).where(
                ProviderRateCardRow.provider.in_(("vertex", "firecrawl"))
            )
        )
    )
    for model in (card for card in cards if card.provider == "vertex"):
        for firecrawl in (card for card in cards if card.provider == "firecrawl"):
            binding = sha256_json(
                {"model": model.rate_card_hash, "firecrawl": firecrawl.rate_card_hash}
            )
            if binding == mandate.rate_card_hash:
                return _MandateRateCards(model=model, firecrawl=firecrawl)
    raise ValueError(f"campaign mandate {mandate_id!r} has no persisted rate cards")


def _consumed_usage(
    session: Session,
    *,
    run_id: str,
    reserved: ProviderBudgetEnvelope,
    cards: _MandateRateCards,
) -> tuple[ProviderBudgetEnvelope, CampaignRunCost]:
    attempts = tuple(
        session.execute(
            select(ProviderAttemptRow, ProviderAttemptReceiptRow)
            .outerjoin(
                ProviderAttemptReceiptRow,
                ProviderAttemptReceiptRow.attempt_id == ProviderAttemptRow.attempt_id,
            )
            .where(ProviderAttemptRow.run_id == run_id)
        ).all()
    )
    per_call = _per_call_maximum(reserved)
    usages = tuple(
        (attempt, _attempt_usage(attempt, receipt, per_call)) for attempt, receipt in attempts
    )
    vertex = tuple(usage for attempt, usage in usages if attempt.provider == "vertex")
    gross = _gross_cost(tuple(usage for _, usage in usages), cards)
    consumed = ProviderBudgetEnvelope(
        forecast_count=1,
        gemini_calls=len(vertex),
        provider_attempts=sum(usage.provider_requests for _, usage in usages),
        firecrawl_searches=_operation_count(usages, "search"),
        firecrawl_scrapes=_operation_count(usages, "scrape"),
        firecrawl_credits=sum(usage.firecrawl_credits for _, usage in usages),
        input_tokens=sum(usage.input_tokens for usage in vertex),
        output_tokens=sum(usage.output_tokens for usage in vertex),
        cost_microdollars=gross,
    )
    if any(
        actual > maximum
        for actual, maximum in zip(consumed.as_tuple(), reserved.as_tuple(), strict=True)
    ):
        raise ValueError("observed provider usage exceeded its campaign reservation")
    credit = min(gross, _promotional_credit(tuple(usage for _, usage in usages), cards))
    return consumed, CampaignRunCost(
        gross_microdollars=gross,
        credit_microdollars=credit,
        net_microdollars=gross - credit,
        estimated_attempts=sum(usage.estimated for _, usage in usages),
    )


def _gross_cost(usages: tuple[_AttemptUsage, ...], cards: _MandateRateCards) -> int:
    # Priced on aggregate units so the result matches the reservation envelope.
    return cards.model.cost_microdollars(_token_units(usages)) + cards.firecrawl.cost_microdollars(
        ((ProviderRateUnit.CREDIT, sum(usage.firecrawl_credits for usage in usages)),)
    )


def _promotional_credit(usages: tuple[_AttemptUsage, ...], cards: _MandateRateCards) -> int:
    # Credits depend on when each attempt finished, so price each credit tier separately.
    credit = 0
    for basis_points, group in _group_by_credit(usages, cards.model).items():
        credit += cards.model.cost_microdollars(_token_units(group)) * basis_points // 10_000
    for basis_points, group in _group_by_credit(usages, cards.firecrawl).items():
        credits = ((ProviderRateUnit.CREDIT, sum(usage.firecrawl_credits for usage in group)),)
        credit += cards.firecrawl.cost_microdollars(credits) * basis_points // 10_000
    return credit


def _group_by_credit(
    usages: tuple[_AttemptUsage, ...], card: ProviderRateCard
) -> dict[int, tuple[_AttemptUsage, ...]]:
    groups: dict[int, tuple[_AttemptUsage, ...]] = {}
    for usage in usages:
        basis_points = card.credit_basis_points_at(usage.priced_at)
        groups[basis_points] = (*groups.get(basis_points, ()), usage)
    return groups


def _token_units(
    usages: tuple[_AttemptUsage, ...],
) -> tuple[tuple[ProviderRateUnit, int], ...]:
    return (
        (ProviderRateUnit.INPUT_TOKEN, sum(usage.input_tokens for usage in usages)),
        (ProviderRateUnit.OUTPUT_TOKEN, sum(usage.output_tokens for usage in usages)),
    )


def _per_call_maximum(reserved: ProviderBudgetEnvelope) -> tuple[int, int]:
    if reserved.gemini_calls < 1:
        return 0, 0
    return (
        reserved.input_tokens // reserved.gemini_calls,
        reserved.output_tokens // reserved.gemini_calls,
    )


def _attempt_usage(
    attempt: ProviderAttemptRow,
    receipt: ProviderAttemptReceiptRow | None,
    per_call: tuple[int, int],
) -> _AttemptUsage:
    if attempt.provider == "firecrawl":
        return _firecrawl_usage(attempt, receipt)
    return _vertex_usage(attempt, receipt, per_call)


def _vertex_usage(
    attempt: ProviderAttemptRow,
    receipt: ProviderAttemptReceiptRow | None,
    per_call: tuple[int, int],
) -> _AttemptUsage:
    input_cap, output_cap = per_call
    if receipt is None:
        return _AttemptUsage(
            attempt.authorized_request_limit, input_cap, output_cap, 0, attempt.started_at, True
        )
    maximum = receipt.observed_request_count_max
    requests = attempt.authorized_request_limit if maximum is None else int(maximum)
    if receipt.gemini_total_tokens is None:
        # Crashed or unparsed calls may still have been billed once; charge the
        # reserved per-call maximum instead of treating unknown usage as free.
        possibly_billed = requests > 0
        return _AttemptUsage(
            requests,
            input_cap if possibly_billed else 0,
            output_cap if possibly_billed else 0,
            0,
            receipt.finished_at,
            possibly_billed,
        )
    unanswered = requests - int(receipt.observed_request_count_min)
    return _AttemptUsage(
        requests,
        int(receipt.gemini_prompt_tokens or 0)
        + int(receipt.gemini_tool_tokens or 0)
        + unanswered * input_cap,
        int(receipt.gemini_thought_tokens or 0)
        + int(receipt.gemini_output_tokens or 0)
        + unanswered * output_cap,
        0,
        receipt.finished_at,
        unanswered > 0,
    )


def _firecrawl_usage(
    attempt: ProviderAttemptRow, receipt: ProviderAttemptReceiptRow | None
) -> _AttemptUsage:
    if receipt is None:
        return _AttemptUsage(
            attempt.authorized_request_limit,
            0,
            0,
            int(attempt.authorized_firecrawl_credit_limit or 0),
            attempt.started_at,
            True,
        )
    maximum = receipt.observed_request_count_max
    return _AttemptUsage(
        attempt.authorized_request_limit if maximum is None else int(maximum),
        0,
        0,
        _receipt_credits(attempt, receipt),
        receipt.finished_at,
        receipt.firecrawl_reported_credits is None,
    )


def _operation_count(
    usages: tuple[tuple[ProviderAttemptRow, _AttemptUsage], ...], operation: str
) -> int:
    return sum(
        attempt.provider == "firecrawl" and attempt.provider_operation == operation
        for attempt, _ in usages
    )


def _receipt_credits(
    attempt: ProviderAttemptRow, receipt: ProviderAttemptReceiptRow
) -> int:
    for value in (
        receipt.firecrawl_reported_credits,
        receipt.firecrawl_estimated_credits,
        receipt.firecrawl_unresolved_credits_max,
        attempt.authorized_firecrawl_credit_limit,
    ):
        if value is not None:
            return int(value)
    return 0


def _failed_before_run_usage() -> ProviderBudgetEnvelope:
    return ProviderBudgetEnvelope(1, 0, 0, 0, 0, 0, 0, 0, 0)
