from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.persistence.campaign_repositories import (
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    ForecastJobRow,
    ProviderAttemptReceiptRow,
    ProviderAttemptRow,
)
from oracle.providers.rate_cards import gemini_36_flash_standard_cost_microdollars


class CampaignUsageFinalizer:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def finalize(self, *, job_id: str, run_id: str | None, now: datetime) -> None:
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            repository = CampaignProviderBudgetRepository(session)
            authority = repository.authority(job.provider_reservation_id)
            consumed = (
                _consumed_usage(session, run_id=run_id, reserved=authority.envelope)
                if run_id is not None
                else _failed_before_run_usage(authority.envelope)
            )
            repository.finalize(authority, consumed=consumed, now=now)


def _consumed_usage(
    session: Session,
    *,
    run_id: str,
    reserved: ProviderBudgetEnvelope,
) -> ProviderBudgetEnvelope:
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
    gemini_calls = 0
    provider_requests = 0
    searches = 0
    scrapes = 0
    firecrawl_credits = 0
    input_tokens = 0
    output_tokens = 0
    for attempt, receipt in attempts:
        if attempt.provider == "vertex":
            gemini_calls += 1
        elif attempt.provider_operation == "search":
            searches += 1
        elif attempt.provider_operation == "scrape":
            scrapes += 1
        if receipt is None:
            provider_requests += attempt.authorized_request_limit
            if attempt.provider == "firecrawl":
                firecrawl_credits += int(attempt.authorized_firecrawl_credit_limit or 0)
            continue
        observed = receipt.observed_request_count_max
        provider_requests += (
            attempt.authorized_request_limit if observed is None else int(observed)
        )
        input_tokens += int(receipt.gemini_prompt_tokens or 0)
        output_tokens += int(receipt.gemini_thought_tokens or 0) + int(
            receipt.gemini_output_tokens or 0
        )
        if attempt.provider == "firecrawl":
            firecrawl_credits += _receipt_credits(attempt, receipt)
    cost = gemini_36_flash_standard_cost_microdollars(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )
    consumed = ProviderBudgetEnvelope(
        forecast_count=1,
        gemini_calls=gemini_calls,
        provider_attempts=provider_requests,
        firecrawl_searches=searches,
        firecrawl_scrapes=scrapes,
        firecrawl_credits=firecrawl_credits,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cost_microdollars=cost,
    )
    if any(
        actual > maximum
        for actual, maximum in zip(consumed.as_tuple(), reserved.as_tuple(), strict=True)
    ):
        raise ValueError("observed provider usage exceeded its campaign reservation")
    return consumed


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


def _failed_before_run_usage(reserved: ProviderBudgetEnvelope) -> ProviderBudgetEnvelope:
    del reserved
    return ProviderBudgetEnvelope(1, 0, 0, 0, 0, 0, 0, 0, 0)
