from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import cast

from sqlalchemy import Connection, case, func, select
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.persistence.models import (
    CampaignMandateEndingRow,
    CampaignMandateRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
)
from oracle.trading.schemas import CampaignMandate


class CampaignBudgetExceededError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class ProviderBudgetEnvelope:
    forecast_count: int
    gemini_calls: int
    provider_attempts: int
    firecrawl_searches: int
    firecrawl_scrapes: int
    firecrawl_credits: int
    input_tokens: int
    output_tokens: int
    cost_microdollars: int

    def __post_init__(self) -> None:
        if any(value < 0 for value in self.as_tuple()):
            raise ValueError("provider budget envelope values must be nonnegative")

    def as_tuple(self) -> tuple[int, ...]:
        return (
            self.forecast_count,
            self.gemini_calls,
            self.provider_attempts,
            self.firecrawl_searches,
            self.firecrawl_scrapes,
            self.firecrawl_credits,
            self.input_tokens,
            self.output_tokens,
            self.cost_microdollars,
        )


def mandate_forecast_envelope(mandate: CampaignMandate) -> ProviderBudgetEnvelope:
    """The per-forecast envelope a mandate's totals were multiplied from."""
    limits = mandate.provider_limits
    count = limits.max_forecasts
    if count <= 0:
        raise ValueError("mandate authorizes no forecasts")
    totals = (
        limits.max_forecasts,
        limits.max_gemini_calls,
        limits.max_provider_attempts,
        limits.max_firecrawl_searches,
        limits.max_firecrawl_scrapes,
        limits.max_firecrawl_credits,
        limits.max_input_tokens,
        limits.max_output_tokens,
        limits.max_cost_microdollars,
    )
    if any(total % count for total in totals):
        raise ValueError("mandate provider limits are not a whole per-forecast envelope")
    return ProviderBudgetEnvelope(*(total // count for total in totals))


@dataclass(frozen=True, slots=True)
class ProviderBudgetFinalization:
    reservation_id: str
    finalized_at: datetime
    consumed: ProviderBudgetEnvelope
    credit_microdollars: int | None


@dataclass(frozen=True, slots=True)
class ProviderBudgetAuthority:
    reservation_id: str
    mandate_id: str
    mandate_hash: str
    job_id: str
    budget_date: date
    envelope: ProviderBudgetEnvelope
    reservation_hash: str


class CampaignMandateRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def save(self, mandate: CampaignMandate) -> CampaignMandate:
        existing = self._session.get(CampaignMandateRow, mandate.id)
        if existing is not None:
            stored = CampaignMandate.model_validate(existing.payload)
            if stored != mandate:
                raise ValueError(f"campaign mandate {mandate.id!r} already differs")
            return stored
        self._session.add(
            CampaignMandateRow(
                id=mandate.id,
                version=mandate.version,
                created_at=mandate.created_at,
                starts_at=mandate.starts_at,
                expires_at=mandate.expires_at,
                bankroll_microdollars=mandate.bankroll_microdollars,
                mandate_hash=mandate.mandate_hash,
                payload=mandate.model_dump(mode="json"),
            )
        )
        self._session.flush()
        return mandate

    def active(self, *, at: datetime) -> CampaignMandate | None:
        """The mandate whose window covers ``at`` and that no operator has ended."""
        _require_aware(at)
        ended = select(CampaignMandateEndingRow.mandate_id).where(
            CampaignMandateEndingRow.ended_at <= at
        )
        rows = tuple(
            self._session.execute(
                select(CampaignMandateRow).where(
                    CampaignMandateRow.starts_at <= at,
                    CampaignMandateRow.expires_at > at,
                    CampaignMandateRow.id.not_in(ended),
                )
            ).scalars()
        )
        if len(rows) > 1:
            raise ValueError("multiple campaign mandates are active")
        return None if not rows else CampaignMandate.model_validate(rows[0].payload)

    def get(self, mandate_id: str) -> CampaignMandate | None:
        row = self._session.get(CampaignMandateRow, mandate_id)
        return None if row is None else CampaignMandate.model_validate(row.payload)

    def ended_at(self, mandate_id: str) -> datetime | None:
        row = self._session.get(CampaignMandateEndingRow, mandate_id)
        return None if row is None else row.ended_at

    def is_active(self, mandate: CampaignMandate, *, at: datetime) -> bool:
        _require_aware(at)
        ended_at = self.ended_at(mandate.id)
        if ended_at is not None and ended_at <= at:
            return False
        return mandate.starts_at <= at < mandate.expires_at

    def end(self, mandate_id: str, *, at: datetime, reason: str) -> datetime:
        """Stop new work under a mandate; its positions keep settling."""
        _require_aware(at)
        if self._session.get(CampaignMandateRow, mandate_id) is None:
            raise ValueError(f"unknown campaign mandate {mandate_id!r}")
        existing = self.ended_at(mandate_id)
        if existing is not None:
            return existing
        self._session.add(
            CampaignMandateEndingRow(mandate_id=mandate_id, ended_at=at, reason=reason)
        )
        self._session.flush()
        return at


class CampaignProviderBudgetRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def reserve_forecast(
        self,
        *,
        reservation_id: str,
        mandate: CampaignMandate,
        job_id: str,
        envelope: ProviderBudgetEnvelope,
        now: datetime,
    ) -> ProviderBudgetAuthority:
        _require_aware(now)
        connection = self._session.connection()
        if connection.dialect.name == "sqlite":
            _materialize_sqlite_transaction(connection)
        stored = self._session.get(CampaignMandateRow, mandate.id)
        if stored is None or stored.mandate_hash != mandate.mandate_hash:
            raise ValueError("provider reservation mandate is not durably registered")
        if not CampaignMandateRepository(self._session).is_active(mandate, at=now):
            raise ValueError("provider reservation mandate is not active")
        budget_date = now.astimezone(UTC).date()
        reservation_hash = _reservation_hash(
            reservation_id=reservation_id,
            mandate=mandate,
            job_id=job_id,
            budget_date=budget_date,
            envelope=envelope,
        )
        existing = self._session.execute(
            select(ProviderBudgetReservationRow).where(
                ProviderBudgetReservationRow.mandate_id == mandate.id,
                ProviderBudgetReservationRow.job_id == job_id,
            )
        ).scalar_one_or_none()
        if existing is not None:
            if existing.reservation_hash != reservation_hash:
                raise ValueError("forecast job already has a different budget reservation")
            return _authority(existing)

        campaign_used = self._used(mandate.id, budget_date=None)
        daily_used = self._used(mandate.id, budget_date=budget_date)
        _require_capacity(
            campaign_used,
            envelope,
            _campaign_limits(mandate),
            scope="campaign",
        )
        _require_capacity(
            daily_used,
            envelope,
            _daily_limits(mandate),
            scope="UTC day",
        )
        row = ProviderBudgetReservationRow(
            id=reservation_id,
            mandate_id=mandate.id,
            mandate_hash=mandate.mandate_hash,
            job_id=job_id,
            budget_date=budget_date.isoformat(),
            reserved_at=now,
            **_envelope_values(envelope),
            reservation_hash=reservation_hash,
        )
        self._session.add(row)
        self._session.flush()
        return _authority(row)

    def finalize(
        self,
        authority: ProviderBudgetAuthority,
        *,
        consumed: ProviderBudgetEnvelope,
        now: datetime,
        credit_microdollars: int | None = None,
    ) -> ProviderBudgetFinalization:
        """Record consumption once; a retry with the same usage returns the stored row."""
        _require_aware(now)
        reservation = self._session.get(
            ProviderBudgetReservationRow,
            authority.reservation_id,
        )
        if reservation is None or reservation.reservation_hash != authority.reservation_hash:
            raise ValueError("provider budget authority is not durably registered")
        # Usage above the reservation is recorded as observed, never refused: the
        # finalization is the true spend, and capacity checks sum it for later work.
        if credit_microdollars is not None and not (
            0 <= credit_microdollars <= consumed.cost_microdollars
        ):
            raise ValueError("provider credit must lie between zero and the gross cost")
        existing = self.finalization(authority.reservation_id)
        if existing is not None:
            # The finalization time is not part of the identity: a supervisor retry
            # after a later failure must not wedge on its own earlier record.
            if existing.consumed != consumed:
                raise ValueError("provider budget reservation already has a different finalization")
            return existing
        payload: dict[str, JsonValue] = {
            "reservation_id": authority.reservation_id,
            "finalized_at": now.isoformat(),
            "consumed": list(consumed.as_tuple()),
        }
        if credit_microdollars is not None:
            payload["credit_microdollars"] = credit_microdollars
        self._session.add(
            ProviderBudgetFinalizationRow(
                reservation_id=authority.reservation_id,
                finalized_at=now,
                **_envelope_values(consumed),
                finalization_hash=sha256_json(payload),
                credit_microdollars=credit_microdollars,
            )
        )
        self._session.flush()
        return ProviderBudgetFinalization(
            reservation_id=authority.reservation_id,
            finalized_at=now,
            consumed=consumed,
            credit_microdollars=credit_microdollars,
        )

    def finalization(self, reservation_id: str) -> ProviderBudgetFinalization | None:
        row = self._session.get(ProviderBudgetFinalizationRow, reservation_id)
        if row is None:
            return None
        return ProviderBudgetFinalization(
            reservation_id=row.reservation_id,
            finalized_at=row.finalized_at,
            consumed=ProviderBudgetEnvelope(
                *(int(getattr(row, field)) for field in _ENVELOPE_FIELDS)
            ),
            credit_microdollars=(
                None if row.credit_microdollars is None else int(row.credit_microdollars)
            ),
        )

    def authority(self, reservation_id: str) -> ProviderBudgetAuthority:
        row = self._session.get(ProviderBudgetReservationRow, reservation_id)
        if row is None:
            raise ValueError(f"unknown provider reservation {reservation_id!r}")
        return _authority(row)

    def _used(self, mandate_id: str, budget_date: date | None) -> ProviderBudgetEnvelope:
        """Forecast capacity in use: open reservations at their envelope, finalized forecasts
        at their spend.

        A finalization without a forecast is either a release (all zero) or a run triage
        rejected. Its spend is bounded by the mandate's daily triage cap instead, so it never
        takes capacity from the forecasts the mandate authorizes.
        """
        reservation = ProviderBudgetReservationRow
        finalization = ProviderBudgetFinalizationRow
        columns = tuple(
            func.coalesce(
                func.sum(
                    case(
                        (finalization.forecast_count == 0, 0),
                        else_=func.coalesce(
                            getattr(finalization, field), getattr(reservation, field)
                        ),
                    )
                ),
                0,
            )
            for field in _ENVELOPE_FIELDS
        )
        statement = (
            select(*columns)
            .select_from(reservation)
            .outerjoin(finalization, finalization.reservation_id == reservation.id)
            .where(reservation.mandate_id == mandate_id)
        )
        if budget_date is not None:
            statement = statement.where(reservation.budget_date == budget_date.isoformat())
        return ProviderBudgetEnvelope(*map(int, self._session.execute(statement).one()))


def usage_overrun(
    reserved: ProviderBudgetEnvelope, consumed: ProviderBudgetEnvelope
) -> dict[str, int]:
    """Each envelope field whose consumption exceeded its reservation, by how much."""
    return {
        field: actual - limit
        for field, actual, limit in zip(
            _ENVELOPE_FIELDS, consumed.as_tuple(), reserved.as_tuple(), strict=True
        )
        if actual > limit
    }


def campaign_job_idempotency_key(job_id: str, generation: int = 0) -> str:
    """The operation key of one dispatch of a campaign job.

    Generation 0 keeps the original key so operations dispatched before
    re-dispatch existed still reconcile.
    """
    if generation < 0:
        raise ValueError("dispatch generation must be nonnegative")
    if generation == 0:
        return f"campaign-forecast-{sha256_json(job_id)[:32]}"
    digest = sha256_json({"job": job_id, "generation": generation})
    return f"campaign-forecast-{digest[:32]}"


_ENVELOPE_FIELDS = (
    "forecast_count",
    "gemini_calls",
    "provider_attempts",
    "firecrawl_searches",
    "firecrawl_scrapes",
    "firecrawl_credits",
    "input_tokens",
    "output_tokens",
    "cost_microdollars",
)


def _envelope_values(envelope: ProviderBudgetEnvelope) -> dict[str, int]:
    return dict(zip(_ENVELOPE_FIELDS, envelope.as_tuple(), strict=True))


def _campaign_limits(mandate: CampaignMandate) -> ProviderBudgetEnvelope:
    limits = mandate.provider_limits
    return ProviderBudgetEnvelope(
        limits.max_forecasts,
        limits.max_gemini_calls,
        limits.max_provider_attempts,
        limits.max_firecrawl_searches,
        limits.max_firecrawl_scrapes,
        limits.max_firecrawl_credits,
        limits.max_input_tokens,
        limits.max_output_tokens,
        limits.max_cost_microdollars,
    )


def _daily_limits(mandate: CampaignMandate) -> ProviderBudgetEnvelope:
    limits = mandate.provider_limits
    return ProviderBudgetEnvelope(
        limits.max_daily_forecasts,
        limits.max_daily_gemini_calls,
        limits.max_daily_provider_attempts,
        limits.max_daily_firecrawl_searches,
        limits.max_daily_firecrawl_scrapes,
        limits.max_daily_firecrawl_credits,
        limits.max_daily_input_tokens,
        limits.max_daily_output_tokens,
        limits.max_daily_cost_microdollars,
    )


def _require_capacity(
    used: ProviderBudgetEnvelope,
    requested: ProviderBudgetEnvelope,
    limits: ProviderBudgetEnvelope,
    *,
    scope: str,
) -> None:
    for field, current, addition, limit in zip(
        _ENVELOPE_FIELDS,
        used.as_tuple(),
        requested.as_tuple(),
        limits.as_tuple(),
        strict=True,
    ):
        if current + addition > limit:
            raise CampaignBudgetExceededError(f"{scope} {field} budget would be exceeded")


def _reservation_hash(
    *,
    reservation_id: str,
    mandate: CampaignMandate,
    job_id: str,
    budget_date: date,
    envelope: ProviderBudgetEnvelope,
) -> str:
    return sha256_json(
        cast(
            JsonValue,
            {
                "reservation_id": reservation_id,
                "mandate_id": mandate.id,
                "mandate_hash": mandate.mandate_hash,
                "job_id": job_id,
                "budget_date": budget_date.isoformat(),
                "envelope": list(envelope.as_tuple()),
            },
        )
    )


def _authority(row: ProviderBudgetReservationRow) -> ProviderBudgetAuthority:
    return ProviderBudgetAuthority(
        reservation_id=row.id,
        mandate_id=row.mandate_id,
        mandate_hash=row.mandate_hash,
        job_id=row.job_id,
        budget_date=date.fromisoformat(row.budget_date),
        envelope=ProviderBudgetEnvelope(*(int(getattr(row, field)) for field in _ENVELOPE_FIELDS)),
        reservation_hash=row.reservation_hash,
    )


def _materialize_sqlite_transaction(connection: Connection) -> None:
    driver_connection = connection.connection.driver_connection
    if getattr(driver_connection, "in_transaction", None) is False:
        connection.exec_driver_sql("BEGIN IMMEDIATE")


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("campaign budget timestamps must include a UTC offset")
