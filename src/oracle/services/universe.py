from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import KalshiClientError, parse_kalshi_market
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.universe_repositories import (
    PersistedUniverseDecision,
    UniverseRepository,
)
from oracle.trading.schemas import CampaignMandate
from oracle.trading.universe import (
    RankedCandidate,
    assess_market,
    build_contract_version,
    select_diverse_candidates,
)


class UniverseMarketClient(Protocol):
    def iter_markets(
        self,
        *,
        limit: int = 1_000,
        min_close_ts: datetime | None = None,
        max_close_ts: datetime | None = None,
        mve_filter: str | None = None,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 100,
    ) -> AsyncIterator[dict[str, JsonValue]]:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class UniverseScanResult:
    scan_id: str
    observed_count: int
    eligible_count: int
    scheduled_job_ids: tuple[str, ...]


class UniverseEngine:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: UniverseMarketClient,
        per_forecast_budget: ProviderBudgetEnvelope,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._per_forecast_budget = per_forecast_budget

    async def scan(
        self,
        mandate: CampaignMandate,
        *,
        now: datetime,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> UniverseScanResult:
        _require_aware(now)
        rules = mandate.universe_rules
        min_close = now + timedelta(seconds=rules.min_close_seconds)
        max_close = now + timedelta(seconds=rules.max_close_seconds)
        scan_id = f"scan_{sha256_json({'mandate': mandate.id, 'at': now.isoformat()})[:32]}"
        with self._session_factory.begin() as session:
            UniverseRepository(session).start_scan(
                scan_id=scan_id,
                mandate_id=mandate.id,
                started_at=now,
                min_close_time=min_close,
                max_close_time=max_close,
            )

        payloads: list[dict[str, JsonValue]] = []
        try:
            async for payload in self._market_client.iter_markets(
                min_close_ts=min_close,
                max_close_ts=max_close,
                mve_filter="exclude",
                is_cancelled=is_cancelled,
            ):
                payloads.append(payload)
        except Exception:
            with self._session_factory.begin() as session:
                UniverseRepository(session).finish_scan(
                    scan_id,
                    completed_at=now,
                    page_count=0,
                    status="failed",
                    error_code="market_listing_failed",
                )
            raise

        ranked: list[RankedCandidate] = []
        decisions: dict[str, PersistedUniverseDecision] = {}
        with self._session_factory.begin() as session:
            repository = UniverseRepository(session)
            for ordinal, payload in enumerate(payloads, start=1):
                ticker_value = payload.get("ticker")
                ticker = ticker_value if isinstance(ticker_value, str) else None
                try:
                    market = parse_kalshi_market(payload)
                except (KalshiClientError, ValueError):
                    repository.observe(
                        scan_id=scan_id,
                        ordinal=ordinal,
                        ticker=ticker,
                        observed_at=now,
                        payload=payload,
                        parse_error_code="invalid_market_payload",
                    )
                    continue
                assessment = assess_market(
                    market,
                    now=now,
                    min_close_seconds=rules.min_close_seconds,
                    max_close_seconds=rules.max_close_seconds,
                )
                try:
                    contract = repository.save_contract(
                        build_contract_version(market, observed_at=now)
                    )
                except ValueError:
                    repository.observe(
                        scan_id=scan_id,
                        ordinal=ordinal,
                        ticker=market.ticker,
                        observed_at=now,
                        payload=payload,
                        parse_error_code=assessment.reason.value,
                    )
                    continue
                repository.observe(
                    scan_id=scan_id,
                    ordinal=ordinal,
                    ticker=market.ticker,
                    observed_at=now,
                    payload=payload,
                    parse_error_code=None,
                )
                decision_digest = sha256_json(
                    {"scan": scan_id, "contract": contract.id}
                )
                decision_id = f"decision_{decision_digest[:32]}"
                decision = PersistedUniverseDecision(
                    id=decision_id,
                    scan_id=scan_id,
                    contract_version_id=contract.id,
                    included=assessment.included,
                    reason_code=assessment.reason.value,
                    reason_detail=assessment.detail,
                    score_bps=assessment.score_bps,
                    decided_at=now,
                )
                repository.save_decision(decision)
                decisions[contract.id] = decision
                if assessment.included:
                    ranked.append(RankedCandidate(market, contract, assessment))

            selected = select_diverse_candidates(
                tuple(ranked),
                limit=min(rules.max_daily_forecasts, mandate.provider_limits.max_daily_forecasts),
            )
            cancelled = is_cancelled is not None and is_cancelled()
            if cancelled:
                selected = ()
            scheduled: list[str] = []
            budget_repository = CampaignProviderBudgetRepository(session)
            for rank, candidate in enumerate(selected, start=1):
                if repository.has_job(
                    mandate_id=mandate.id,
                    contract_version_id=candidate.contract.id,
                ):
                    continue
                job_digest = sha256_json(
                    {"mandate": mandate.id, "contract": candidate.contract.id}
                )
                job_id = f"job_{job_digest[:32]}"
                reservation_id = f"budget_{sha256_json({'job': job_id})[:32]}"
                try:
                    authority = budget_repository.reserve_forecast(
                        reservation_id=reservation_id,
                        mandate=mandate,
                        job_id=job_id,
                        envelope=self._per_forecast_budget,
                        now=now,
                    )
                except CampaignBudgetExceededError:
                    break
                repository.schedule_job(
                    job_id=job_id,
                    mandate_id=mandate.id,
                    scan_id=scan_id,
                    decision_id=decisions[candidate.contract.id].id,
                    contract_version_id=candidate.contract.id,
                    provider_reservation_id=authority.reservation_id,
                    scheduled_at=now,
                    rank=rank,
                )
                scheduled.append(job_id)
            repository.finish_scan(
                scan_id,
                completed_at=now,
                page_count=0,
                status="cancelled" if cancelled else "completed",
            )
        return UniverseScanResult(
            scan_id=scan_id,
            observed_count=len(payloads),
            eligible_count=len(ranked),
            scheduled_job_ids=tuple(scheduled),
        )


def next_scan_time(now: datetime, *, interval_minutes: int = 15) -> datetime:
    _require_aware(now)
    if interval_minutes <= 0:
        raise ValueError("scan interval must be positive")
    return now.astimezone(UTC) + timedelta(minutes=interval_minutes)


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("universe engine timestamps must include a UTC offset")
