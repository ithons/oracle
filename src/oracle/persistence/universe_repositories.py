from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.persistence.models import (
    ContractVersionRow,
    FavoriteScanSignalRow,
    ForecastJobRow,
    UniverseDecisionRow,
    UniverseObservationRow,
    UniverseScanRow,
)
from oracle.trading.schemas import ContractVersion


@dataclass(frozen=True, slots=True)
class PersistedUniverseDecision:
    id: str
    scan_id: str
    contract_version_id: str
    included: bool
    reason_code: str
    reason_detail: str | None
    score_bps: int | None
    decided_at: datetime


class UniverseRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def start_scan(
        self,
        *,
        scan_id: str,
        mandate_id: str,
        started_at: datetime,
        min_close_time: datetime,
        max_close_time: datetime,
    ) -> None:
        existing = self._session.get(UniverseScanRow, scan_id)
        if existing is not None:
            expected = (
                mandate_id,
                started_at,
                min_close_time,
                max_close_time,
            )
            actual = (
                existing.mandate_id,
                existing.started_at,
                existing.min_close_time,
                existing.max_close_time,
            )
            if actual != expected:
                raise ValueError(f"universe scan {scan_id!r} already differs")
            return
        self._session.add(
            UniverseScanRow(
                id=scan_id,
                mandate_id=mandate_id,
                started_at=started_at,
                completed_at=None,
                min_close_time=min_close_time,
                max_close_time=max_close_time,
                page_count=0,
                status="running",
                error_code=None,
            )
        )
        self._session.flush()

    def observe(
        self,
        *,
        scan_id: str,
        ordinal: int,
        ticker: str | None,
        observed_at: datetime,
        payload: dict[str, JsonValue],
        parse_error_code: str | None,
    ) -> None:
        payload_hash = sha256_json(payload)
        observation_id = f"observation_{sha256_json({'scan': scan_id, 'ordinal': ordinal})[:32]}"
        existing = self._session.get(UniverseObservationRow, observation_id)
        if existing is not None:
            if existing.payload_hash != payload_hash:
                raise ValueError("universe observation identity collision")
            return
        self._session.add(
            UniverseObservationRow(
                id=observation_id,
                scan_id=scan_id,
                ordinal=ordinal,
                ticker=ticker,
                observed_at=observed_at,
                payload_hash=payload_hash,
                payload=payload,
                parse_error_code=parse_error_code,
            )
        )
        self._session.flush()

    def save_contract(self, contract: ContractVersion) -> ContractVersion:
        same = self._session.execute(
            select(ContractVersionRow).where(
                ContractVersionRow.ticker == contract.ticker,
                ContractVersionRow.content_hash == contract.content_hash,
            )
        ).scalar_one_or_none()
        if same is not None:
            return ContractVersion.model_validate(same.payload)
        prior = self._session.execute(
            select(ContractVersionRow)
            .where(ContractVersionRow.ticker == contract.ticker)
            .order_by(ContractVersionRow.observed_at.desc())
            .limit(1)
        ).scalar_one_or_none()
        stored = contract.model_copy(
            update={"supersedes_id": prior.id if prior is not None else None}
        )
        self._session.add(
            ContractVersionRow(
                id=stored.id,
                ticker=stored.ticker,
                event_ticker=stored.event_ticker,
                category=stored.category,
                close_time=stored.close_time,
                observed_at=stored.observed_at,
                content_hash=stored.content_hash,
                supersedes_id=stored.supersedes_id,
                payload=stored.model_dump(mode="json"),
            )
        )
        self._session.flush()
        return stored

    def save_decision(self, decision: PersistedUniverseDecision) -> None:
        existing = self._session.get(UniverseDecisionRow, decision.id)
        if existing is not None:
            if existing.contract_version_id != decision.contract_version_id:
                raise ValueError("universe decision identity collision")
            return
        self._session.add(
            UniverseDecisionRow(
                id=decision.id,
                scan_id=decision.scan_id,
                contract_version_id=decision.contract_version_id,
                included=decision.included,
                reason_code=decision.reason_code,
                reason_detail=decision.reason_detail,
                score_bps=decision.score_bps,
                decided_at=decision.decided_at,
            )
        )
        self._session.flush()

    def schedule_job(
        self,
        *,
        job_id: str,
        mandate_id: str,
        scan_id: str,
        decision_id: str,
        contract_version_id: str,
        provider_reservation_id: str,
        scheduled_at: datetime,
        rank: int,
        trade_cutoff_at: datetime | None = None,
    ) -> None:
        self._session.add(
            ForecastJobRow(
                id=job_id,
                mandate_id=mandate_id,
                scan_id=scan_id,
                universe_decision_id=decision_id,
                contract_version_id=contract_version_id,
                provider_reservation_id=provider_reservation_id,
                scheduled_at=scheduled_at,
                rank=rank,
                status="scheduled",
                trade_cutoff_at=trade_cutoff_at,
            )
        )
        self._session.flush()

    def has_job(self, *, mandate_id: str, contract_version_id: str) -> bool:
        return (
            self._session.scalar(
                select(ForecastJobRow.id).where(
                    ForecastJobRow.mandate_id == mandate_id,
                    ForecastJobRow.contract_version_id == contract_version_id,
                )
            )
            is not None
        )

    def scheduled_keys(
        self, mandate_id: str
    ) -> tuple[frozenset[str], frozenset[str], frozenset[str]]:
        """Contract versions, tickers and events that already have a job under this mandate."""
        rows = self._session.execute(
            select(
                ForecastJobRow.contract_version_id,
                ContractVersionRow.ticker,
                ContractVersionRow.event_ticker,
            )
            .join(ContractVersionRow, ContractVersionRow.id == ForecastJobRow.contract_version_id)
            .where(ForecastJobRow.mandate_id == mandate_id)
        ).all()
        return (
            frozenset(str(row.contract_version_id) for row in rows),
            frozenset(str(row.ticker) for row in rows),
            frozenset(str(row.event_ticker) for row in rows),
        )

    def favorite_pick_keys(self, mandate_id: str) -> tuple[frozenset[str], frozenset[str]]:
        """Tickers and events the favorite baseline already holds through a scan pick."""
        rows = self._session.execute(
            select(FavoriteScanSignalRow.ticker, FavoriteScanSignalRow.event_ticker).where(
                FavoriteScanSignalRow.mandate_id == mandate_id
            )
        ).all()
        return (
            frozenset(str(row.ticker) for row in rows),
            frozenset(str(row.event_ticker) for row in rows),
        )

    def finish_scan(
        self,
        scan_id: str,
        *,
        completed_at: datetime,
        page_count: int,
        status: str = "completed",
        error_code: str | None = None,
        funnel: dict[str, JsonValue] | None = None,
    ) -> None:
        changed = self._session.execute(
            update(UniverseScanRow)
            .where(UniverseScanRow.id == scan_id, UniverseScanRow.status == "running")
            .values(
                completed_at=completed_at,
                page_count=page_count,
                status=status,
                error_code=error_code,
                funnel=funnel,
            )
            .returning(UniverseScanRow.id)
        ).scalar_one_or_none()
        if changed is None:
            raise ValueError("universe scan is missing or already terminal")
