from __future__ import annotations

from datetime import datetime
from typing import cast

from sqlalchemy.orm import Session

from oracle.core.types import JsonValue
from oracle.evaluation.trading_schemas import (
    PromotionCertificate,
    PromotionReport,
    TradingCohortIdentity,
    TradingEvaluationSnapshot,
    trading_cohort_hash,
)
from oracle.persistence.models import (
    CampaignEvaluationSnapshotRow,
    PromotionCertificateRow,
    PromotionReportRow,
    TradingCohortRow,
)


class TradingEvaluationRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def register_cohort(
        self,
        *,
        mandate_id: str,
        identity: TradingCohortIdentity,
        registered_at: datetime,
        campaign_started_at: datetime,
    ) -> str:
        cohort_hash = trading_cohort_hash(identity)
        existing = self._session.get(TradingCohortRow, cohort_hash)
        payload = cast(dict[str, object], identity.model_dump(mode="json"))
        if existing is not None:
            if (
                existing.mandate_id != mandate_id
                or existing.cohort_hash != cohort_hash
                or existing.identity_payload != payload
                or existing.campaign_started_at != campaign_started_at
            ):
                raise ValueError("trading cohort identity conflicts with its stored record")
            return cohort_hash
        self._session.add(
            TradingCohortRow(
                id=cohort_hash,
                mandate_id=mandate_id,
                mandate_hash=identity.mandate_hash,
                strategy=identity.strategy.value,
                cohort_hash=cohort_hash,
                registered_at=registered_at,
                campaign_started_at=campaign_started_at,
                identity_payload=payload,
            )
        )
        return cohort_hash

    def save_snapshot(self, snapshot: TradingEvaluationSnapshot) -> None:
        self._require_cohort(snapshot.cohort_hash)
        payload = cast(dict[str, object], snapshot.model_dump(mode="json"))
        existing = self._session.get(CampaignEvaluationSnapshotRow, snapshot.snapshot_hash)
        if existing is not None:
            self._require_same_payload(existing.payload, payload, "evaluation snapshot")
            return
        self._session.add(
            CampaignEvaluationSnapshotRow(
                id=snapshot.snapshot_hash,
                cohort_id=snapshot.cohort_hash,
                evaluated_at=snapshot.evaluated_at,
                data_through=snapshot.data_through,
                bootstrap_seed=snapshot.bootstrap_seed,
                snapshot_hash=snapshot.snapshot_hash,
                payload=payload,
            )
        )

    def save_report(self, report: PromotionReport) -> None:
        self._require_cohort(report.cohort_hash)
        snapshot = self._session.get(CampaignEvaluationSnapshotRow, report.snapshot_hash)
        if snapshot is None or snapshot.cohort_id != report.cohort_hash:
            raise ValueError("promotion report requires its cohort evaluation snapshot")
        payload = cast(dict[str, object], report.model_dump(mode="json"))
        existing = self._session.get(PromotionReportRow, report.report_hash)
        if existing is not None:
            self._require_same_payload(existing.payload, payload, "promotion report")
            return
        self._session.add(
            PromotionReportRow(
                id=report.report_hash,
                cohort_id=report.cohort_hash,
                snapshot_id=report.snapshot_hash,
                evaluated_at=report.evaluated_at,
                eligible=report.eligible,
                report_hash=report.report_hash,
                payload=payload,
            )
        )

    def save_certificate(self, certificate: PromotionCertificate) -> None:
        report = self._session.get(PromotionReportRow, certificate.report_hash)
        if report is None or report.cohort_id != certificate.cohort_hash or not report.eligible:
            raise ValueError("promotion certificate requires an eligible stored report")
        payload = cast(dict[str, object], certificate.model_dump(mode="json"))
        existing = self._session.get(PromotionCertificateRow, certificate.certificate_hash)
        if existing is not None:
            self._require_same_payload(existing.payload, payload, "promotion certificate")
            return
        self._session.add(
            PromotionCertificateRow(
                id=certificate.certificate_hash,
                cohort_id=certificate.cohort_hash,
                report_id=certificate.report_hash,
                issued_at=certificate.issued_at,
                certificate_hash=certificate.certificate_hash,
                payload=payload,
            )
        )

    def _require_cohort(self, cohort_hash: str) -> TradingCohortRow:
        cohort = self._session.get(TradingCohortRow, cohort_hash)
        if cohort is None:
            raise ValueError("trading evaluation requires a registered cohort")
        return cohort

    @staticmethod
    def _require_same_payload(
        stored: dict[str, object], expected: dict[str, object], record_type: str
    ) -> None:
        if cast(JsonValue, stored) != cast(JsonValue, expected):
            raise ValueError(f"{record_type} hash conflicts with its stored payload")
