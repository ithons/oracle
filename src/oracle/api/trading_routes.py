from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Literal, cast

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.api.trading_schemas import (
    EmergencyStopRequest,
    EquityMarkPayload,
    FillPayload,
    MandatePinPayload,
    OrderListPayload,
    OrderPayload,
    PortfolioPayload,
    PositionPayload,
    ReconciliationPayload,
    ResearchQualityPerformancePayload,
    RiskViolationCountPayload,
    StrategyPerformancePayload,
    TradingAlertPayload,
    TradingEventListPayload,
    TradingEventPayload,
    TradingPerformancePayload,
    TradingPromotionCohortPayload,
    TradingPromotionPayload,
    TradingStatusPayload,
    TradingSystemPayload,
    UniverseDecisionPayload,
    UniverseFunnelPayload,
    UniversePayload,
    UniverseSamplePayload,
)
from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.evaluation.trading_schemas import (
    PromotionCertificate,
    PromotionReport,
    TradingEvaluationSnapshot,
)
from oracle.persistence.browser_events import (
    BrowserActionRepository,
    TradingEventRecord,
    TradingEventRepository,
)
from oracle.persistence.models import (
    CampaignEvaluationSnapshotRow,
    CampaignSupervisorStateRow,
    ContractVersionRow,
    FillRow,
    ForecastJobRow,
    OrderEventRow,
    OrderIntentRow,
    PositionRow,
    PromotionCertificateRow,
    PromotionReportRow,
    ReconciliationRunRow,
    TradingAlertRow,
    TradingCohortRow,
    TradingRuntimeStateRow,
    UniverseDecisionRow,
    UniverseScanRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.services.campaign_decisions import PositionMark, position_mark
from oracle.services.campaign_reporting import (
    RISK_VIOLATION_LABELS,
    MandateSummary,
    StrategyPnl,
    latest_valuations,
    mandate_for_reporting,
    mandate_pnl,
)
from oracle.trading.types import (
    microdollars_to_decimal_string,
    price_to_decimal_string,
    quantity_to_decimal_string,
)

# Two missed 15-minute scan intervals plus slack for a long scan.
FEED_STALE_AFTER_SECONDS = 45 * 60


def create_trading_router(
    session_factory_provider: Callable[[], sessionmaker[Session]],
    *,
    clock: Callable[[], datetime] = utc_now,
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/trading", tags=["trading"])

    @router.get("/status")
    async def status() -> TradingStatusPayload:
        with session_factory_provider().begin() as session:
            return trading_status_payload(session, now=clock())

    @router.get("/markets")
    async def markets(limit: int = Query(default=100, ge=1, le=500)) -> UniversePayload:
        with session_factory_provider().begin() as session:
            return universe_payload(session, limit=limit)

    @router.get("/portfolio")
    async def portfolio(
        mandate_id: str | None = Query(default=None, max_length=64),
    ) -> PortfolioPayload:
        with session_factory_provider().begin() as session:
            return portfolio_payload(session, now=clock(), mandate_id=mandate_id)

    @router.get("/orders")
    async def orders(limit: int = Query(default=100, ge=1, le=500)) -> OrderListPayload:
        with session_factory_provider().begin() as session:
            return order_list_payload(session, limit=limit)

    @router.get("/performance")
    async def performance(
        mandate_id: str | None = Query(default=None, max_length=64),
    ) -> TradingPerformancePayload:
        with session_factory_provider().begin() as session:
            return performance_payload(session, now=clock(), mandate_id=mandate_id)

    @router.get("/promotion")
    async def promotion() -> TradingPromotionPayload:
        with session_factory_provider().begin() as session:
            return promotion_payload(session)

    @router.get("/events")
    async def events(
        after_sequence: int = Query(default=0, ge=0),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> TradingEventListPayload:
        with session_factory_provider().begin() as session:
            records = TradingEventRepository(session).list_after(
                after_sequence=after_sequence,
                limit=limit,
            )
        cursor = records[-1].sequence if records else after_sequence
        return TradingEventListPayload(
            events=tuple(_trading_event_payload(record) for record in records),
            next_cursor=str(cursor),
        )

    @router.get("/system")
    async def system() -> TradingSystemPayload:
        with session_factory_provider().begin() as session:
            return trading_system_payload(session, now=clock())

    @router.post("/emergency-stop")
    async def emergency_stop(request: EmergencyStopRequest) -> TradingStatusPayload:
        action = "emergency_stop"
        request_hash = sha256_json({"expected_version": request.expected_version})
        with session_factory_provider().begin() as session:
            receipts = BrowserActionRepository(session)
            existing = receipts.get(action=action, idempotency_key=request.idempotency_key)
            if existing is not None:
                if existing.request_hash != request_hash:
                    raise HTTPException(
                        status_code=409,
                        detail="idempotency key was already used with a different request",
                    )
                return TradingStatusPayload.model_validate(existing.response_payload)
            try:
                TradingRuntimeRepository(session).emergency_stop(
                    expected_version=request.expected_version
                )
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            response = trading_status_payload(session, now=clock())
            response_payload = cast(dict[str, object], response.model_dump(mode="json"))
            TradingEventRepository(session).append(
                topic="runtime.emergency_stopped",
                resource_type="trading_runtime",
                resource_id="1",
                resource_version=response.version,
                payload=response_payload,
            )
            receipts.append(
                action=action,
                idempotency_key=request.idempotency_key,
                request_hash=request_hash,
                resource_version=response.version,
                status_code=200,
                response_payload=response_payload,
            )
            return response

    return router


def universe_payload(session: Session, *, limit: int) -> UniversePayload:
    # A scan in flight has no funnel yet; show the latest finished one while it runs.
    scan = session.execute(
        select(UniverseScanRow)
        .order_by((UniverseScanRow.status == "running").asc(), UniverseScanRow.started_at.desc())
        .limit(1)
    ).scalar_one_or_none()
    if scan is None:
        return UniversePayload(
            scan_id=None,
            status=None,
            started_at=None,
            completed_at=None,
            page_count=0,
            included_count=0,
            excluded_count=0,
            decisions=(),
        )
    rows = session.execute(
        select(UniverseDecisionRow, ContractVersionRow)
        .join(
            ContractVersionRow,
            ContractVersionRow.id == UniverseDecisionRow.contract_version_id,
        )
        .where(UniverseDecisionRow.scan_id == scan.id)
        .order_by(UniverseDecisionRow.included.desc(), UniverseDecisionRow.score_bps.desc())
        .limit(limit)
    ).all()
    included_count = session.scalar(
        select(func.count())
        .select_from(UniverseDecisionRow)
        .where(UniverseDecisionRow.scan_id == scan.id, UniverseDecisionRow.included.is_(True))
    )
    excluded_count = session.scalar(
        select(func.count())
        .select_from(UniverseDecisionRow)
        .where(UniverseDecisionRow.scan_id == scan.id, UniverseDecisionRow.included.is_(False))
    )
    funnel = _universe_funnel(scan.funnel)
    return UniversePayload(
        scan_id=scan.id,
        status=scan.status,
        started_at=scan.started_at,
        completed_at=scan.completed_at,
        page_count=scan.page_count,
        included_count=funnel.eligible if funnel is not None else int(included_count or 0),
        excluded_count=(
            funnel.observed - funnel.eligible if funnel is not None else int(excluded_count or 0)
        ),
        funnel=funnel,
        decisions=tuple(
            UniverseDecisionPayload(
                id=decision.id,
                ticker=contract.ticker,
                event_ticker=contract.event_ticker,
                category=contract.category,
                close_time=contract.close_time,
                included=decision.included,
                reason_code=decision.reason_code,
                reason_detail=decision.reason_detail,
                score=_basis_points_to_percent(decision.score_bps),
                decided_at=decision.decided_at,
                contract_hash=contract.content_hash,
            )
            for decision, contract in rows
        ),
    )


def _universe_funnel(raw: dict[str, object] | None) -> UniverseFunnelPayload | None:
    if raw is None:
        return None
    markets = _count_map(raw.get("markets"))
    selected = raw.get("selected")
    sample = raw.get("sample")
    return UniverseFunnelPayload(
        observed=_count(raw.get("observed"), default=sum(markets.values())),
        eligible=_count(raw.get("eligible")),
        scheduled=len(selected) if isinstance(selected, list) else 0,
        already_scheduled=_count(raw.get("already_scheduled")),
        budget_exhausted=raw.get("budget_exhausted") is True,
        market_reasons=markets,
        event_counts=_count_map(raw.get("events")),
        sample=tuple(
            UniverseSamplePayload(
                ticker=str(entry["ticker"]),
                event_ticker=_optional_text(entry.get("event_ticker")),
                category=_optional_text(entry.get("category")),
                included=entry.get("included") is True,
                scheduled=entry.get("scheduled") is True,
                reason_code=str(entry.get("reason_code")),
                reason_detail=_optional_text(entry.get("reason_detail")),
                score=_basis_points_to_percent(
                    score if isinstance(score := entry.get("score_bps"), int) else None
                ),
                horizon_time=_optional_text(entry.get("horizon_time")),
            )
            for entry in (sample if isinstance(sample, list) else [])
            if isinstance(entry, dict) and isinstance(entry.get("ticker"), str)
        ),
    )


def _count_map(value: object) -> dict[str, int]:
    if not isinstance(value, dict):
        return {}
    return {str(key): count for key, count in value.items() if _is_count(count)}


def _count(value: object, *, default: int = 0) -> int:
    return value if isinstance(value, int) and _is_count(value) else default


def _is_count(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def portfolio_payload(
    session: Session,
    *,
    now: datetime,
    mandate_id: str | None = None,
) -> PortfolioPayload:
    """Open, nonzero positions of the reported mandate; settled lots live in performance."""
    mandate = _reported_mandate(session, now=now, mandate_id=mandate_id)
    if mandate is None:
        return PortfolioPayload(positions=())
    rows = session.execute(
        select(PositionRow, ContractVersionRow)
        .join(ContractVersionRow, ContractVersionRow.id == PositionRow.contract_version_id)
        .where(PositionRow.mandate_id == mandate.id, PositionRow.quantity_units > 0)
        .order_by(PositionRow.strategy, ContractVersionRow.close_time, ContractVersionRow.ticker)
    ).all()
    latest = latest_valuations(session, [position.id for position, _contract in rows])
    return PortfolioPayload(
        positions=tuple(
            _position_payload(
                position, contract, latest.get(position.id), position_mark(session, position)
            )
            for position, contract in rows
        )
    )


def _reported_mandate(
    session: Session, *, now: datetime, mandate_id: str | None
) -> MandateSummary | None:
    mandate = mandate_for_reporting(session, now=now, mandate_id=mandate_id)
    if mandate is None and mandate_id is not None:
        raise HTTPException(status_code=404, detail=f"unknown campaign mandate {mandate_id!r}")
    return mandate


def order_list_payload(session: Session, *, limit: int) -> OrderListPayload:
    intents = tuple(
        session.execute(
            select(OrderIntentRow).order_by(OrderIntentRow.created_at.desc()).limit(limit)
        ).scalars()
    )
    order_ids = [intent.id for intent in intents]
    events = (
        tuple(
            session.execute(
                select(OrderEventRow)
                .where(OrderEventRow.order_intent_id.in_(order_ids))
                .order_by(OrderEventRow.order_intent_id, OrderEventRow.sequence.desc())
            ).scalars()
        )
        if order_ids
        else ()
    )
    fills = (
        tuple(
            session.execute(
                select(FillRow)
                .where(FillRow.order_intent_id.in_(order_ids))
                .order_by(FillRow.filled_at, FillRow.id)
            ).scalars()
        )
        if order_ids
        else ()
    )
    latest_events: dict[str, OrderEventRow] = {}
    fills_by_order: dict[str, list[FillRow]] = {}
    for event in events:
        latest_events.setdefault(event.order_intent_id, event)
    for fill in fills:
        fills_by_order.setdefault(fill.order_intent_id, []).append(fill)
    return OrderListPayload(
        orders=tuple(
            _order_payload(intent, latest_events.get(intent.id), fills_by_order.get(intent.id, []))
            for intent in intents
        )
    )


def performance_payload(
    session: Session,
    *,
    now: datetime,
    mandate_id: str | None = None,
) -> TradingPerformancePayload:
    mandate = _reported_mandate(session, now=now, mandate_id=mandate_id)
    if mandate is None:
        return TradingPerformancePayload(campaign_id=None, generated_at=now, strategies=())
    return TradingPerformancePayload(
        campaign_id=mandate.id,
        campaign_active=mandate.active_at(now),
        mandate_expires_at=mandate.expires_at,
        mandate_ended_at=mandate.ended_at,
        generated_at=now,
        strategies=tuple(_strategy_performance(pnl) for pnl in mandate_pnl(session, mandate)),
    )


def promotion_payload(session: Session) -> TradingPromotionPayload:
    cohorts = session.scalars(
        select(TradingCohortRow).order_by(
            TradingCohortRow.campaign_started_at,
            TradingCohortRow.strategy,
        )
    ).all()
    payloads: list[TradingPromotionCohortPayload] = []
    for cohort in cohorts:
        snapshot = session.scalars(
            select(CampaignEvaluationSnapshotRow)
            .where(CampaignEvaluationSnapshotRow.cohort_id == cohort.id)
            .order_by(CampaignEvaluationSnapshotRow.data_through.desc())
            .limit(1)
        ).first()
        report = session.scalars(
            select(PromotionReportRow)
            .where(PromotionReportRow.cohort_id == cohort.id)
            .order_by(PromotionReportRow.evaluated_at.desc())
            .limit(1)
        ).first()
        certificate = session.scalars(
            select(PromotionCertificateRow)
            .where(PromotionCertificateRow.cohort_id == cohort.id)
            .order_by(PromotionCertificateRow.issued_at.desc())
            .limit(1)
        ).first()
        if cohort.strategy not in {"blind", "price_aware"}:
            raise ValueError("stored trading cohort has an invalid strategy")
        payloads.append(
            TradingPromotionCohortPayload(
                cohort_hash=cohort.cohort_hash,
                strategy=cast(Literal["blind", "price_aware"], cohort.strategy),
                campaign_started_at=cohort.campaign_started_at,
                latest_snapshot=(
                    TradingEvaluationSnapshot.model_validate(snapshot.payload)
                    if snapshot is not None
                    else None
                ),
                latest_report=(
                    PromotionReport.model_validate(report.payload) if report is not None else None
                ),
                certificate=(
                    PromotionCertificate.model_validate(certificate.payload)
                    if certificate is not None
                    else None
                ),
            )
        )
    return TradingPromotionPayload(cohorts=tuple(payloads))


def trading_system_payload(session: Session, *, now: datetime) -> TradingSystemPayload:
    runtime = TradingRuntimeRepository(session).get_or_create()
    runtime_row = session.get(TradingRuntimeStateRow, 1)
    if runtime_row is None:
        raise RuntimeError("trading runtime state is unavailable")
    mandate = mandate_for_reporting(session, now=now)
    job_query = select(ForecastJobRow.status, func.count()).group_by(ForecastJobRow.status)
    if mandate is not None:
        job_query = job_query.where(ForecastJobRow.mandate_id == mandate.id)
    job_counts = {str(status): int(count) for status, count in session.execute(job_query).all()}
    supervisor = session.get(CampaignSupervisorStateRow, 1)
    strategies = mandate_pnl(session, mandate) if mandate is not None else ()
    reconciliation_rows = session.execute(
        select(ReconciliationRunRow).order_by(
            ReconciliationRunRow.broker,
            ReconciliationRunRow.started_at.desc(),
        )
    ).scalars()
    latest_reconciliations: dict[str, ReconciliationRunRow] = {}
    for reconciliation in reconciliation_rows:
        latest_reconciliations.setdefault(reconciliation.broker, reconciliation)
    alerts = tuple(
        session.execute(
            select(TradingAlertRow)
            .where(TradingAlertRow.status != "resolved")
            .order_by(TradingAlertRow.created_at.desc())
            .limit(100)
        ).scalars()
    )
    return TradingSystemPayload(
        runtime_version=runtime.version,
        runtime_updated_at=runtime_row.updated_at,
        campaign_id=mandate.id if mandate is not None else None,
        mandate_hash=mandate.mandate_hash if mandate is not None else None,
        mandate_starts_at=mandate.starts_at if mandate is not None else None,
        mandate_expires_at=mandate.expires_at if mandate is not None else None,
        mandate_active=mandate is not None and mandate.active_at(now),
        mandate_ended_at=mandate.ended_at if mandate is not None else None,
        mandate_pin=_mandate_pin_payload(supervisor, mandate, now=now),
        supervisor_last_tick_at=supervisor.last_tick_at if supervisor is not None else None,
        equity_marks=tuple(
            EquityMarkPayload(
                strategy=item.strategy,
                marked_at=mark.marked_at,
                equity=microdollars_to_decimal_string(mark.equity_microdollars),
                peak_equity=microdollars_to_decimal_string(mark.peak_equity_microdollars),
                drawdown_bps=mark.drawdown_bps,
                fallback_marked_positions=mark.fallback_marked_positions,
            )
            for item in strategies
            if (mark := item.equity_mark) is not None
        ),
        latest_scan_at=_latest_completed_scan_at(session),
        latest_contract_at=session.scalar(select(func.max(ContractVersionRow.observed_at))),
        latest_valuation_at=session.scalar(select(func.max(ValuationRow.valued_at))),
        forecast_jobs=job_counts,
        reconciliations=tuple(
            ReconciliationPayload(
                broker=row.broker,
                status=row.status,
                started_at=row.started_at,
                completed_at=row.completed_at,
                checked_through=row.checked_through,
            )
            for row in latest_reconciliations.values()
        ),
        alerts=tuple(
            TradingAlertPayload(
                id=alert.id,
                code=alert.code,
                severity=alert.severity,
                status=alert.status,
                created_at=alert.created_at,
                detail=alert.detail,
                related_type=alert.related_type,
                related_id=alert.related_id,
                version=alert.version,
            )
            for alert in alerts
        ),
    )


def _strategy_performance(pnl: StrategyPnl) -> StrategyPerformancePayload:
    bankroll = pnl.bankroll_microdollars
    provider = pnl.provider
    return StrategyPerformancePayload(
        mandate_id=pnl.mandate_id,
        strategy=pnl.strategy,
        starting_bankroll=microdollars_to_decimal_string(bankroll),
        cash=microdollars_to_decimal_string(pnl.cash_microdollars),
        reserved_cash=microdollars_to_decimal_string(pnl.reserved_microdollars),
        open_exposure=microdollars_to_decimal_string(pnl.open_exposure_microdollars),
        equity=microdollars_to_decimal_string(pnl.equity_microdollars),
        gross_realized_pnl=microdollars_to_decimal_string(pnl.gross_realized_microdollars),
        realized_pnl=microdollars_to_decimal_string(pnl.realized_microdollars),
        unrealized_pnl=microdollars_to_decimal_string(pnl.unrealized_microdollars),
        fees=microdollars_to_decimal_string(pnl.fees_microdollars),
        provider_cost_finalized=microdollars_to_decimal_string(provider.gross_microdollars),
        provider_cost_credit=microdollars_to_decimal_string(provider.credit_microdollars),
        provider_cost_net=microdollars_to_decimal_string(provider.net_microdollars),
        provider_cost_outstanding=microdollars_to_decimal_string(provider.outstanding_microdollars),
        provider_cost_status="provisional" if provider.provisional else "finalized",
        provider_cost_overrun=microdollars_to_decimal_string(provider.overrun_microdollars),
        provider_overrun_jobs=provider.overrun_jobs,
        trading_pnl=microdollars_to_decimal_string(pnl.trading_pnl_microdollars),
        all_in_pnl=microdollars_to_decimal_string(pnl.all_in_pnl_microdollars),
        conservative_all_in_pnl=microdollars_to_decimal_string(
            pnl.conservative_all_in_pnl_microdollars
        ),
        trading_roi=_ratio_percent(pnl.trading_pnl_microdollars, bankroll),
        all_in_roi=_ratio_percent(pnl.all_in_pnl_microdollars, bankroll),
        conservative_all_in_roi=_ratio_percent(pnl.conservative_all_in_pnl_microdollars, bankroll),
        uses_llm=pnl.uses_llm,
        own_cost_all_in_pnl=microdollars_to_decimal_string(pnl.own_cost_all_in_pnl_microdollars),
        own_cost_all_in_roi=_ratio_percent(pnl.own_cost_all_in_pnl_microdollars, bankroll),
        valuation_complete=pnl.valuation_complete,
        reconciliation_status=(
            "complete" if pnl.valuation_complete and pnl.reconciles else "partial"
        ),
        terminal=pnl.terminal,
        open_positions=pnl.open_positions,
        settled_positions=pnl.settled_positions,
        drawdown_bps=pnl.drawdown_bps,
        peak_equity=microdollars_to_decimal_string(pnl.peak_equity_microdollars),
        equity_marked_at=mark.marked_at if (mark := pnl.equity_mark) is not None else None,
        fallback_marked_positions=pnl.fallback_marked_positions,
        risk_halted=pnl.risk_halted,
        risk_halted_at=pnl.risk_halt.halted_at if pnl.risk_halt is not None else None,
        risk_violations=tuple(
            RiskViolationCountPayload(
                code=code, label=RISK_VIOLATION_LABELS.get(code, code), count=count
            )
            for code, count in pnl.risk_violations
        ),
        by_research_quality=tuple(
            ResearchQualityPerformancePayload(
                research_quality=item.research_quality,
                open_positions=item.open_positions,
                settled_positions=item.settled_positions,
                realized_pnl=microdollars_to_decimal_string(item.realized_microdollars),
                unrealized_pnl=microdollars_to_decimal_string(item.unrealized_microdollars),
                fees=microdollars_to_decimal_string(item.fees_microdollars),
            )
            for item in pnl.by_quality
        ),
    )


def _mandate_pin_payload(
    state: CampaignSupervisorStateRow | None,
    mandate: MandateSummary | None,
    *,
    now: datetime,
) -> MandatePinPayload | None:
    if mandate is None:
        return None
    if state is None or state.mandate_id != mandate.id:
        return MandatePinPayload(status="unchecked", blocking=False, checked_at=None, detail=None)
    status = cast(Literal["unchecked", "match", "mismatch", "error"], state.pin_status)
    return MandatePinPayload(
        status=status,
        # Readiness reports any non-match as blocked; the banner must agree.
        blocking=status in {"mismatch", "error"} and mandate.active_at(now),
        checked_at=state.pin_checked_at,
        detail=state.pin_detail,
    )


def _position_payload(
    position: PositionRow,
    contract: ContractVersionRow,
    valuation: ValuationRow | None,
    mark: PositionMark,
) -> PositionPayload:
    return PositionPayload(
        id=position.id,
        portfolio_id=position.portfolio_id,
        mandate_id=position.mandate_id,
        strategy=position.strategy,
        ticker=contract.ticker,
        event_ticker=contract.event_ticker,
        category=contract.category,
        side=position.side,
        quantity=quantity_to_decimal_string(position.quantity_units),
        cost=microdollars_to_decimal_string(position.cost_microdollars),
        fees=microdollars_to_decimal_string(position.fees_microdollars),
        # The risk engine's mark, so the row, equity and drawdown agree.
        market_value=microdollars_to_decimal_string(mark.value_microdollars),
        unrealized_pnl=microdollars_to_decimal_string(
            mark.value_microdollars - position.cost_microdollars - position.fees_microdollars
        ),
        mark_source=mark.source.value,
        executable_exit_price=(
            price_to_decimal_string(valuation.executable_exit_price_units)
            if valuation is not None and valuation.executable_exit_price_units is not None
            else None
        ),
        valued_at=valuation.valued_at if valuation is not None else None,
        version=position.version,
    )


def _order_payload(
    intent: OrderIntentRow,
    latest_event: OrderEventRow | None,
    fills: list[FillRow],
) -> OrderPayload:
    return OrderPayload(
        id=intent.id,
        client_order_id=intent.client_order_id,
        mandate_id=intent.mandate_id,
        strategy=intent.strategy,
        ticker=intent.ticker,
        side=intent.side,
        quantity=quantity_to_decimal_string(intent.quantity_units),
        limit_price=price_to_decimal_string(intent.limit_price_units),
        broker=intent.broker,
        created_at=intent.created_at,
        latest_state=latest_event.kind if latest_event is not None else "intent_persisted",
        latest_state_at=latest_event.occurred_at if latest_event is not None else intent.created_at,
        fills=tuple(
            FillPayload(
                id=fill.id,
                quantity=quantity_to_decimal_string(fill.quantity_units),
                price=price_to_decimal_string(fill.price_units),
                principal=microdollars_to_decimal_string(fill.principal_microdollars),
                fee=microdollars_to_decimal_string(fill.fee_microdollars),
                filled_at=fill.filled_at,
            )
            for fill in fills
        ),
    )


def _basis_points_to_percent(value: int | None) -> str | None:
    if value is None:
        return None
    whole, fraction = divmod(value, 100)
    return f"{whole}.{fraction:02d}%"


def _trading_event_payload(record: TradingEventRecord) -> TradingEventPayload:
    return TradingEventPayload(
        sequence=record.sequence,
        topic=record.topic,
        resource_type=record.resource_type,
        resource_id=record.resource_id,
        resource_version=record.resource_version,
        payload=cast(dict[str, JsonValue], record.payload),
        created_at=record.created_at,
        event_hash=record.event_hash,
    )


def trading_status_payload(session: Session, *, now: datetime) -> TradingStatusPayload:
    """Capital summed across every strategy of the reported mandate."""
    runtime = TradingRuntimeRepository(session).get_or_create()
    mandate = mandate_for_reporting(session, now=now)
    strategies = mandate_pnl(session, mandate) if mandate is not None else ()
    active = mandate is not None and mandate.active_at(now)
    # A failing scanner still stamps completed_at; only a completed scan is a fresh feed.
    feed_at = _latest_completed_scan_at(session)
    feed_age = max(0, int((now - feed_at).total_seconds())) if feed_at is not None else None
    open_alerts = session.scalar(
        select(func.count()).select_from(TradingAlertRow).where(TradingAlertRow.status == "open")
    )
    equity = sum(item.equity_microdollars for item in strategies)
    halted = tuple(item.strategy for item in strategies if item.risk_halted)
    return TradingStatusPayload(
        version=runtime.version,
        forecast_mode=runtime.modes.forecast_mode.value,
        trading_mode=runtime.modes.trading_mode.value.upper(),
        account_environment=runtime.modes.account_environment.value,
        campaign_id=mandate.id if mandate is not None else None,
        campaign_active=active,
        strategy=", ".join(mandate.strategies) if mandate is not None else None,
        feed_observed_at=feed_at,
        feed_age_seconds=str(feed_age) if feed_age is not None else None,
        feed_stale=active and (feed_age is None or feed_age > FEED_STALE_AFTER_SECONDS),
        cash=(
            microdollars_to_decimal_string(sum(item.cash_microdollars for item in strategies))
            if strategies
            else None
        ),
        reserved_cash=microdollars_to_decimal_string(
            sum(item.reserved_microdollars for item in strategies)
        ),
        open_exposure=microdollars_to_decimal_string(
            sum(item.open_exposure_microdollars for item in strategies)
        ),
        equity=microdollars_to_decimal_string(equity) if strategies else None,
        # The worst strategy governs: each portfolio halts on its own drawdown.
        drawdown_bps=(str(max(item.drawdown_bps for item in strategies)) if strategies else None),
        risk_halted=runtime.risk_halted or bool(halted),
        halted_strategies=halted,
        emergency_stopped=runtime.emergency_stopped,
        open_alerts=int(open_alerts or 0),
    )


def _latest_completed_scan_at(session: Session) -> datetime | None:
    return session.scalar(
        select(func.max(UniverseScanRow.completed_at)).where(UniverseScanRow.status == "completed")
    )


def _ratio_percent(numerator: int, denominator: int) -> str:

    if denominator <= 0:
        raise ValueError("ROI denominator must be positive")
    scaled_numerator = abs(numerator) * 100_000_000
    quotient, remainder = divmod(scaled_numerator, denominator)
    if remainder * 2 >= denominator:
        quotient += 1
    signed = -quotient if numerator < 0 else quotient
    return f"{microdollars_to_decimal_string(signed)}%"
