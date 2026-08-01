from __future__ import annotations

from collections.abc import Callable
from typing import Literal, cast

from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.api.trading_schemas import (
    EmergencyStopRequest,
    FillPayload,
    OrderListPayload,
    OrderPayload,
    PortfolioPayload,
    PositionPayload,
    ReconciliationPayload,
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
    UniversePayload,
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
    CampaignMandateRow,
    ContractVersionRow,
    FillRow,
    ForecastJobRow,
    OrderEventRow,
    OrderIntentRow,
    PositionRow,
    PromotionCertificateRow,
    PromotionReportRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
    ReconciliationRunRow,
    SettlementVersionRow,
    TradingAlertRow,
    TradingCohortRow,
    TradingRuntimeStateRow,
    UniverseDecisionRow,
    UniverseScanRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.trading.types import (
    microdollars_to_decimal_string,
    price_to_decimal_string,
    quantity_to_decimal_string,
)


def create_trading_router(
    session_factory_provider: Callable[[], sessionmaker[Session]],
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/trading", tags=["trading"])

    @router.get("/status")
    async def status() -> TradingStatusPayload:
        with session_factory_provider().begin() as session:
            return trading_status_payload(session)

    @router.get("/markets")
    async def markets(limit: int = Query(default=100, ge=1, le=500)) -> UniversePayload:
        with session_factory_provider().begin() as session:
            return universe_payload(session, limit=limit)

    @router.get("/portfolio")
    async def portfolio() -> PortfolioPayload:
        with session_factory_provider().begin() as session:
            return portfolio_payload(session)

    @router.get("/orders")
    async def orders(limit: int = Query(default=100, ge=1, le=500)) -> OrderListPayload:
        with session_factory_provider().begin() as session:
            return order_list_payload(session, limit=limit)

    @router.get("/performance")
    async def performance() -> TradingPerformancePayload:
        with session_factory_provider().begin() as session:
            return performance_payload(session)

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
            return trading_system_payload(session)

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
            response = trading_status_payload(session)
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
    scan = session.execute(
        select(UniverseScanRow).order_by(UniverseScanRow.started_at.desc()).limit(1)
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
    return UniversePayload(
        scan_id=scan.id,
        status=scan.status,
        started_at=scan.started_at,
        completed_at=scan.completed_at,
        page_count=scan.page_count,
        included_count=int(included_count or 0),
        excluded_count=int(excluded_count or 0),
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


def portfolio_payload(session: Session) -> PortfolioPayload:
    rows = session.execute(
        select(PositionRow, ContractVersionRow)
        .join(ContractVersionRow, ContractVersionRow.id == PositionRow.contract_version_id)
        .order_by(PositionRow.strategy, ContractVersionRow.close_time, ContractVersionRow.ticker)
    ).all()
    position_ids = [position.id for position, _contract in rows]
    valuations = (
        session.execute(
            select(ValuationRow)
            .where(ValuationRow.position_id.in_(position_ids))
            .order_by(ValuationRow.position_id, ValuationRow.valued_at.desc())
        ).scalars()
        if position_ids
        else ()
    )
    latest_valuations: dict[str, ValuationRow] = {}
    for valuation in valuations:
        latest_valuations.setdefault(valuation.position_id, valuation)
    return PortfolioPayload(
        positions=tuple(
            _position_payload(position, contract, latest_valuations.get(position.id))
            for position, contract in rows
        )
    )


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


def performance_payload(session: Session) -> TradingPerformancePayload:
    mandate = _active_mandate(session)
    if mandate is None:
        return TradingPerformancePayload(campaign_id=None, generated_at=utc_now(), strategies=())
    provider_cost = int(
        session.scalar(
            select(func.coalesce(func.sum(ProviderBudgetFinalizationRow.cost_microdollars), 0))
            .join(
                ProviderBudgetReservationRow,
                ProviderBudgetReservationRow.id == ProviderBudgetFinalizationRow.reservation_id,
            )
            .where(ProviderBudgetReservationRow.mandate_id == mandate.id)
        )
        or 0
    )
    outstanding_provider_cost = int(
        session.scalar(
            select(func.coalesce(func.sum(ProviderBudgetReservationRow.cost_microdollars), 0))
            .outerjoin(
                ProviderBudgetFinalizationRow,
                ProviderBudgetFinalizationRow.reservation_id == ProviderBudgetReservationRow.id,
            )
            .where(
                ProviderBudgetReservationRow.mandate_id == mandate.id,
                ProviderBudgetFinalizationRow.reservation_id.is_(None),
            )
        )
        or 0
    )
    return TradingPerformancePayload(
        campaign_id=mandate.id,
        generated_at=utc_now(),
        strategies=tuple(
            _strategy_performance(
                session,
                mandate,
                strategy,
                provider_cost,
                outstanding_provider_cost,
            )
            for strategy in _strategies(mandate)
        ),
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


def trading_system_payload(session: Session) -> TradingSystemPayload:
    runtime = TradingRuntimeRepository(session).get_or_create()
    runtime_row = session.get(TradingRuntimeStateRow, 1)
    if runtime_row is None:
        raise RuntimeError("trading runtime state is unavailable")
    mandate = _active_mandate(session)
    job_counts = {
        str(status): int(count)
        for status, count in session.execute(
            select(ForecastJobRow.status, func.count()).group_by(ForecastJobRow.status)
        ).all()
    }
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
        latest_scan_at=session.scalar(select(func.max(UniverseScanRow.completed_at))),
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


def _strategy_performance(
    session: Session,
    mandate: CampaignMandateRow,
    strategy: str,
    provider_cost: int,
    outstanding_provider_cost: int,
) -> StrategyPerformancePayload:
    portfolio_id = f"{mandate.id}:{strategy}"
    balances = TradingLedgerRepository(session).rebuild(portfolio_id).balances_microdollars
    by_name = {account.value: value for account, value in balances.items()}
    cash = mandate.bankroll_microdollars + by_name.get("cash", 0)
    reserved = by_name.get("reserved_cash", 0)
    fees = by_name.get("fees", 0)
    gross_realized = -by_name.get("settlement", 0) - by_name.get("pnl_correction", 0)
    settled_contracts = select(SettlementVersionRow.contract_version_id).distinct()
    settled_fees = int(
        session.scalar(
            select(func.coalesce(func.sum(FillRow.fee_microdollars), 0))
            .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
            .where(
                OrderIntentRow.mandate_id == mandate.id,
                OrderIntentRow.strategy == strategy,
                OrderIntentRow.contract_version_id.in_(settled_contracts),
            )
        )
        or 0
    )
    realized = gross_realized - settled_fees
    positions = tuple(
        session.execute(
            select(PositionRow).where(
                PositionRow.mandate_id == mandate.id,
                PositionRow.strategy == strategy,
                PositionRow.quantity_units > 0,
            )
        ).scalars()
    )
    latest = _latest_valuations(session, [position.id for position in positions])
    valuation_complete = all(
        position.id in latest and latest[position.id].executable_exit_price_units is not None
        for position in positions
    )
    market_value = sum(
        latest[position.id].market_value_microdollars
        for position in positions
        if position.id in latest and latest[position.id].executable_exit_price_units is not None
    )
    exposure = sum(
        position.cost_microdollars + position.fees_microdollars for position in positions
    )
    unrealized = sum(
        latest[position.id].unrealized_pnl_microdollars
        for position in positions
        if position.id in latest
    )
    settled = int(
        session.scalar(
            select(func.count(func.distinct(PositionRow.id)))
            .select_from(PositionRow)
            .join(
                SettlementVersionRow,
                SettlementVersionRow.contract_version_id == PositionRow.contract_version_id,
            )
            .where(
                PositionRow.mandate_id == mandate.id,
                PositionRow.strategy == strategy,
            )
        )
        or 0
    )
    equity = cash + reserved + market_value
    trading_pnl = equity - mandate.bankroll_microdollars
    all_in_pnl = trading_pnl - provider_cost
    conservative_all_in_pnl = all_in_pnl - outstanding_provider_cost
    reconciliation_status = (
        "complete" if valuation_complete and trading_pnl == realized + unrealized else "partial"
    )
    terminal = not positions and reserved == 0 and outstanding_provider_cost == 0
    return StrategyPerformancePayload(
        mandate_id=mandate.id,
        strategy=strategy,
        starting_bankroll=microdollars_to_decimal_string(mandate.bankroll_microdollars),
        cash=microdollars_to_decimal_string(cash),
        reserved_cash=microdollars_to_decimal_string(reserved),
        open_exposure=microdollars_to_decimal_string(exposure),
        equity=microdollars_to_decimal_string(equity),
        gross_realized_pnl=microdollars_to_decimal_string(gross_realized),
        realized_pnl=microdollars_to_decimal_string(realized),
        unrealized_pnl=microdollars_to_decimal_string(unrealized),
        fees=microdollars_to_decimal_string(fees),
        provider_cost_finalized=microdollars_to_decimal_string(provider_cost),
        provider_cost_outstanding=microdollars_to_decimal_string(outstanding_provider_cost),
        provider_cost_status="finalized" if outstanding_provider_cost == 0 else "provisional",
        trading_pnl=microdollars_to_decimal_string(trading_pnl),
        all_in_pnl=microdollars_to_decimal_string(all_in_pnl),
        conservative_all_in_pnl=microdollars_to_decimal_string(conservative_all_in_pnl),
        trading_roi=_ratio_percent(trading_pnl, mandate.bankroll_microdollars),
        all_in_roi=_ratio_percent(all_in_pnl, mandate.bankroll_microdollars),
        conservative_all_in_roi=_ratio_percent(
            conservative_all_in_pnl, mandate.bankroll_microdollars
        ),
        valuation_complete=valuation_complete,
        reconciliation_status=reconciliation_status,
        terminal=terminal,
        open_positions=len(positions),
        settled_positions=settled,
    )


def _position_payload(
    position: PositionRow,
    contract: ContractVersionRow,
    valuation: ValuationRow | None,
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
        market_value=(
            microdollars_to_decimal_string(valuation.market_value_microdollars)
            if valuation is not None
            else None
        ),
        unrealized_pnl=(
            microdollars_to_decimal_string(valuation.unrealized_pnl_microdollars)
            if valuation is not None
            else None
        ),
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


def trading_status_payload(session: Session) -> TradingStatusPayload:
    now = utc_now()
    runtime = TradingRuntimeRepository(session).get_or_create()
    mandate = _active_mandate(session)
    strategy = _first_strategy(mandate)
    portfolio_id = None
    if mandate is not None and strategy is not None:
        portfolio_id = (
            session.scalar(
                select(PositionRow.portfolio_id)
                .where(
                    PositionRow.mandate_id == mandate.id,
                    PositionRow.strategy == strategy,
                )
                .limit(1)
            )
            or f"{mandate.id}:{strategy}"
        )
    ledger = (
        TradingLedgerRepository(session).rebuild(portfolio_id) if portfolio_id is not None else None
    )
    balances = ledger.balances_microdollars if ledger is not None else {}
    reserved = next(
        (value for account, value in balances.items() if account.value == "reserved_cash"),
        0,
    )
    positions = (
        tuple(
            session.execute(
                select(PositionRow).where(
                    PositionRow.mandate_id == mandate.id,
                    PositionRow.strategy == strategy,
                    PositionRow.quantity_units > 0,
                )
            ).scalars()
        )
        if mandate is not None and strategy is not None
        else ()
    )
    exposure = sum(
        position.cost_microdollars + position.fees_microdollars for position in positions
    )
    latest = _latest_valuations(session, [position.id for position in positions])
    market_value = sum(
        latest[position.id].market_value_microdollars
        for position in positions
        if position.id in latest and latest[position.id].executable_exit_price_units is not None
    )
    cash_delta = next(
        (value for account, value in balances.items() if account.value == "cash"),
        0,
    )
    cash = mandate.bankroll_microdollars + cash_delta if mandate is not None else None
    feed_at = session.scalar(select(func.max(UniverseScanRow.completed_at)))
    feed_age = max(0, int((now - feed_at).total_seconds())) if feed_at is not None else None
    open_alerts = session.scalar(
        select(func.count()).select_from(TradingAlertRow).where(TradingAlertRow.status == "open")
    )
    return TradingStatusPayload(
        version=runtime.version,
        forecast_mode=runtime.modes.forecast_mode.value,
        trading_mode=runtime.modes.trading_mode.value.upper(),
        account_environment=runtime.modes.account_environment.value,
        campaign_id=mandate.id if mandate is not None else None,
        strategy=strategy,
        feed_observed_at=feed_at,
        feed_age_seconds=str(feed_age) if feed_age is not None else None,
        cash=microdollars_to_decimal_string(cash) if cash is not None else None,
        reserved_cash=microdollars_to_decimal_string(reserved),
        open_exposure=microdollars_to_decimal_string(exposure),
        equity=(
            microdollars_to_decimal_string(cash + reserved + market_value)
            if cash is not None
            else None
        ),
        drawdown_bps=None,
        risk_halted=runtime.risk_halted,
        emergency_stopped=runtime.emergency_stopped,
        open_alerts=int(open_alerts or 0),
    )


def _first_strategy(mandate: CampaignMandateRow | None) -> str | None:
    if mandate is None:
        return None
    strategies = mandate.payload.get("strategies")
    if not isinstance(strategies, list) or not strategies:
        return None
    first = strategies[0]
    return first if isinstance(first, str) else None


def _strategies(mandate: CampaignMandateRow) -> tuple[str, ...]:
    raw = mandate.payload.get("strategies")
    if not isinstance(raw, list):
        return ()
    return tuple(value for value in raw if isinstance(value, str))


def _active_mandate(session: Session) -> CampaignMandateRow | None:
    now = utc_now()
    mandates = tuple(
        session.execute(
            select(CampaignMandateRow).where(
                CampaignMandateRow.starts_at <= now,
                CampaignMandateRow.expires_at > now,
            )
        ).scalars()
    )
    if len(mandates) > 1:
        raise ValueError("multiple campaign mandates are active")
    return mandates[0] if mandates else None


def _latest_valuations(session: Session, position_ids: list[str]) -> dict[str, ValuationRow]:
    if not position_ids:
        return {}
    rows = session.execute(
        select(ValuationRow)
        .where(ValuationRow.position_id.in_(position_ids))
        .order_by(ValuationRow.position_id, ValuationRow.valued_at.desc(), ValuationRow.id.desc())
    ).scalars()
    latest: dict[str, ValuationRow] = {}
    for valuation in rows:
        latest.setdefault(valuation.position_id, valuation)
    return latest


def _ratio_percent(numerator: int, denominator: int) -> str:
    if denominator <= 0:
        raise ValueError("ROI denominator must be positive")
    scaled_numerator = abs(numerator) * 100_000_000
    quotient, remainder = divmod(scaled_numerator, denominator)
    if remainder * 2 >= denominator:
        quotient += 1
    signed = -quotient if numerator < 0 else quotient
    return f"{microdollars_to_decimal_string(signed)}%"
