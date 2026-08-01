from __future__ import annotations

from collections.abc import Callable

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
    TradingStatusPayload,
    UniverseDecisionPayload,
    UniversePayload,
)
from oracle.core.time import utc_now
from oracle.persistence.models import (
    CampaignMandateRow,
    ContractVersionRow,
    FillRow,
    OrderEventRow,
    OrderIntentRow,
    PositionRow,
    TradingAlertRow,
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

    @router.post("/emergency-stop")
    async def emergency_stop(request: EmergencyStopRequest) -> TradingStatusPayload:
        _ = request.idempotency_key
        with session_factory_provider().begin() as session:
            try:
                TradingRuntimeRepository(session).emergency_stop(
                    expected_version=request.expected_version
                )
            except ValueError as exc:
                raise HTTPException(status_code=409, detail=str(exc)) from exc
            return trading_status_payload(session)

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
    events = tuple(
        session.execute(
            select(OrderEventRow)
            .where(OrderEventRow.order_intent_id.in_(order_ids))
            .order_by(OrderEventRow.order_intent_id, OrderEventRow.sequence.desc())
        ).scalars()
    ) if order_ids else ()
    fills = tuple(
        session.execute(
            select(FillRow)
            .where(FillRow.order_intent_id.in_(order_ids))
            .order_by(FillRow.filled_at, FillRow.id)
        ).scalars()
    ) if order_ids else ()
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


def trading_status_payload(session: Session) -> TradingStatusPayload:
    now = utc_now()
    runtime = TradingRuntimeRepository(session).get_or_create()
    mandate = session.execute(
        select(CampaignMandateRow)
        .where(
            CampaignMandateRow.starts_at <= now,
            CampaignMandateRow.expires_at > now,
        )
        .order_by(CampaignMandateRow.starts_at.desc())
        .limit(1)
    ).scalar_one_or_none()
    strategy = _first_strategy(mandate)
    portfolio_id = None
    if mandate is not None and strategy is not None:
        portfolio_id = session.scalar(
            select(PositionRow.portfolio_id)
            .where(
                PositionRow.mandate_id == mandate.id,
                PositionRow.strategy == strategy,
            )
            .limit(1)
        ) or f"{mandate.id}:{strategy}"
    ledger = (
        TradingLedgerRepository(session).rebuild(portfolio_id)
        if portfolio_id is not None
        else None
    )
    balances = ledger.balances_microdollars if ledger is not None else {}
    reserved = next(
        (value for account, value in balances.items() if account.value == "reserved_cash"),
        0,
    )
    open_exposure = (
        session.scalar(
            select(func.coalesce(func.sum(PositionRow.cost_microdollars), 0)).where(
                PositionRow.mandate_id == mandate.id,
                PositionRow.strategy == strategy,
            )
        )
        if mandate is not None and strategy is not None
        else 0
    )
    exposure = int(open_exposure or 0)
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
        equity=microdollars_to_decimal_string(cash + exposure) if cash is not None else None,
        drawdown_bps="0",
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
