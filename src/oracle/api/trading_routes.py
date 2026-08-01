from __future__ import annotations

from collections.abc import Callable

from fastapi import APIRouter, HTTPException
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.api.trading_schemas import EmergencyStopRequest, TradingStatusPayload
from oracle.core.time import utc_now
from oracle.persistence.models import (
    CampaignMandateRow,
    PositionRow,
    TradingAlertRow,
    UniverseScanRow,
)
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.trading.types import microdollars_to_decimal_string


def create_trading_router(
    session_factory_provider: Callable[[], sessionmaker[Session]],
) -> APIRouter:
    router = APIRouter(prefix="/api/v1/trading", tags=["trading"])

    @router.get("/status")
    async def status() -> TradingStatusPayload:
        with session_factory_provider().begin() as session:
            return trading_status_payload(session)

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
