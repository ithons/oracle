from __future__ import annotations

from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.persistence.models import (
    AllocationPlanRow,
    CampaignMandateRow,
    ContractVersionRow,
    FillRow,
    OrderEventRow,
    OrderIntentRow,
    PositionRow,
    RiskDecisionRow,
    UniverseDecisionRow,
    UniverseScanRow,
    ValuationRow,
)
from oracle.persistence.session import create_schema, create_session_factory


def test_trading_status_uses_exact_strings_and_emergency_stop_is_versioned() -> None:
    factory = _factory()
    with _client(factory) as client:
        initial = client.get("/api/v1/trading/status")
        stopped = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 1, "idempotency_key": "stop-request-1"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )
        replayed = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 1, "idempotency_key": "stop-request-1"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )
        conflicting_replay = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 2, "idempotency_key": "stop-request-1"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )
        stale = client.post(
            "/api/v1/trading/emergency-stop",
            json={"expected_version": 1, "idempotency_key": "stop-request-2"},
            headers={
                "Origin": "http://testserver",
                "Sec-Fetch-Site": "same-origin",
                "X-CSRF-Token": "trading-csrf",
            },
        )
        events = client.get("/api/v1/trading/events")

    assert initial.status_code == 200
    payload = initial.json()
    assert payload["trading_mode"] == "DISABLED"
    assert payload["reserved_cash"] == "0.000000"
    assert payload["open_exposure"] == "0.000000"
    assert payload["units"]["money"] == "microdollar"
    assert stopped.status_code == 200
    assert stopped.json()["version"] == 2
    assert stopped.json()["emergency_stopped"] is True
    assert stopped.json()["risk_halted"] is True
    assert replayed.status_code == 200
    assert replayed.json() == stopped.json()
    assert conflicting_replay.status_code == 409
    assert stale.status_code == 409
    assert events.status_code == 200
    assert events.json()["next_cursor"] == "1"
    assert events.json()["events"][0]["topic"] == "runtime.emergency_stopped"


def test_trading_reads_expose_exact_universe_portfolio_and_order_records() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    with _client(factory) as client:
        markets = client.get("/api/v1/trading/markets")
        portfolio = client.get("/api/v1/trading/portfolio")
        orders = client.get("/api/v1/trading/orders")
        performance = client.get("/api/v1/trading/performance")
        system = client.get("/api/v1/trading/system")
        promotion = client.get("/api/v1/trading/promotion")

    assert markets.status_code == 200
    assert markets.json()["decisions"][0] | {
        "reason_detail": None,
    } == {
        "id": "decision-1",
        "ticker": "KX-TEST",
        "event_ticker": "KX-EVENT",
        "category": "Economy",
        "close_time": "2026-08-01T12:00:00Z",
        "included": True,
        "reason_code": "selected",
        "reason_detail": None,
        "score": "81.25%",
        "decided_at": "2026-07-31T12:00:00Z",
        "contract_hash": "c" * 64,
    }
    position = portfolio.json()["positions"][0]
    assert position["quantity"] == "1.25"
    assert position["cost"] == "0.500000"
    assert position["market_value"] == "0.562500"
    assert position["executable_exit_price"] == "0.4500"
    order = orders.json()["orders"][0]
    assert order["latest_state"] == "partially_filled"
    assert order["quantity"] == "2.00"
    assert order["fills"][0]["principal"] == "0.250000"
    assert order["fills"][0]["fee"] == "0.001250"
    strategy = performance.json()["strategies"][0]
    assert strategy["starting_bankroll"] == "1000.000000"
    assert strategy["equity"] == "1000.562500"
    assert strategy["trading_roi"] == "0.056250%"
    assert strategy["provider_cost_status"] == "finalized"
    assert strategy["valuation_complete"] is True
    assert strategy["reconciliation_status"] == "partial"
    assert strategy["terminal"] is False
    assert system.status_code == 200
    assert system.json()["campaign_id"] == "mandate-1"
    assert system.json()["mandate_hash"] == "m" * 64
    assert system.json()["latest_scan_at"] == "2026-07-31T12:00:00Z"
    assert system.json()["latest_valuation_at"] == "2026-07-31T12:00:00Z"
    assert system.json()["reconciliations"] == []
    assert system.json()["alerts"] == []
    assert promotion.status_code == 200
    assert promotion.json() == {"cohorts": []}


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _client(factory: sessionmaker[Session]) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token="trading-csrf",
            ),
        ),
        base_url="http://testserver",
    )


def _seed_trading_reads(factory: sessionmaker[Session]) -> None:
    now = datetime(2026, 7, 31, 12, tzinfo=UTC)
    with factory.begin() as session:
        session.add(
            CampaignMandateRow(
                id="mandate-1",
                version=1,
                created_at=now,
                starts_at=now - timedelta(hours=1),
                expires_at=now + timedelta(days=1),
                bankroll_microdollars=1_000_000_000,
                mandate_hash="m" * 64,
                payload={"strategies": ["blind"]},
            )
        )
        session.add(
            ContractVersionRow(
                id="contract-1",
                ticker="KX-TEST",
                event_ticker="KX-EVENT",
                category="Economy",
                close_time=now + timedelta(days=1),
                observed_at=now,
                content_hash="c" * 64,
                supersedes_id=None,
                payload={},
            )
        )
        session.flush()
        session.add(
            UniverseScanRow(
                id="scan-1",
                mandate_id="mandate-1",
                started_at=now - timedelta(minutes=1),
                completed_at=now,
                min_close_time=now + timedelta(hours=2),
                max_close_time=now + timedelta(days=7),
                page_count=2,
                status="completed",
                error_code=None,
            )
        )
        session.add(
            UniverseDecisionRow(
                id="decision-1",
                scan_id="scan-1",
                contract_version_id="contract-1",
                included=True,
                reason_code="selected",
                reason_detail=None,
                score_bps=8_125,
                decided_at=now,
            )
        )
        session.flush()
        session.add(
            AllocationPlanRow(
                id="plan-1",
                mandate_id="mandate-1",
                strategy="blind",
                created_at=now,
                expected_profit_microdollars=5_000_000,
                conservative_profit_microdollars=2_000_000,
                reserved_microdollars=80_000_000,
                plan_hash="p" * 64,
                payload={},
            )
        )
        session.flush()
        session.add(
            RiskDecisionRow(
                id="risk-1",
                allocation_plan_id="plan-1",
                disposition="approved",
                approved_quantity_units=200,
                approved_reservation_microdollars=80_000_000,
                risk_state_version=1,
                decided_at=now,
                decision_hash="r" * 64,
                payload={},
            )
        )
        session.flush()
        session.add(
            OrderIntentRow(
                id="order-1",
                client_order_id="client-order-1",
                mandate_id="mandate-1",
                strategy="blind",
                allocation_plan_id="plan-1",
                risk_decision_id="risk-1",
                contract_version_id="contract-1",
                ticker="KX-TEST",
                side="yes",
                quantity_units=200,
                limit_price_units=4_000,
                broker="paper",
                created_at=now,
                mandate_hash="m" * 64,
                intent_hash="i" * 64,
            )
        )
        session.flush()
        session.add(
            OrderEventRow(
                order_intent_id="order-1",
                sequence=1,
                kind="partially_filled",
                occurred_at=now,
                broker_order_id=None,
                quantity_units=50,
                price_units=5_000,
                detail=None,
                previous_hash=None,
                event_hash="e" * 64,
            )
        )
        session.flush()
        session.add(
            FillRow(
                id="fill-1",
                order_intent_id="order-1",
                order_event_sequence=1,
                broker_fill_id=None,
                quantity_units=50,
                price_units=5_000,
                principal_microdollars=250_000,
                fee_microdollars=1_250,
                filled_at=now,
            )
        )
        session.add(
            PositionRow(
                id="position-1",
                portfolio_id="mandate-1:blind",
                mandate_id="mandate-1",
                strategy="blind",
                contract_version_id="contract-1",
                side="yes",
                quantity_units=125,
                cost_microdollars=500_000,
                fees_microdollars=1_250,
                as_of_ledger_sequence=1,
                version=1,
            )
        )
        session.flush()
        session.add(
            ValuationRow(
                id="valuation-1",
                position_id="position-1",
                valued_at=now,
                executable_exit_price_units=4_500,
                exit_fee_microdollars=1_000,
                market_value_microdollars=562_500,
                unrealized_pnl_microdollars=61_250,
                source_snapshot_hash="v" * 64,
            )
        )


def _settings() -> Settings:
    return load_settings().model_copy(
        update={"database": DatabaseSettings(url="sqlite+pysqlite:///:memory:")}
    )
