from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.api.app import create_app
from oracle.api.security import BrowserSecurity
from oracle.config import DatabaseSettings, Settings, load_settings
from oracle.core.hashing import sha256_json
from oracle.persistence.campaign_repositories import (
    _ENVELOPE_FIELDS,
    CampaignMandateRepository,
    ProviderBudgetEnvelope,
)
from oracle.persistence.models import (
    AllocationPlanRow,
    ContractVersionRow,
    FillRow,
    ForecastJobRow,
    OrderEventRow,
    OrderIntentRow,
    PortfolioEquityMarkRow,
    ProviderBudgetFinalizationRow,
    ProviderBudgetReservationRow,
    RiskDecisionRow,
    UniverseDecisionRow,
    UniverseScanRow,
    ValuationRow,
)
from oracle.persistence.portfolio_repositories import PortfolioRepository, SettlementRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import (
    PortfolioRiskHaltRepository,
    TradingLedgerRepository,
)
from oracle.services.campaign_decisions import _portfolio_id
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.trading.accounting import (
    fill_transaction,
    opening_balance_transaction,
    release_transaction,
    reservation_transaction,
    settlement_transaction,
)
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import (
    CampaignMandate,
    Fill,
    OutcomeSide,
    Position,
    SettlementResult,
    SettlementVersion,
    StrategyId,
    hash_model,
)
from tests.test_campaign_universe import _mandate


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


_NOW = datetime(2026, 7, 31, 12, tzinfo=UTC)
_BANKROLL = 1_000_000_000
_BLIND = "blind_aggregate"
_AWARE = "price_aware_aggregate"


def _seed_mandate() -> CampaignMandate:
    draft = _mandate(max_daily_forecasts=2, max_forecasts=2).model_copy(
        update={
            "id": "mandate-1",
            "created_at": _NOW - timedelta(hours=1),
            "starts_at": _NOW - timedelta(hours=1),
            "expires_at": _NOW + timedelta(days=1),
        }
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


_SEED_MANDATE = _seed_mandate()


def test_trading_reads_expose_exact_universe_portfolio_and_order_records() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    # Reads must not depend on the wall clock: the mandate stays reportable after expiry.
    with _client(factory, clock=lambda: _NOW + timedelta(days=30)) as client:
        markets = client.get("/api/v1/trading/markets")
        portfolio = client.get("/api/v1/trading/portfolio")
        orders = client.get("/api/v1/trading/orders")
        performance = client.get("/api/v1/trading/performance")
        status = client.get("/api/v1/trading/status")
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
    positions = portfolio.json()["positions"]
    assert [position["ticker"] for position in positions] == ["KX-TEST"]
    assert positions[0]["quantity"] == "0.50"
    assert positions[0]["cost"] == "0.250000"
    assert positions[0]["market_value"] == "0.224000"
    assert positions[0]["executable_exit_price"] == "0.4500"
    order = next(item for item in orders.json()["orders"] if item["id"] == "order-1")
    assert order["latest_state"] == "partially_filled"
    assert order["fills"][0]["principal"] == "0.250000"
    assert order["fills"][0]["fee"] == "0.001250"

    report = performance.json()
    assert report["campaign_id"] == "mandate-1"
    assert report["campaign_active"] is False
    blind, aware = report["strategies"]
    assert blind["strategy"] == _BLIND
    assert blind["starting_bankroll"] == "1000.000000"
    assert blind["cash"] == "1000.144550"
    assert blind["reserved_cash"] == "0.000000"
    assert blind["equity"] == "1000.368550"
    assert blind["trading_pnl"] == "0.368550"
    assert blind["unrealized_pnl"] == "-0.027250"
    assert blind["realized_pnl"] == "0.395800"
    assert blind["fees"] == "0.005450"
    assert blind["provider_cost_finalized"] == "0.400000"
    assert blind["provider_cost_credit"] == "0.200000"
    assert blind["provider_cost_net"] == "0.200000"
    assert blind["provider_cost_status"] == "finalized"
    assert blind["all_in_pnl"] == "0.168550"
    assert blind["conservative_all_in_pnl"] == "-0.031450"
    assert blind["valuation_complete"] is True
    assert blind["reconciliation_status"] == "complete"
    assert blind["open_positions"] == 1
    assert blind["settled_positions"] == 1
    assert blind["by_research_quality"][0]["research_quality"] == "pass"
    assert blind["risk_violations"] == [
        {"code": "fees_exceed_edge", "label": "Fees exceed edge", "count": 2}
    ]
    assert blind["fallback_marked_positions"] == 0
    assert aware["cash"] == "1000.000000"
    assert aware["equity"] == "1000.000000"

    assert status.json()["campaign_id"] == "mandate-1"
    assert status.json()["strategy"] == f"{_BLIND}, {_AWARE}"
    assert status.json()["cash"] == "2000.144550"
    assert status.json()["equity"] == "2000.368550"
    assert status.json()["drawdown_bps"] == "0"
    assert status.json()["feed_stale"] is False
    assert system.status_code == 200
    assert system.json()["campaign_id"] == "mandate-1"
    assert system.json()["mandate_hash"] == _SEED_MANDATE.mandate_hash
    assert system.json()["mandate_active"] is False
    assert system.json()["mandate_pin"]["status"] == "unchecked"
    assert system.json()["latest_scan_at"] == "2026-07-31T12:00:00Z"
    assert system.json()["latest_valuation_at"] == "2026-07-31T12:00:00Z"
    assert system.json()["reconciliations"] == []
    assert system.json()["alerts"] == []
    assert promotion.status_code == 404


def test_settled_lots_are_realized_and_leave_the_open_portfolio() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    with _client(factory, clock=lambda: _NOW) as client:
        performance = client.get("/api/v1/trading/performance").json()
        status = client.get("/api/v1/trading/status").json()

    blind = performance["strategies"][0]
    # The settled lot: 1 contract bought at 0.60 plus a 0.0042 fee paid out at 1.00.
    assert blind["gross_realized_pnl"] == "0.400000"
    assert blind["realized_pnl"] == "0.395800"
    assert blind["settled_positions"] == 1
    assert performance["campaign_active"] is True
    assert status["campaign_active"] is True
    assert status["feed_stale"] is False


def test_drawdown_follows_the_equity_high_water_mark() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    with factory.begin() as session:
        session.add(
            PortfolioEquityMarkRow(
                id="equity-mark-1",
                portfolio_id=campaign_portfolio_id("mandate-1", _BLIND),
                sequence=1,
                marked_at=_NOW,
                equity_microdollars=959_500_000,
                peak_equity_microdollars=1_010_000_000,
                drawdown_bps=500,
                fallback_marked_positions=1,
            )
        )
    with _client(factory) as client:
        blind = client.get("/api/v1/trading/performance").json()["strategies"][0]
        status = client.get("/api/v1/trading/status").json()
        system = client.get("/api/v1/trading/system").json()
    with factory() as session:
        summary = mandate_for_reporting(session, now=_NOW)
        assert summary is not None
        settled_only = replace(mandate_pnl(session, summary)[0], open_positions=0)

    # Drawdown is current equity, valued by the risk engine's rule, against the
    # recorded high-water mark, so a stale mark's equity and fallback count never leak.
    expected = 9_631_450 * 10_000 // 1_010_000_000
    assert blind["drawdown_bps"] == expected
    assert blind["peak_equity"] == "1010.000000"
    assert blind["fallback_marked_positions"] == 0
    assert status["drawdown_bps"] == str(expected)
    assert settled_only.drawdown_bps == expected
    # The system page reads the same live drawdown, and names the stored mark's age.
    (mark,) = system["equity_marks"]
    assert mark["current_drawdown_bps"] == expected
    assert mark["current_equity"] == blind["equity"]
    assert mark["current_peak_equity"] == "1010.000000"
    assert mark["drawdown_bps"] == 500
    assert mark["marked_at"] == "2026-07-31T12:00:00Z"


def test_a_failing_scanner_reads_as_a_stale_feed() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    later = _NOW + timedelta(hours=2)
    with factory.begin() as session:
        session.add(
            UniverseScanRow(
                id="scan-failed",
                mandate_id="mandate-1",
                started_at=later - timedelta(minutes=1),
                completed_at=later,
                min_close_time=later + timedelta(hours=2),
                max_close_time=later + timedelta(days=7),
                page_count=0,
                status="failed",
                error_code="market_listing_failed",
            )
        )
    with _client(factory, clock=lambda: later) as client:
        status = client.get("/api/v1/trading/status").json()
        system = client.get("/api/v1/trading/system").json()

    assert status["feed_observed_at"] == "2026-07-31T12:00:00Z"
    assert status["feed_stale"] is True
    assert system["latest_scan_at"] == "2026-07-31T12:00:00Z"


def test_an_unknown_mandate_is_not_found_and_halts_are_per_strategy() -> None:
    factory = _factory()
    _seed_trading_reads(factory)
    with factory.begin() as session:
        PortfolioRiskHaltRepository(session).halt(
            portfolio_id=campaign_portfolio_id("mandate-1", _BLIND),
            mandate_id="mandate-1",
            strategy=_BLIND,
            halted_at=_NOW,
            risk_decision_id=None,
            detail="test halt",
        )
    with _client(factory) as client:
        missing_portfolio = client.get("/api/v1/trading/portfolio?mandate_id=nope")
        missing_performance = client.get("/api/v1/trading/performance?mandate_id=nope")
        performance = client.get("/api/v1/trading/performance?mandate_id=mandate-1").json()
        status = client.get("/api/v1/trading/status").json()

    assert missing_portfolio.status_code == 404
    assert missing_performance.status_code == 404
    halted = {item["strategy"]: item["risk_halted"] for item in performance["strategies"]}
    assert halted == {_BLIND: True, _AWARE: False}
    assert status["halted_strategies"] == [_BLIND]
    assert status["risk_halted"] is True
    assert status["emergency_stopped"] is False


def test_campaign_portfolio_id_matches_the_decision_ledger() -> None:
    assert campaign_portfolio_id("m", StrategyId.BLIND_AGGREGATE.value) == _portfolio_id(
        "m", StrategyId.BLIND_AGGREGATE
    )


def _factory() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def _client(
    factory: sessionmaker[Session],
    *,
    clock: Callable[[], datetime] | None = None,
) -> TestClient:
    return TestClient(
        create_app(
            factory,
            settings=_settings(),
            security=BrowserSecurity(
                allowed_hosts=("testserver",),
                csrf_token="trading-csrf",
            ),
            clock=clock or (lambda: _NOW),
        ),
        base_url="http://testserver",
    )


def _seed_trading_reads(factory: sessionmaker[Session]) -> None:
    now = _NOW
    portfolio = campaign_portfolio_id("mandate-1", _BLIND)
    with factory.begin() as session:
        CampaignMandateRepository(session).save(_SEED_MANDATE)
        for contract_id, ticker, event in (
            ("contract-1", "KX-TEST", "KX-EVENT"),
            ("contract-2", "KX-DONE", "KX-DONE-EVENT"),
        ):
            session.add(
                ContractVersionRow(
                    id=contract_id,
                    ticker=ticker,
                    event_ticker=event,
                    category="Economy",
                    close_time=now + timedelta(days=1),
                    observed_at=now,
                    content_hash="c" * 64 if contract_id == "contract-1" else "d" * 64,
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
        for decision_id, contract_id, score in (
            ("decision-1", "contract-1", 8_125),
            ("decision-2", "contract-2", 7_000),
        ):
            session.add(
                UniverseDecisionRow(
                    id=decision_id,
                    scan_id="scan-1",
                    contract_version_id=contract_id,
                    included=True,
                    reason_code="selected",
                    reason_detail=None,
                    score_bps=score,
                    decided_at=now,
                )
            )
        session.flush()
        ledger = TradingLedgerRepository(session)
        ledger.append(
            opening_balance_transaction(
                portfolio_id=portfolio,
                mandate_id="mandate-1",
                bankroll_microdollars=_BANKROLL,
                occurred_at=now - timedelta(hours=1),
            )
        )
        _seed_order(
            session,
            order_id="order-1",
            contract_id="contract-1",
            ticker="KX-TEST",
            fill=(50, 5_000, 1_250),
            reservation=80_000_000,
        )
        _seed_order(
            session,
            order_id="order-2",
            contract_id="contract-2",
            ticker="KX-DONE",
            fill=(100, 6_000, 4_200),
            reservation=700_000,
        )
        for job_id, contract_id, decision_id in (
            ("job-1", "contract-1", "decision-1"),
            ("job-2", "contract-2", "decision-2"),
        ):
            _seed_finalized_job(session, job_id, contract_id, decision_id)
        open_position = _rebuild(session, "contract-1")
        session.add(
            ValuationRow(
                id="valuation-1",
                position_id=open_position.id,
                valued_at=now,
                executable_exit_price_units=4_500,
                exit_fee_microdollars=1_000,
                market_value_microdollars=224_000,
                unrealized_pnl_microdollars=-27_250,
                source_snapshot_hash="v" * 64,
            )
        )
        settled_position = _rebuild(session, "contract-2")
        settlement = SettlementVersion(
            id="settlement-2",
            contract_version_id="contract-2",
            version=1,
            result=SettlementResult.YES,
            payout_price_units=10_000,
            settled_at=now,
            observed_at=now,
            supersedes_id=None,
            source_hash="5" * 64,
        )
        SettlementRepository(session).save(settlement)
        session.flush()
        projection = ledger.rebuild(portfolio)
        transaction = settlement_transaction(
            portfolio_id=portfolio,
            position=settled_position,
            settlement=settlement,
            sequence=projection.as_of_sequence + 1,
            previous_hash=projection.as_of_transaction_hash,
        )
        assert transaction is not None
        ledger.append(transaction)
        _rebuild(session, "contract-2")


def _seed_order(
    session: Session,
    *,
    order_id: str,
    contract_id: str,
    ticker: str,
    fill: tuple[int, int, int],
    reservation: int,
) -> None:
    now = _NOW
    portfolio = campaign_portfolio_id("mandate-1", _BLIND)
    quantity, price, fee = fill
    session.add(
        AllocationPlanRow(
            id=f"plan-{order_id}",
            mandate_id="mandate-1",
            strategy=_BLIND,
            created_at=now,
            expected_profit_microdollars=5_000_000,
            conservative_profit_microdollars=2_000_000,
            reserved_microdollars=reservation,
            plan_hash=sha256_json(["plan", order_id]),
            payload={},
        )
    )
    session.flush()
    session.add(
        RiskDecisionRow(
            id=f"risk-{order_id}",
            allocation_plan_id=f"plan-{order_id}",
            disposition="approved",
            approved_quantity_units=200,
            approved_reservation_microdollars=reservation,
            risk_state_version=1,
            decided_at=now,
            decision_hash=sha256_json(["risk", order_id]),
            payload={"violations": [{"code": "fees_exceed_edge", "detail": "test"}]},
        )
    )
    session.flush()
    session.add(
        OrderIntentRow(
            id=order_id,
            client_order_id=f"client-{order_id}",
            mandate_id="mandate-1",
            strategy=_BLIND,
            allocation_plan_id=f"plan-{order_id}",
            risk_decision_id=f"risk-{order_id}",
            contract_version_id=contract_id,
            ticker=ticker,
            side="yes",
            quantity_units=200,
            limit_price_units=6_000,
            broker="paper",
            created_at=now,
            mandate_hash=_SEED_MANDATE.mandate_hash,
            intent_hash=sha256_json(["intent", order_id]),
        )
    )
    session.flush()
    session.add(
        OrderEventRow(
            order_intent_id=order_id,
            sequence=1,
            kind="partially_filled",
            occurred_at=now,
            broker_order_id=None,
            quantity_units=quantity,
            price_units=price,
            detail=None,
            previous_hash=None,
            event_hash=sha256_json(["event", order_id]),
        )
    )
    session.flush()
    record = Fill(
        id=f"fill-{order_id}",
        order_intent_id=order_id,
        order_event_sequence=1,
        broker_fill_id=None,
        quantity_units=quantity,
        price_units=price,
        principal_microdollars=quantity * price,
        fee_microdollars=fee,
        filled_at=now,
    )
    session.add(
        FillRow(
            id=record.id,
            order_intent_id=order_id,
            order_event_sequence=1,
            broker_fill_id=None,
            quantity_units=quantity,
            price_units=price,
            principal_microdollars=record.principal_microdollars,
            fee_microdollars=fee,
            filled_at=now,
        )
    )
    session.flush()
    ledger = TradingLedgerRepository(session)
    projection = ledger.rebuild(portfolio)
    ledger.append(
        reservation_transaction(
            portfolio_id=portfolio,
            order_intent_id=order_id,
            amount_microdollars=reservation,
            sequence=projection.as_of_sequence + 1,
            occurred_at=now,
            previous_hash=projection.as_of_transaction_hash,
        )
    )
    projection = ledger.rebuild(portfolio)
    ledger.append(
        fill_transaction(
            portfolio_id=portfolio,
            fill=record,
            sequence=projection.as_of_sequence + 1,
            previous_hash=projection.as_of_transaction_hash,
        )
    )
    projection = ledger.rebuild(portfolio)
    release = release_transaction(
        portfolio_id=portfolio,
        order_intent_id=order_id,
        amount_microdollars=reservation - record.principal_microdollars - fee,
        sequence=projection.as_of_sequence + 1,
        occurred_at=now,
        previous_hash=projection.as_of_transaction_hash,
    )
    assert release is not None
    ledger.append(release)


def _seed_finalized_job(session: Session, job_id: str, contract_id: str, decision_id: str) -> None:
    envelope = ProviderBudgetEnvelope(1, 26, 78, 4, 6, 14, 100, 20, 500_000)
    session.add(
        ProviderBudgetReservationRow(
            id=f"reservation-{job_id}",
            mandate_id="mandate-1",
            mandate_hash=_SEED_MANDATE.mandate_hash,
            job_id=job_id,
            budget_date=_NOW.date().isoformat(),
            reserved_at=_NOW,
            **dict(zip(_ENVELOPE_FIELDS, envelope.as_tuple(), strict=True)),
            reservation_hash=sha256_json(["reservation", job_id]),
        )
    )
    session.flush()
    session.add(
        ForecastJobRow(
            id=job_id,
            mandate_id="mandate-1",
            scan_id="scan-1",
            universe_decision_id=decision_id,
            contract_version_id=contract_id,
            provider_reservation_id=f"reservation-{job_id}",
            scheduled_at=_NOW,
            rank=1,
            status="completed",
            attempts=1,
            research_quality="pass",
        )
    )
    consumed = ProviderBudgetEnvelope(1, 20, 20, 2, 3, 7, 50, 10, 200_000)
    session.add(
        ProviderBudgetFinalizationRow(
            reservation_id=f"reservation-{job_id}",
            finalized_at=_NOW,
            **dict(zip(_ENVELOPE_FIELDS, consumed.as_tuple(), strict=True)),
            finalization_hash=sha256_json(["final", job_id]),
            credit_microdollars=100_000,
        )
    )
    session.flush()


def _rebuild(session: Session, contract_id: str) -> Position:
    return PortfolioRepository(session).rebuild_position(
        portfolio_id=campaign_portfolio_id("mandate-1", _BLIND),
        mandate_id="mandate-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id=contract_id,
        side=OutcomeSide.YES,
    )


def _settings() -> Settings:
    return load_settings().model_copy(
        update={"database": DatabaseSettings(url="sqlite+pysqlite:///:memory:")}
    )
