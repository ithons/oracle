from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError
from sqlalchemy import create_engine, insert, inspect, select
from sqlalchemy.exc import DatabaseError, IntegrityError
from sqlalchemy.orm import Session

from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.migrations import (
    MIGRATIONS,
    trading_integrity_sqlite_trigger_definitions,
    trading_promotion_sqlite_trigger_definitions,
)
from oracle.persistence.models import LedgerPostingRow, LedgerTransactionRow, TradingAlertRow
from oracle.persistence.session import create_schema
from oracle.persistence.trading_repositories import (
    TradingLedgerRepository,
    TradingRuntimeRepository,
)
from oracle.trading.accounting import opening_balance_transaction
from oracle.trading.schemas import (
    AccountEnvironment,
    Fill,
    ForecastMode,
    LedgerAccount,
    LedgerPosting,
    LedgerTransaction,
    OperatingModes,
    TradingMode,
    hash_model,
)
from oracle.trading.types import (
    microdollars_to_decimal_string,
    parse_microdollars,
    parse_price_units,
    parse_quantity_units,
    price_to_decimal_string,
    principal_microdollars,
    quantity_to_decimal_string,
)

_OCCURRED_AT = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)


def test_opening_bankroll_is_balanced_and_rebuildable() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    transaction = opening_balance_transaction(
        portfolio_id="portfolio-blind",
        mandate_id="mandate-1",
        bankroll_microdollars=1_000_000_000,
        occurred_at=_OCCURRED_AT,
    )
    with Session(engine) as session, session.begin():
        repository = TradingLedgerRepository(session)
        repository.append(transaction)
        projection = repository.rebuild("portfolio-blind")

    assert projection.conserved
    assert projection.balances_microdollars[LedgerAccount.CASH] == 1_000_000_000
    assert projection.balances_microdollars[LedgerAccount.CAPITAL] == -1_000_000_000


def test_fixed_point_conversions_are_exact_and_reject_excess_precision() -> None:
    assert principal_microdollars(3_425, 125) == 428_125
    assert price_to_decimal_string(3_425) == "0.3425"
    assert quantity_to_decimal_string(125) == "1.25"
    assert microdollars_to_decimal_string(-428_125) == "-0.428125"
    assert parse_price_units("0.3425") == 3_425
    assert parse_quantity_units("1.25") == 125
    assert parse_microdollars("-0.428125") == -428_125

    with pytest.raises(ValueError, match="at most 4"):
        parse_price_units("0.34251")
    with pytest.raises(ValueError, match="exponent"):
        parse_microdollars("1e-6")
    with pytest.raises(ValueError, match="trimmed"):
        parse_quantity_units(" 1.00")


def test_operating_modes_do_not_inherit_account_authority() -> None:
    assert (
        OperatingModes(
            forecast_mode=ForecastMode.PROVIDER_BACKED,
            trading_mode=TradingMode.PAPER,
            account_environment=AccountEnvironment.NONE,
        ).trading_mode
        is TradingMode.PAPER
    )

    with pytest.raises(ValidationError, match="incompatible"):
        OperatingModes(
            forecast_mode=ForecastMode.PROVIDER_BACKED,
            trading_mode=TradingMode.LIVE,
            account_environment=AccountEnvironment.KALSHI_DEMO,
        )


def test_runtime_modes_are_versioned_and_emergency_stop_survives_restart() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        repository = TradingRuntimeRepository(session)
        initial = repository.get_or_create()
        paper = repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.PAPER,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=initial.version,
        )
        stopped = repository.emergency_stop(expected_version=paper.version)

        assert stopped.emergency_stopped
        assert stopped.risk_halted
        assert stopped.modes.trading_mode is TradingMode.DISABLED

    with Session(engine) as session:
        restarted = TradingRuntimeRepository(session).get_or_create()
        assert restarted == stopped
        with pytest.raises(ValueError, match="emergency stop"):
            TradingRuntimeRepository(session).set_modes(
                OperatingModes(
                    forecast_mode=ForecastMode.PROVIDER_BACKED,
                    trading_mode=TradingMode.PAPER,
                    account_environment=AccountEnvironment.NONE,
                ),
                expected_version=restarted.version,
            )

    with Session(engine) as session, pytest.raises(ValueError, match="promotion mandate"):
        TradingRuntimeRepository(session).set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.LIVE,
                account_environment=AccountEnvironment.KALSHI_PRODUCTION,
            ),
            expected_version=stopped.version,
        )


def test_risk_halt_and_alert_survive_restart() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        repository = TradingRuntimeRepository(session)
        initial = repository.get_or_create()
        halted = repository.latch_risk_halt(
            expected_version=initial.version,
            alert_id="alert-drawdown",
            code="drawdown_halt",
            detail="portfolio drawdown reached its mandate cap",
            related_type="portfolio",
            related_id="blind-portfolio",
        )
        assert halted.risk_halted

    with Session(engine) as session:
        assert TradingRuntimeRepository(session).get_or_create().risk_halted
        alert = session.get(TradingAlertRow, "alert-drawdown")
        assert alert is not None
        assert alert.status == "open"
        assert alert.severity == "critical"


def test_fill_principal_must_match_exact_fixed_point_product() -> None:
    fill = Fill(
        id="fill-1",
        order_intent_id="order-1",
        order_event_sequence=2,
        quantity_units=125,
        price_units=3_425,
        principal_microdollars=428_125,
        fee_microdollars=1_250,
        filled_at=_OCCURRED_AT,
    )
    assert fill.principal_microdollars == 428_125

    with pytest.raises(ValidationError, match="exact price times quantity"):
        fill.model_copy(update={"principal_microdollars": 428_126}).model_validate(
            {**fill.model_dump(), "principal_microdollars": 428_126}
        )


def test_ledger_repository_appends_and_rebuilds_exact_balances() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    transaction = _transaction("ledger-1", sequence=1, previous_hash=None)

    with Session(engine) as session, session.begin():
        repository = TradingLedgerRepository(session)
        repository.append(transaction)
        projection = repository.rebuild("blind-portfolio")
        repository.append(transaction)

        assert projection.as_of_sequence == 1
        assert projection.as_of_transaction_hash == transaction.transaction_hash
        assert projection.balances_microdollars[LedgerAccount.CASH] == -428_125
        assert projection.balances_microdollars[LedgerAccount.POSITION_COST] == 428_125
        assert projection.conserved

    with engine.connect() as connection:
        assert connection.scalar(select(LedgerTransactionRow.id)) == "ledger-1"
        assert connection.scalar(select(LedgerPostingRow.transaction_id)) == "ledger-1"


def test_database_rejects_unbalanced_or_mutated_ledger() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)

    with (
        pytest.raises((DatabaseError, IntegrityError)),
        Session(engine) as session,
        session.begin(),
    ):
        session.execute(
            insert(LedgerPostingRow),
            [
                _posting_row("bad-ledger", 0, "cash", -100),
                _posting_row("bad-ledger", 1, "position_cost", 99),
            ],
        )
        session.execute(
            insert(LedgerTransactionRow),
            {
                "id": "bad-ledger",
                "portfolio_id": "blind-portfolio",
                "sequence": 1,
                "occurred_at": _OCCURRED_AT,
                "previous_hash": None,
                "transaction_hash": "a" * 64,
            },
        )

    with engine.connect() as connection:
        assert connection.scalar(select(LedgerTransactionRow.id)) is None
        assert connection.scalar(select(LedgerPostingRow.transaction_id)) is None

    with Session(engine) as session, session.begin():
        TradingLedgerRepository(session).append(
            _transaction("sealed-ledger", sequence=1, previous_hash=None)
        )
    with engine.begin() as connection, pytest.raises(DatabaseError, match="append-only"):
        connection.exec_driver_sql(
            "UPDATE ledger_postings SET amount_microdollars = 1 "
            "WHERE transaction_id = 'sealed-ledger' AND posting_index = 0"
        )


def test_custody_audit_includes_trading_tables_and_ledger_conservation(tmp_path: Path) -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with Session(engine) as session, session.begin():
        TradingLedgerRepository(session).append(
            _transaction("audited-ledger", sequence=1, previous_hash=None)
        )

    audit = audit_store(
        engine,
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )

    assert audit.ok
    assert audit.schema_version == MIGRATIONS[-1].version
    assert "ledger.conservation" in audit.integrity_checks
    assert {count.table for count in audit.table_counts} >= {
        "campaign_mandates",
        "ledger_transactions",
        "ledger_postings",
        "positions",
    }


def test_schema_seventeen_upgrades_a_version_sixteen_store_idempotently() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    trading_tables = (
        "campaign_mandates",
        "trading_runtime_state",
        "contract_versions",
        "universe_decisions",
        "alpha_signals",
        "allocation_plans",
        "risk_decisions",
        "order_intents",
        "order_events",
        "fills",
        "ledger_postings",
        "ledger_transactions",
        "positions",
        "valuations",
        "settlement_versions",
        "reconciliation_runs",
        "trading_alerts",
        "universe_scans",
        "universe_observations",
        "provider_budget_reservations",
        "provider_budget_finalizations",
        "forecast_jobs",
        "browser_action_receipts",
        "trading_events",
        "trading_cohorts",
        "campaign_evaluation_snapshots",
        "promotion_reports",
        "promotion_certificates",
        "provider_rate_cards",
    )
    with engine.begin() as connection:
        connection.exec_driver_sql("PRAGMA foreign_keys=OFF")
        for definition in trading_integrity_sqlite_trigger_definitions():
            connection.exec_driver_sql(f"DROP TRIGGER {definition.name}")
        for table_name in reversed(trading_tables):
            connection.exec_driver_sql(f"DROP TABLE {table_name}")
        connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 17")
        connection.exec_driver_sql("PRAGMA foreign_keys=ON")

    create_schema(engine)
    create_schema(engine)

    with engine.connect() as connection:
        version = connection.exec_driver_sql(
            "SELECT MAX(version) FROM schema_migrations"
        ).scalar_one()
        tables = set(inspect(connection).get_table_names())
        triggers = {
            name
            for (name,) in connection.exec_driver_sql(
                "SELECT name FROM sqlite_master WHERE type = 'trigger'"
            )
        }
    assert version == MIGRATIONS[-1].version
    assert set(trading_tables) <= tables
    assert {definition.name for definition in trading_integrity_sqlite_trigger_definitions()} <= (
        triggers
    )
    assert {definition.name for definition in trading_promotion_sqlite_trigger_definitions()} <= (
        triggers
    )


def _transaction(
    transaction_id: str,
    *,
    sequence: int,
    previous_hash: str | None,
) -> LedgerTransaction:
    postings = (
        LedgerPosting(
            account=LedgerAccount.CASH,
            amount_microdollars=-428_125,
            reference_type="fill",
            reference_id="fill-1",
        ),
        LedgerPosting(
            account=LedgerAccount.POSITION_COST,
            amount_microdollars=428_125,
            reference_type="fill",
            reference_id="fill-1",
        ),
    )
    draft = LedgerTransaction.model_construct(
        id=transaction_id,
        portfolio_id="blind-portfolio",
        sequence=sequence,
        occurred_at=_OCCURRED_AT,
        postings=postings,
        previous_hash=previous_hash,
        transaction_hash="0" * 64,
    )
    return LedgerTransaction.model_validate(
        {**draft.model_dump(), "transaction_hash": hash_model(draft, "transaction_hash")}
    )


def _posting_row(
    transaction_id: str,
    index: int,
    account: str,
    amount: int,
) -> dict[str, object]:
    return {
        "transaction_id": transaction_id,
        "posting_index": index,
        "account": account,
        "amount_microdollars": amount,
        "reference_type": "test",
        "reference_id": "test",
    }
