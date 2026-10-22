from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from sqlalchemy import create_engine, select, update
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.market.kalshi_client import KalshiClientError, parse_kalshi_market
from oracle.persistence.models import (
    CampaignMandateRow,
    ContractVersionRow,
    PositionRow,
    SettlementVersionRow,
    TradingAlertRow,
)
from oracle.persistence.session import create_schema, create_session_factory
from oracle.services.campaign_settlement import (
    CampaignSettlementService,
    SettlementDataError,
    settlement_terms,
)
from oracle.trading.schemas import SettlementResult
from tests.support.kalshi_fixtures import recorded_market

_OBSERVED = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("fixture", "result", "payout"),
    [
        ("market_finalized_yes.json", SettlementResult.YES, 10_000),
        ("market_finalized_no.json", SettlementResult.NO, 0),
        ("market_finalized_scalar.json", SettlementResult.SCALAR, 500),
    ],
)
def test_recorded_finalized_markets_pay_out_settlement_value(
    fixture: str,
    result: SettlementResult,
    payout: int,
) -> None:
    terms = settlement_terms(parse_kalshi_market(cast(dict[str, Any], recorded_market(fixture))))

    assert terms.result is result
    assert terms.payout_price_units == payout
    assert terms.settled_at is not None


def test_settlement_rejects_inconsistent_or_missing_values() -> None:
    market = recorded_market("market_finalized_yes.json")
    with pytest.raises(SettlementDataError, match="inconsistent"):
        settlement_terms(parse_kalshi_market({**market, "settlement_value_dollars": "0.0000"}))
    with pytest.raises(SettlementDataError, match="unsupported result"):
        settlement_terms(parse_kalshi_market({**market, "result": ""}))
    scalar = recorded_market("market_finalized_scalar.json")
    with pytest.raises(SettlementDataError, match="no settlement_value_dollars"):
        settlement_terms(parse_kalshi_market({**scalar, "settlement_value_dollars": None}))


def test_settlement_hash_ignores_price_churn() -> None:
    market = recorded_market("market_finalized_yes.json")
    churned = {**market, "last_price_dollars": "0.5000", "volume_fp": "1.00"}

    first = settlement_terms(parse_kalshi_market(cast(dict[str, Any], market)))
    second = settlement_terms(parse_kalshi_market(cast(dict[str, Any], churned)))

    assert first.source_hash == second.source_hash


class _SettlementClient:
    def __init__(self, markets: dict[str, dict[str, JsonValue]]) -> None:
        self.markets = markets

    async def get_market_payload(self, ticker: str) -> dict[str, JsonValue]:
        market = self.markets.get(ticker)
        if market is None:
            raise KalshiClientError(f"missing {ticker}", status_code=404)
        return {"market": market}


async def test_poll_books_finalized_only_and_isolates_failing_contracts() -> None:
    factory = _factory()
    scalar = recorded_market("market_finalized_scalar.json")
    determined = {**recorded_market("market_finalized_no.json"), "status": "determined"}
    _seed_position(factory, "contract-scalar", str(scalar["ticker"]))
    _seed_position(factory, "contract-determined", str(determined["ticker"]))
    _seed_position(factory, "contract-missing", "KXGONE-1")
    client = _SettlementClient(
        {str(scalar["ticker"]): scalar, str(determined["ticker"]): determined}
    )
    service = CampaignSettlementService(
        session_factory=factory,
        market_client=client,
        clock=lambda: _OBSERVED,
    )

    assert await service.poll() == 1
    assert await service.poll() == 0

    with factory() as session:
        settlement = session.scalars(select(SettlementVersionRow)).one()
        assert settlement.contract_version_id == "contract-scalar"
        assert settlement.result == "scalar"
        assert settlement.payout_price_units == 500
        alerts = session.scalars(select(TradingAlertRow)).all()
        assert [alert.code for alert in alerts] == ["settlement_poll_failed"]
        assert alerts[0].related_id == "contract-missing"
        positions = {row.contract_version_id: row.quantity_units for row in session.scalars(
            select(PositionRow)
        )}
        assert positions["contract-scalar"] == 0
        assert positions["contract-determined"] == 100


async def test_poll_records_an_amendment_without_raising() -> None:
    factory = _factory()
    market = recorded_market("market_finalized_yes.json")
    ticker = str(market["ticker"])
    _seed_position(factory, "contract-yes", ticker)
    client = _SettlementClient({ticker: market})
    service = CampaignSettlementService(
        session_factory=factory,
        market_client=client,
        clock=lambda: _OBSERVED,
    )
    assert await service.poll() == 1
    with factory.begin() as session:
        row = session.get(PositionRow, _position_id("contract-yes"))
        assert row is not None
        # Simulate a position that is still open when Kalshi amends the result.
        session.execute(
            update(PositionRow)
            .where(PositionRow.id == row.id)
            .values(quantity_units=100)
        )
    client.markets[ticker] = {**market, "result": "no", "settlement_value_dollars": "0.0000"}

    assert await service.poll() == 0

    with factory() as session:
        assert session.scalars(select(SettlementVersionRow)).one().result == "yes"
        alert = session.scalars(select(TradingAlertRow)).one()
        assert alert.code == "settlement_amended"
        assert alert.severity == "critical"


def _factory() -> sessionmaker[Session]:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    factory = create_session_factory(engine)
    with factory.begin() as session:
        session.add(
            CampaignMandateRow(
                id="campaign-1",
                version=1,
                created_at=_OBSERVED - timedelta(days=2),
                starts_at=_OBSERVED - timedelta(days=2),
                expires_at=_OBSERVED + timedelta(days=2),
                bankroll_microdollars=1_000_000_000,
                mandate_hash="a" * 64,
                payload={},
            )
        )
    return factory


def _position_id(contract_id: str) -> str:
    digest = sha256_json({"portfolio": "portfolio-1", "contract": contract_id, "side": "yes"})
    return f"position_{digest[:32]}"


def _seed_position(factory: sessionmaker[Session], contract_id: str, ticker: str) -> None:
    with factory.begin() as session:
        session.add(
            ContractVersionRow(
                id=contract_id,
                ticker=ticker,
                event_ticker=f"EVENT-{ticker}",
                category="Sports",
                close_time=_OBSERVED - timedelta(hours=1),
                observed_at=_OBSERVED - timedelta(days=1),
                content_hash="c" * 64,
                supersedes_id=None,
                payload={},
            )
        )
        session.flush()
        session.add(
            PositionRow(
                id=_position_id(contract_id),
                portfolio_id="portfolio-1",
                mandate_id="campaign-1",
                strategy="blind_aggregate",
                contract_version_id=contract_id,
                side="yes",
                quantity_units=100,
                cost_microdollars=40_000,
                fees_microdollars=1_000,
                as_of_ledger_sequence=0,
                version=1,
            )
        )
