"""Recorded Kalshi books and trades drive the maker from post to report-pnl, hand-checked.

The JD Vance Fox News town hall (KXVANCEMENTION-26OCT29) started at 2026-10-30T00:00Z per
its milestone. Books were recorded at 23:38:59; the maker quotes at 23:39:00 and polls again
at 23:49:30, when the next poll would fall inside the 10-minute pre-event lead.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from oracle.api.trading_routes import performance_payload
from oracle.cli.main import render_pnl_report
from oracle.execution.paper_maker import FILL_MODEL_LABEL
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.custody import audit_store, provider_journal_integrity_adapter
from oracle.persistence.models import (
    ContractVersionRow,
    FillRow,
    MakerFillSourceRow,
    MakerQuoteRow,
    MarketTradePrintRow,
    OrderEventRow,
    OrderIntentRow,
    PositionRow,
    ValuationRow,
)
from oracle.persistence.trading_repositories import TradingLedgerRepository
from oracle.services.campaign_reporting import mandate_for_reporting, mandate_pnl
from oracle.services.campaign_settlement import CampaignSettlementService
from oracle.services.campaign_valuation import CampaignValuationService
from oracle.services.maker_reporting import maker_stats
from oracle.trading.portfolio import campaign_portfolio_id
from oracle.trading.schemas import LedgerAccount
from tests.support.maker_campaign import (
    BANKROLL,
    Clock,
    maker_mandate,
    recorded_client,
    start,
    store,
)
from tests.support.maker_service import maker_service
from tests.support.mention_fixtures import RecordedMentions, ticker

POST_AT = datetime(2026, 10, 29, 23, 39, tzinfo=UTC)
LAST_POLL_AT = datetime(2026, 10, 29, 23, 49, 30, tzinfo=UTC)
SETTLED_AT = datetime(2026, 10, 30, 2, 0, tzinfo=UTC)
PORTFOLIO = campaign_portfolio_id("maker-campaign-1", "mentions_maker")


def _lifecycle(session: Session, intent_id: str) -> list[str]:
    return [
        row.kind
        for row in session.scalars(
            select(OrderEventRow)
            .where(OrderEventRow.order_intent_id == intent_id)
            .order_by(OrderEventRow.sequence)
        )
    ]


@pytest.mark.asyncio
async def test_recorded_mention_event_from_post_to_report_pnl(tmp_path: Path) -> None:
    clock = Clock(POST_AT)
    factory = store()
    recorded = RecordedMentions(clock)
    client = recorded_client(recorded)
    start(factory, maker_mandate(POST_AT))
    service = maker_service(factory, client, clock)

    # Tick one: six markets pass the snapshot prefilter; AI and TRUM have no recorded book.
    first = await service.run_once()
    assert (first.posts, first.fills, first.candidates) == (4, 0, 4)
    with factory() as session:
        quotes = {
            row.ticker: (row.side, row.limit_price_units, row.quantity_units)
            for row in session.scalars(select(OrderIntentRow))
        }
        # YES ask = max(fair + 1c, best ask - 1 tick, best bid + 1 tick); fair = mid - 4c.
        # 2028: bid .43 ask .51 mid .47 -> max(.44, .50, .44) = .50 -> NO bid .50.
        # IRAN: bid .83 ask .84 -> max(.805 -> .81, .83, .84) = .84, joining the ask.
        # AMER: bid .19 ask .30 -> .29; CHIN: bid .18 ask .24 -> .23.
        assert quotes == {
            ticker("2028"): ("no", 5_000, 1_000),
            ticker("iran"): ("no", 1_600, 1_000),
            ticker("amer"): ("no", 7_100, 1_000),
            ticker("chin"): ("no", 7_700, 1_000),
        }
        balances = TradingLedgerRepository(session).rebuild(PORTFOLIO).balances_microdollars
        # Principal plus 1,000 units of ceiling slack and four cents of rounding headroom each.
        reserved = (5_000 + 1_600 + 7_100 + 7_700) * 1_000 + 4 * (1_000 + 40_000)
        assert balances[LedgerAccount.RESERVED_CASH] == reserved
        assert balances[LedgerAccount.CASH] == BANKROLL - reserved
        quote = session.get(MakerQuoteRow, quote_id(session, ticker("2028")))
        assert quote is not None
        assert (quote.best_yes_bid_units, quote.best_yes_ask_units, quote.yes_mid_units) == (
            4_300,
            5_100,
            4_700,
        )
        assert quote.fair_yes_units == 4_300

    # Tick two books every print strictly through each quote after 23:40:00, then cancels.
    clock.now = LAST_POLL_AT
    second = await service.run_once()
    assert (second.fills, second.cancels, second.posts) == (6, 2, 0)
    with factory() as session:
        fills = {
            name: [
                (row.quantity_units, row.price_units, row.fee_microdollars)
                for row in session.scalars(
                    select(FillRow)
                    .join(OrderIntentRow, OrderIntentRow.id == FillRow.order_intent_id)
                    .where(OrderIntentRow.ticker == name)
                    .order_by(FillRow.order_event_sequence)
                )
            ]
            for name in quotes
        }
        # 2028: the 23:40:04 YES prints at .51 (2.42 then 9.82 by trade id) are through .50.
        # AMER: the 23:40:59 print at .29 is AT the quote and fills nothing; the 23:47:23
        # prints at .30 fill 0.65 then 9.35. Fractional fills round to the cent: 0.65 x .71 =
        # $0.4615 pays $0.0085, then 9.35 x .71 = $6.6385 pays $0.0015; no maker fee.
        # IRAN: only the 23:48:52 prints at .89 and .90 (2 each) are through .84.
        # CHIN: the one print, .22, is below the .23 quote.
        assert fills == {
            ticker("2028"): [(242, 5_000, 0), (758, 5_000, 0)],
            ticker("amer"): [(65, 7_100, 8_500), (935, 7_100, 1_500)],
            ticker("iran"): [(200, 1_600, 0), (200, 1_600, 0)],
            ticker("chin"): [],
        }
        lifecycles = {name: _lifecycle(session, quote_id(session, name)) for name in quotes}
        assert lifecycles[ticker("2028")] == [
            "created",
            "submitted",
            "acknowledged",
            "partially_filled",
            "filled",
        ]
        assert lifecycles[ticker("iran")][-3:] == [
            "partially_filled",
            "partially_filled",
            "cancelled",
        ]
        assert lifecycles[ticker("chin")] == ["created", "submitted", "acknowledged", "cancelled"]
        cancel = session.scalars(
            select(OrderEventRow).where(
                OrderEventRow.order_intent_id == quote_id(session, ticker("iran")),
                OrderEventRow.kind == "cancelled",
            )
        ).one()
        assert (cancel.quantity_units, cancel.detail) == (600, "event_start_lead")
        assert session.scalar(select(MakerFillSourceRow).limit(1)) is not None
        assert len(tuple(session.scalars(select(MarketTradePrintRow)))) > 0
        balances = TradingLedgerRepository(session).rebuild(PORTFOLIO).balances_microdollars
        spent = 5_000_000 + 7_100_000 + 10_000 + 640_000
        assert balances[LedgerAccount.RESERVED_CASH] == 0
        assert balances[LedgerAccount.CASH] == BANKROLL - spent
        assert balances[LedgerAccount.POSITION_COST] == 12_740_000
        assert balances[LedgerAccount.FEES] == 10_000

    # Valuation marks each NO position to the recorded NO bids with taker exit fees.
    valuation = CampaignValuationService(session_factory=factory, market_client=client, clock=clock)
    assert await valuation.poll() == 3
    with factory() as session:
        marks = {
            contract.ticker: (
                mark.executable_exit_price_units,
                mark.exit_fee_microdollars,
                mark.market_value_microdollars,
            )
            for mark, contract in session.execute(
                select(ValuationRow, ContractVersionRow)
                .join(PositionRow, PositionRow.id == ValuationRow.position_id)
                .join(ContractVersionRow, ContractVersionRow.id == PositionRow.contract_version_id)
            )
        }
    # 2028: 10 at .49, fee .07 x 10 x .49 x .51 = $0.17493, cent rounding to $0.18.
    # AMER: 10 at .70, $0.147 rounds to $0.15. IRAN: 4 at .16, $0.037632 rounds to $0.04.
    assert marks == {
        ticker("2028"): (4_900, 180_000, 4_720_000),
        ticker("amer"): (7_000, 150_000, 6_850_000),
        ticker("iran"): (1_600, 40_000, 600_000),
    }

    # Settlement books finalized results only: 2028 and IRAN NO, AMER YES.
    recorded.finalize("2028", result="no", settled_at=SETTLED_AT)
    recorded.finalize("iran", result="no", settled_at=SETTLED_AT)
    recorded.finalize("amer", result="yes", settled_at=SETTLED_AT)
    clock.now = SETTLED_AT
    settlement = CampaignSettlementService(
        session_factory=factory, market_client=client, clock=clock
    )
    assert await settlement.poll() == 3

    with factory() as session:
        summary = mandate_for_reporting(session, now=clock.now)
        assert summary is not None
        (pnl,) = mandate_pnl(session, summary)
        stats = maker_stats(session, summary.id)
    # Realized: 2028 +$10 - $5; IRAN +$4 - $0.64; AMER $0 - $7.10 - $0.01 fees.
    assert pnl.realized_microdollars == 5_000_000 + 3_360_000 - 7_110_000
    assert pnl.cash_microdollars == BANKROLL + 1_250_000
    assert pnl.trading_pnl_microdollars == 1_250_000
    assert pnl.fees_microdollars == 10_000
    assert (pnl.open_positions, pnl.settled_positions) == (0, 3)
    assert pnl.reconciles
    assert not pnl.uses_llm
    assert (stats.posted_orders, stats.orders_with_fills, stats.cancelled_orders) == (4, 3, 2)
    assert (stats.fills, stats.filled_units, stats.filled_events) == (6, 2_400, 1)
    assert (stats.order_fill_rate_bps, stats.unit_fill_rate_bps) == (7_500, 6_000)
    assert stats.maker_fees_microdollars == 10_000
    # YES sold at .50 x 10, .29 x 10 and .84 x 4: $11.26 over 24 contracts = .4691.
    # YES paid on AMER only: $10 over 24 contracts = .4166.
    outcomes = stats.outcomes
    assert (outcomes.settled_units, outcomes.settled_events) == (2_400, 1)
    assert (outcomes.yes_rate_units, outcomes.average_yes_price_units) == (4_166, 4_691)

    with factory() as session:
        (card,) = performance_payload(session, now=clock.now).strategies
    assert card.strategy == "mentions_maker" and card.maker is not None
    assert (card.maker.filled_contracts, card.maker.fills, card.maker.maker_fees) == (
        "24.00",
        6,
        "0.010000",
    )
    assert (card.maker.fill_conditional_yes_rate, card.maker.average_fill_yes_price) == (
        "0.4166",
        "0.4691",
    )
    assert card.maker.fill_model == FILL_MODEL_LABEL
    assert not card.maker.kill_rule_armed and not card.maker.kill_rule_tripped

    report = render_pnl_report(summary, (pnl,), now=clock.now, maker=stats)
    assert "mentions_maker has no LLM input" in report
    assert "Fills 6 on 3 quotes in 1 events: 24.00 contracts" in report
    assert "fill rate 75.00% of quotes, 60.00% of contracts" in report
    assert "maker fees paid 0.010000" in report
    assert "fill-conditional YES rate 0.4166 vs average fill YES price 0.4691" in report

    audit = audit_store(
        factory.kw["bind"],
        BlobStore(tmp_path / "blobs"),
        integrity_adapters=(provider_journal_integrity_adapter(),),
    )
    assert [finding.code for finding in audit.findings] == []


def quote_id(session: Session, name: str) -> str:
    return session.scalars(select(OrderIntentRow.id).where(OrderIntentRow.ticker == name)).one()
