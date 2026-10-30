"""Mentions market data parsed from recorded public Kalshi payloads."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from oracle.core.types import JsonValue
from oracle.marketdata.book import BookSnapshot, tick_units
from oracle.marketdata.mentions import (
    event_schedules,
    is_mention_series,
    mention_series_tickers,
    next_cursor,
    parse_mention_event,
)
from oracle.marketdata.pacing import RequestPacer
from oracle.marketdata.tape import (
    TradeFormatError,
    TradeTapeRepository,
    fetch_trades_since,
    parse_trade_print,
    parse_trades_page,
)
from oracle.trading.schemas import OutcomeSide
from tests.support.maker_campaign import store
from tests.support.mention_fixtures import EVENT, EVENT_STARTS_AT, load, ticker


def _first_trade() -> dict[str, JsonValue]:
    trades = load("trades_mention_2028_page1.json")["trades"]
    assert isinstance(trades, list) and isinstance(trades[0], dict)
    return trades[0]


def test_trade_print_reads_exact_units_and_the_outcome_side() -> None:
    trade = parse_trade_print(_first_trade())
    assert trade.ticker == ticker("2028")
    assert trade.trade_id == "0727a218-a689-9f55-3298-2014ff675de7"
    assert (trade.yes_price_units, trade.no_price_units, trade.count_units) == (5_100, 4_900, 379)
    assert trade.taker_outcome_side is OutcomeSide.YES
    assert not trade.is_block_trade
    assert trade.created_time == datetime(2026, 10, 29, 23, 38, 47, 156439, tzinfo=UTC)


def test_trade_without_an_outcome_side_fails_closed() -> None:
    payload = dict(_first_trade())
    del payload["taker_outcome_side"]
    with pytest.raises(TradeFormatError, match="taker_outcome_side"):
        parse_trade_print(payload)


def test_trade_pages_carry_their_cursor() -> None:
    prints, cursor = parse_trades_page(load("trades_mention_2028_page1.json"))
    assert len(prints) == 50
    assert cursor is not None and cursor.startswith("EhIK")
    last, end = parse_trades_page(load("trades_mention_2028_history.json"))
    assert end is None
    assert len(last) == 292


class _PagedTrades:
    def __init__(self) -> None:
        self.calls: list[tuple[str, datetime | None, str | None]] = []

    async def get_trades_payload(
        self,
        *,
        ticker: str,
        min_ts: datetime | None = None,
        limit: int = 1_000,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]:
        self.calls.append((ticker, min_ts, cursor))
        if cursor is None:
            return load("trades_mention_2028_page1.json")
        second = dict(load("trades_mention_2028_page2.json"))
        second["cursor"] = ""
        return second


@pytest.mark.asyncio
async def test_trade_poll_follows_the_cursor_to_the_end() -> None:
    client = _PagedTrades()
    since = datetime(2026, 10, 29, 23, 0, tzinfo=UTC)
    prints = await fetch_trades_since(client, ticker("2028"), since)
    assert len(prints) == 100
    first_cursor = load("trades_mention_2028_page1.json")["cursor"]
    assert client.calls == [
        (ticker("2028"), since, None),
        (ticker("2028"), since, first_cursor),
    ]


def test_trade_prints_persist_once_and_a_changed_print_is_an_error() -> None:
    factory = store()
    prints, _ = parse_trades_page(load("trades_mention_2028_page1.json"))
    observed = datetime(2026, 10, 29, 23, 39, tzinfo=UTC)
    with factory.begin() as session:
        tape = TradeTapeRepository(session)
        assert tape.record(prints, observed_at=observed) == 50
        assert tape.record(prints, observed_at=observed) == 0
        assert tape.latest_time(ticker("2028")) == prints[0].created_time
        later = tape.prints_after(ticker("2028"), datetime(2026, 10, 29, 23, 37, tzinfo=UTC))
        assert [item.trade_id for item in later][-1] == prints[0].trade_id
    extended = {**_first_trade(), "new_field": "added by Kalshi later"}
    with factory.begin() as session:
        assert (
            TradeTapeRepository(session).record(
                (parse_trade_print(extended),), observed_at=observed
            )
            == 0
        )
    altered = dict(_first_trade())
    altered["count_fp"] = "4.00"
    with factory.begin() as session, pytest.raises(ValueError, match="changed"):
        TradeTapeRepository(session).record((parse_trade_print(altered),), observed_at=observed)


def test_trade_prints_are_append_only() -> None:
    factory = store()
    prints, _ = parse_trades_page(load("trades_mention_2028_page1.json"))
    with factory.begin() as session:
        TradeTapeRepository(session).record(prints[:1], observed_at=prints[0].created_time)
    with factory.begin() as session, pytest.raises(Exception, match="append-only"):
        session.connection().exec_driver_sql("DELETE FROM market_trade_prints")


def test_mention_series_come_from_the_live_category_listing() -> None:
    payload = load("series_mentions.json")
    series = mention_series_tickers(payload)
    raw = payload["series"]
    assert isinstance(raw, list)
    assert len(raw) == 464
    # The two KXMVE combo collections are filed under Mentions but are not contracts.
    assert len(series) == 462
    assert "KXVANCEMENTION" in series and "KXEARNINGSMENTIONAMZN" in series
    assert not any(name.startswith("KXMVE") for name in series)
    assert not is_mention_series({"ticker": "KXNBAGAME", "category": "Sports"})


def test_event_start_comes_from_the_mention_milestone() -> None:
    payload = load("milestones_mentions.json")
    schedules = event_schedules(payload)
    town_hall = schedules[EVENT]
    assert town_hall.starts_at == EVENT_STARTS_AT
    assert town_hall.milestone_id == "702a10a4-4713-481f-98fb-ccbdcc6fc7bc"
    assert next_cursor(payload) is None or isinstance(next_cursor(payload), str)


def test_mention_markets_publish_only_a_backstop_close() -> None:
    event = parse_mention_event(load("event_mention_vance_town_hall.json"))
    assert (event.event_ticker, event.series_ticker, len(event.markets)) == (
        EVENT,
        "KXVANCEMENTION",
        20,
    )
    market = next(item for item in event.markets if item["ticker"] == ticker("2028"))
    # Close and occurrence sit two weeks after the speech: only the milestone dates it.
    assert market["close_time"] == "2026-11-12T15:00:00Z"
    assert market["occurrence_datetime"] == "2026-11-12T15:00:00Z"


def test_recorded_book_gives_bid_ask_mid_and_queue() -> None:
    observed = datetime(2026, 10, 29, 23, 38, 59, tzinfo=UTC)
    book = BookSnapshot.from_payload(
        ticker("2028"), load("orderbook_mention_2028.json"), observed_at=observed
    )
    assert (book.best_yes_bid, book.best_yes_ask, book.yes_mid_units) == (4_300, 5_100, 4_700)
    # The best YES bid is .43, so a NO bid at .57 or more would match it and take.
    assert book.would_take(OutcomeSide.NO, 5_700)
    assert not book.would_take(OutcomeSide.NO, 5_600)
    assert book.quantity_at_or_better(OutcomeSide.NO, 4_900) == 2_800
    assert tick_units([{"start": "0.0000", "end": "1.0000", "step": "0.0100"}], 5_000) == 100


@pytest.mark.asyncio
async def test_request_pacer_spaces_requests() -> None:
    now = [0.0]
    slept: list[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)
        now[0] += seconds

    pacer = RequestPacer(min_interval_seconds=0.5, clock=lambda: now[0], sleep=sleep)
    await pacer.wait()
    await pacer.wait()
    now[0] += 0.2
    await pacer.wait()
    assert slept == [0.5, pytest.approx(0.3)]
