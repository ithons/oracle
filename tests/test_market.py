from __future__ import annotations

import pytest

from oracle.market.compiler import MarketCompiler
from oracle.market.quarantine import PriceLeakageError, assert_price_blind, redact_price_fields
from oracle.venue.kalshi.schemas import KalshiMarket, PriceSnapshot
from oracle.venue.kalshi.urls import MarketIdentifierError, parse_market_identifier


def test_parse_ticker() -> None:
    identifier = parse_market_identifier("kxexample-26jun30-yes")

    assert identifier.ticker == "KXEXAMPLE-26JUN30-YES"
    assert identifier.source == "ticker"


def test_parse_url_ticker_from_query() -> None:
    identifier = parse_market_identifier("https://kalshi.com/markets/foo?ticker=KXABC-26DEC31-T1")

    assert identifier.ticker == "KXABC-26DEC31-T1"


def test_parse_decimal_ticker_segments() -> None:
    assert parse_market_identifier("KXLOWTATL-26JUL06-B75.5").ticker == ("KXLOWTATL-26JUL06-B75.5")
    assert parse_market_identifier("KXETHMAXY-27JAN01-4000.00").ticker == (
        "KXETHMAXY-27JAN01-4000.00"
    )


def test_parse_decimal_ticker_from_url_path() -> None:
    identifier = parse_market_identifier(
        "https://kalshi.com/markets/kxethmaxy/kxethmaxy-27jan01-4000.00"
    )

    assert identifier.ticker == "KXETHMAXY-27JAN01-4000.00"


def test_parse_invalid_identifier() -> None:
    with pytest.raises(MarketIdentifierError):
        parse_market_identifier("not a ticker")

    with pytest.raises(MarketIdentifierError, match="not a Kalshi market URL"):
        parse_market_identifier("https://example.com/markets/KXABC-26DEC31-T1")


def test_market_compiler_redacts_price_snapshot() -> None:
    market = KalshiMarket(
        ticker="KXABC-26DEC31-T1",
        event_ticker="KXABC",
        title="Will the event happen?",
        rules_primary="This market resolves Yes if the event happens.",
        settlement_sources=("Official source",),
        category="Politics",
        price_snapshot=PriceSnapshot(yes_bid=0.4, yes_ask=0.45, volume=1000),
    )

    question = MarketCompiler().compile_question(market)

    assert question.market_ticker == market.ticker
    assert "price_snapshot" not in question.model_dump()
    assert question.visibility.value == "blind"


def test_price_quarantine_rejects_price_keys() -> None:
    with pytest.raises(PriceLeakageError):
        assert_price_blind({"title": "safe", "yes_bid": 0.42})

    with pytest.raises(PriceLeakageError):
        assert_price_blind({"best_ask_size": 12})


@pytest.mark.parametrize(
    "text",
    (
        "Kalshi currently prices Yes at 63%.",
        "The prediction market implied probability is 0.63.",
        '{"yes_bid": 63}',
    ),
)
def test_price_quarantine_rejects_semantic_price_signals(text: str) -> None:
    with pytest.raises(PriceLeakageError):
        assert_price_blind({"content": text})


def _fullwidth(text: str) -> str:
    # Built at runtime so the source stays ASCII and ruff's ambiguous-character rule holds.
    return "".join(chr(ord(char) + 0xFEE0) for char in text)


@pytest.mark.parametrize(
    "text",
    (
        "Kalshi: 62 pct",
        "Kalshi traders put it at 62pct.",
        "Kalshi says 62/100",
        "Kalshi says 62 / 100 odds",
        "priced at .62 on kalshi",
        "Kalshi has it at $.62",
        f"Kalshi traders give {_fullwidth('62')}% chance",
        f"Kalshi traders give 62{_fullwidth('%')} chance",
        f"{_fullwidth('Kalshi')} traders give 62% chance",
        "K a l s h i 62%",
        "K a l s h i traders give 6 2 % chance",
        "Kalshi traders give 6 2 percent",
        "P o l y m a r k e t: 0.62",
    ),
)
def test_price_quarantine_catches_obfuscated_market_quotes(text: str) -> None:
    with pytest.raises(PriceLeakageError):
        assert_price_blind({"content": text})


@pytest.mark.parametrize(
    "text",
    (
        "Version 1.62 of the app ships in March.",
        "The team scored 62/100 on the review.",
        "CPI rose 0.62% in September.",
        "Kalshi will settle at 10 a.m. ET using the U.S. BLS release.",
        "Kalshi lists Team A vs Team B as one event.",
        "Kalshi rules v.2 apply; see section 1.62 of the handbook.",
        "Kalshi resolves on the 3.62 mile mark.",
        "A B C D votes were counted.",
    ),
)
def test_price_quarantine_normalization_adds_no_false_positives(text: str) -> None:
    assert_price_blind({"content": text})


def test_price_quarantine_allows_task_ids_and_event_thresholds() -> None:
    assert_price_blind(
        {
            "metadata": {"task_id": "task_1", "bidirectional_link": "safe"},
            "content": "Oil market prices may rise above $60 per barrel.",
        }
    )


def test_redact_price_fields_removes_nested_market_prices() -> None:
    redacted = redact_price_fields(
        {
            "title": "Market title",
            "yes_bid": 42,
            "nested": {
                "volume": 1000,
                "expected_expiration_time": "2026-01-01T00:00:00Z",
            },
        }
    )

    assert redacted == {
        "title": "Market title",
        "nested": {"expected_expiration_time": "2026-01-01T00:00:00Z"},
    }
    assert_price_blind(redacted)
