from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

import httpx
import pytest
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.exc import DatabaseError

from oracle.core.types import ForecastPhase, JsonValue
from oracle.market.compiler import MarketCompiler, strip_rules_boilerplate
from oracle.market.quarantine import (
    PriceLeakageError,
    assert_price_blind,
    contains_semantic_price_signal,
)
from oracle.persistence.migrations import MIGRATIONS
from oracle.persistence.session import create_schema
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.registry import ToolSpec
from oracle.tools.schemas import ToolRequest
from oracle.venue.kalshi.orderbook import OrderbookFormatError, parse_exact_orderbook
from oracle.venue.kalshi.rest import (
    KalshiClient,
    enrich_market_payload,
    parse_kalshi_market,
)
from tests.support.kalshi_fixtures import (
    BASE_URL,
    RecordedKalshi,
    load_fixture,
    recorded_market,
)

# Recorded rules_secondary text from live sports markets (2026-10-22).
_LIVE_SETTLEMENT_RULES = (
    "If the match is postponed but begins within 48 hours of its originally scheduled "
    "start time, the market will remain open and resolve based on the official final "
    "result. If the match is cancelled or postponed more than 48 hours from its "
    "originally scheduled start, both markets will resolve to $0.50.\n\nKalshi is not "
    "affiliated, associated, authorized, endorsed by, or in any way officially connected "
    "with the Governing League. All trademarks, logos, and brand names are the property "
    "of their respective owners.",
    "If the Gambia vs Zambia men's professional ICC Men's T20 World Cup Africa Sub "
    "Regional Qualifier C cricket match originally scheduled for Oct 24, 2026 at 8:50 AM "
    "EDT ends in a tie, draw, no result (NR), abandonment, or cancellation, and no "
    "official winner is declared, all markets will resolve to $0.50.\nIn the event of a "
    "forfeit, disqualification, or concession:\n  If it occurs before the match begins, "
    "all markets will resolve to $0.50.\n  If it occurs after the match has begun, and "
    "the governing body declares an official winner, the market will resolve based on "
    "that result.\nIf play begins but insufficient play occurs to determine an official "
    "result, all markets will resolve to $0.50.\n\nKalshi is not affiliated, associated, "
    "authorized, endorsed by, or in any way officially connected with the Governing "
    "League. All trademarks, logos, and brand names are the property of their respective "
    "owners.",
)


def test_recorded_single_market_parses_live_only_fields() -> None:
    market = parse_kalshi_market(cast(dict[str, Any], recorded_market("market_nba_game.json")))

    assert market.market_type == "binary"
    assert market.price_level_structure == "linear_cent"
    assert market.notional_value == 1.0
    assert market.yes_sub_title == "Cleveland"
    assert market.no_sub_title == "Cleveland"
    assert market.occurrence_datetime == datetime(2026, 10, 23, 2, 0, tzinfo=UTC)
    assert market.category is None
    assert market.settlement_sources == ()


def test_empty_side_sentinel_quotes_are_null() -> None:
    market = parse_kalshi_market(
        cast(dict[str, Any], recorded_market("market_one_side_empty.json"))
    )
    snapshot = market.price_snapshot

    assert snapshot is not None
    assert snapshot.yes_bid is None
    assert snapshot.no_ask is None
    assert snapshot.yes_ask == 0.99
    assert snapshot.no_bid == 0.01


def test_recorded_empty_side_is_an_empty_list_not_a_missing_key() -> None:
    response = load_fixture("orderbook_one_side_empty.json")["response"]
    assert isinstance(response, dict)

    book = parse_exact_orderbook(response)

    assert book.yes_bids == ()
    assert len(book.no_bids) == 1
    with pytest.raises(OrderbookFormatError, match="neither yes_dollars nor no_dollars"):
        parse_exact_orderbook({"orderbook_fp": {}})


def test_enrichment_copies_event_metadata_and_falls_back_to_series() -> None:
    market = recorded_market("market_nba_game.json")
    event = load_fixture("event_nba_game_plain.json")["event"]
    series = load_fixture("series_nba_game.json")["series"]
    assert isinstance(event, dict)
    assert isinstance(series, dict)

    enriched = parse_kalshi_market(cast(dict[str, Any], enrich_market_payload(market, event)))
    bare_event: dict[str, JsonValue] = {"event_ticker": event["event_ticker"]}
    from_series = parse_kalshi_market(
        cast(dict[str, Any], enrich_market_payload(market, bare_event, series))
    )

    assert enriched.category == "Sports"
    assert enriched.series_ticker == "KXNBAGAME"
    assert enriched.settlement_sources == (
        "the Governing League: https://www.nba.com",
        "ESPN: https://www.espn.com",
    )
    assert from_series.category == "Sports"
    assert from_series.series_ticker == "KXNBAGAME"
    assert from_series.settlement_sources == enriched.settlement_sources


def test_compiled_recorded_question_is_blind_and_names_the_leg() -> None:
    market = recorded_market("market_nba_game.json")
    event = load_fixture("event_nba_game_plain.json")["event"]
    assert isinstance(event, dict)
    parsed = parse_kalshi_market(cast(dict[str, Any], enrich_market_payload(market, event)))

    question = MarketCompiler().compile_question(parsed)
    leg = MarketCompiler().compile_question(
        parsed.model_copy(
            update={"title": "Who wins Cleveland vs Philadelphia?", "yes_sub_title": "Philadelphia"}
        )
    )

    assert question.proposition == "Cleveland wins"
    assert leg.proposition == "Who wins Cleveland vs Philadelphia?: Philadelphia"
    assert "Kalshi is not affiliated" not in question.resolution_criteria
    assert "remain open and resolve based on the official final result" in (
        question.resolution_criteria
    )


@pytest.mark.parametrize("text", _LIVE_SETTLEMENT_RULES)
def test_live_settlement_rules_compile_without_the_disclaimer(text: str) -> None:
    parsed = parse_kalshi_market(cast(dict[str, Any], recorded_market("market_nba_game.json")))
    with_rules = parsed.model_copy(update={"rules_secondary": text})

    question = MarketCompiler().compile_question(with_rules)

    assert contains_semantic_price_signal(text)
    assert "resolve to $0.50" in question.resolution_criteria
    assert "Kalshi is not affiliated" not in question.resolution_criteria
    assert not contains_semantic_price_signal(question.resolution_criteria)


@pytest.mark.parametrize(
    "text",
    (
        "Kalshi is not affiliated with 62% of traders.",
        "Kalshi is not affiliated, associated, authorized, endorsed by, or in any way "
        "officially connected with the NFL\n| Yes | 62¢ |",
        "Kalshi is not affiliated, associated, authorized, endorsed by, or in any way "
        "officially connected with the 62¢ Yes side.",
        "Kalshi is not affiliated, associated, authorized, endorsed by, or in any way "
        "officially connected with the NFL, Kalshi traders give 62% chance.",
    ),
)
def test_rules_boilerplate_strip_never_removes_a_quote(text: str) -> None:
    assert strip_rules_boilerplate(text) == text


@pytest.mark.parametrize(
    "text",
    (
        "Bitcoin last price: $67,000 at the close.",
        "Market price: $3.12/gal for regular unleaded.",
        "The index market price: 5,812.40 points.",
    ),
)
def test_underlying_asset_prices_are_not_price_leakage(text: str) -> None:
    assert not contains_semantic_price_signal(text)


@pytest.mark.parametrize(
    "text",
    (
        "Kalshi currently prices Yes at 63%.",
        "Last price: 63¢ on the Yes side.",
        "market price: $0.63",
        '{"last_price": 63}',
        "lastPrice=0.63",
        "Kalshi traders have it at 63% and it will resolve to $1.00 on a win.",
        # Rules boilerplate never exempts a quote outside the compiler.
        "Kalshi is not affiliated with the NFL\n\nWill Chiefs win?\n| Yes | 62¢ |\n| No | 39¢ |",
        "Kalshi is not affiliated with the NFL, Kalshi traders give 62% chance",
        "Kalshi is not affiliated\n62% chance per prediction market traders",
        "Kalshi is not affiliated with the NFL. Kalshi traders give 62% chance",
        "The market resolves to 62% Yes price",
        "Kalshi yes contract resolves at 62 cents",
        _LIVE_SETTLEMENT_RULES[0],
        # Prose fields with a bare contract-scale integer, as main caught them.
        "Last price: 62",
        "last price: 62",
        "Market price = 45",
        "Kalshi last price: 62",
        "Kalshi YES contract last price: 62",
        "last price: 62.5",
        "last price: 100",
        "market price: $1.00",
        "Last price: .62",
        "last price: 0,62",
        # Out-of-range values still leak beside a market signal.
        "Kalshi last price: 150",
        "Kalshi last price: $67,000",
    ),
)
def test_contract_price_leakage_is_still_caught(text: str) -> None:
    with pytest.raises(PriceLeakageError):
        assert_price_blind({"content": text})


async def test_metadata_tool_returns_enriched_blind_fields_from_live_payloads() -> None:
    recorded = RecordedKalshi()
    tool = KalshiMarketMetadataTool(
        ToolSpec(
            tool_id="kalshi_market_metadata",
            domain="market",
            blind_allowed=True,
            market_visible_allowed=True,
            cache_ttl_seconds=0,
        ),
        client=KalshiClient(BASE_URL, transport=recorded.transport),
        # The recorded game closes 2026-10-24; a wall clock made this test expire.
        clock=lambda: datetime(2026, 10, 22, 12, tzinfo=UTC),
    )

    result = await tool.run(
        ToolRequest(
            request_id="kalshi_live",
            tool_id="kalshi_market_metadata",
            phase=ForecastPhase.BLIND,
            query="KXNBAGAME-26OCT22CLEPHI-CLE",
        )
    )

    payload = cast(dict[str, JsonValue], result.raw_output["redacted_payload"])
    assert payload["yes_sub_title"] == "Cleveland"
    assert payload["category"] == "Sports"
    assert payload["occurrence_datetime"] == "2026-10-23T02:00:00Z"
    assert "early_close_condition" in payload
    assert "yes_bid_dollars" not in payload
    assert "not affiliated" not in str(payload.get("rules_secondary", ""))
    assert_price_blind(result)


async def test_market_lookup_falls_back_to_the_historical_archive() -> None:
    archived = load_fixture("historical_market.json")
    market = archived["market"]
    assert isinstance(market, dict)
    ticker = str(market["ticker"])
    event_ticker = str(market["event_ticker"])
    paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path.removeprefix("/trade-api/v2"))
        if request.url.path.endswith(f"/historical/markets/{ticker}"):
            return httpx.Response(200, json=archived)
        if request.url.path.endswith(f"/events/{event_ticker}"):
            event = {"event_ticker": event_ticker, "category": "Sports", "series_ticker": "KXMVE"}
            # No event settlement sources: the series lookup 404s and is tolerated.
            return httpx.Response(200, json={"event": event, "markets": []})
        return httpx.Response(404, json={"error": {"code": "not_found"}})

    client = KalshiClient(BASE_URL, transport=httpx.MockTransport(handler))
    resolved = await client.get_market(ticker)
    await client.get_market(ticker)

    assert resolved.result == "no"
    assert resolved.category == "Sports"
    assert paths == [
        f"/markets/{ticker}",
        f"/historical/markets/{ticker}",
        f"/events/{event_ticker}",
        "/series/KXMVE",
        f"/markets/{ticker}",
        f"/historical/markets/{ticker}",
    ]
    await client.aclose()


async def test_event_listing_pages_and_batches_by_ticker() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        cursor = request.url.params.get("cursor")
        events = [{"event_ticker": "A" if cursor is None else "B"}]
        return httpx.Response(200, json={"events": events, "cursor": "" if cursor else "next"})

    async with KalshiClient(BASE_URL, transport=httpx.MockTransport(handler)) as client:
        start = datetime(2026, 10, 22, 11, 0, tzinfo=UTC)
        events = [event async for event in client.iter_events(status="open", min_close_ts=start)]
        await client.get_events_payload(tickers=("A", "B"), with_nested_markets=True)
        shared = client._http
        await client.get_events_payload(tickers=("A",))
        assert client._http is shared is not None

    assert client._http is None
    assert [event["event_ticker"] for event in events] == ["A", "B"]
    assert requests[0].url.params["status"] == "open"
    assert requests[0].url.params["min_close_ts"] == str(int(start.timestamp()))
    assert requests[0].url.params["with_nested_markets"] == "false"
    assert requests[1].url.params["cursor"] == "next"
    assert requests[2].url.params["tickers"] == "A,B"
    assert requests[2].url.params["with_nested_markets"] == "true"


def test_schema_twenty_two_admits_scalar_settlements_on_an_upgraded_store() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    with engine.begin() as connection:
        _downgrade_to_schema_twenty_one(connection)
        for contract in ("contract-old", "contract-new"):
            connection.exec_driver_sql(
                "INSERT INTO contract_versions (id, ticker, event_ticker, category, close_time, "
                "observed_at, content_hash, supersedes_id, payload) VALUES "
                f"('{contract}', '{contract}', 'EVENT', 'Sports', '2026-10-01 00:00:00', "
                f"'2026-10-01 00:00:00', '{'c' * 64}', NULL, '{{}}')"
            )
        connection.exec_driver_sql(
            "INSERT INTO settlement_versions (id, contract_version_id, version, result, "
            "payout_price_units, settled_at, observed_at, supersedes_id, source_hash) "
            "VALUES ('settlement-old', 'contract-old', 1, 'yes', 10000, "
            "'2026-10-01 00:00:00', '2026-10-01 00:00:01', NULL, :hash)",
            {"hash": "f" * 64},
        )
        with pytest.raises(DatabaseError, match="CHECK constraint failed"):
            connection.exec_driver_sql(_SCALAR_INSERT)

    create_schema(engine)
    create_schema(engine)

    with engine.begin() as connection:
        connection.exec_driver_sql(_SCALAR_INSERT)
        rows = connection.execute(text("SELECT id, result FROM settlement_versions")).all()
        version = connection.execute(text("SELECT MAX(version) FROM schema_migrations"))
        assert version.scalar_one() == MIGRATIONS[-1].version
    assert sorted(rows) == [("settlement-new", "scalar"), ("settlement-old", "yes")]
    columns = {column["name"] for column in inspect(engine).get_columns("universe_scans")}
    assert "funnel" in columns
    with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM settlement_versions")


_SCALAR_INSERT = (
    "INSERT INTO settlement_versions (id, contract_version_id, version, result, "
    "payout_price_units, settled_at, observed_at, supersedes_id, source_hash) "
    "VALUES ('settlement-new', 'contract-new', 1, 'scalar', 500, "
    "'2026-10-02 00:00:00', '2026-10-02 00:00:01', NULL, '" + "e" * 64 + "')"
)


def _downgrade_to_schema_twenty_one(connection: Any) -> None:
    table_sql = connection.exec_driver_sql(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'settlement_versions'"
    ).scalar_one()
    index_sql = (
        connection.exec_driver_sql(
            "SELECT sql FROM sqlite_master WHERE type = 'index' "
            "AND tbl_name = 'settlement_versions' AND sql IS NOT NULL"
        )
        .scalars()
        .all()
    )
    connection.exec_driver_sql("PRAGMA foreign_keys=OFF")
    for operation in ("update", "delete"):
        connection.exec_driver_sql(f"DROP TRIGGER trg_settlement_versions_no_{operation}")
    connection.exec_driver_sql("DROP TABLE settlement_versions")
    connection.exec_driver_sql(str(table_sql).replace(", 'scalar'", ""))
    for statement in index_sql:
        connection.exec_driver_sql(str(statement))
    for operation in ("UPDATE", "DELETE"):
        connection.exec_driver_sql(
            f"CREATE TRIGGER trg_settlement_versions_no_{operation.casefold()} "
            f"BEFORE {operation} ON settlement_versions BEGIN "
            "SELECT RAISE(ABORT, 'settlement_versions is append-only'); END"
        )
    connection.exec_driver_sql("ALTER TABLE universe_scans DROP COLUMN funnel")
    connection.exec_driver_sql("DELETE FROM schema_migrations WHERE version >= 22")
