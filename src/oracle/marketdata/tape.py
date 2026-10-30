"""Public Kalshi trade prints: parsing, append-only persistence and the REST poller."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Protocol

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from oracle.core.hashing import sha256_json
from oracle.core.time import normalize_utc
from oracle.core.types import JsonValue
from oracle.core.units import PRICE_SCALE, parse_price_units, parse_quantity_units
from oracle.persistence.models import MarketTradePrintRow
from oracle.trading.schemas import OutcomeSide

# A ticker's trades fit a handful of pages per poll; more means the watermark is stale.
MAX_TRADE_PAGES = 20


class TradeFormatError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class TradePrint:
    trade_id: str
    ticker: str
    yes_price_units: int
    no_price_units: int
    count_units: int
    taker_outcome_side: OutcomeSide
    is_block_trade: bool
    created_time: datetime
    payload_hash: str


def parse_trade_print(payload: dict[str, JsonValue]) -> TradePrint:
    """Parse one `/markets/trades` entry; anything ambiguous fails closed."""
    trade_id = _text(payload, "trade_id")
    ticker = _text(payload, "ticker")
    yes_price = parse_price_units(_text(payload, "yes_price_dollars"))
    no_price = parse_price_units(_text(payload, "no_price_dollars"))
    if yes_price + no_price != PRICE_SCALE:
        raise TradeFormatError(f"trade {trade_id} prices do not sum to one dollar")
    count = parse_quantity_units(_text(payload, "count_fp"))
    if count <= 0:
        raise TradeFormatError(f"trade {trade_id} has no quantity")
    # taker_side is deprecated and is not read; only the outcome side says who took.
    side = _text(payload, "taker_outcome_side")
    if side not in {OutcomeSide.YES.value, OutcomeSide.NO.value}:
        raise TradeFormatError(f"trade {trade_id} has unknown taker side {side!r}")
    block = payload.get("is_block_trade")
    if not isinstance(block, bool):
        raise TradeFormatError(f"trade {trade_id} does not say whether it is a block trade")
    created = datetime.fromisoformat(_text(payload, "created_time").replace("Z", "+00:00"))
    if created.tzinfo is None:
        raise TradeFormatError(f"trade {trade_id} timestamp has no offset")
    return TradePrint(
        trade_id=trade_id,
        ticker=ticker,
        yes_price_units=yes_price,
        no_price_units=no_price,
        count_units=count,
        taker_outcome_side=OutcomeSide(side),
        is_block_trade=block,
        created_time=normalize_utc(created),
        payload_hash=sha256_json(payload),
    )


def parse_trades_page(payload: dict[str, JsonValue]) -> tuple[tuple[TradePrint, ...], str | None]:
    raw = payload.get("trades")
    if raw is None:
        raw = []
    if not isinstance(raw, list) or any(not isinstance(item, dict) for item in raw):
        raise TradeFormatError("trades page is not a list of objects")
    prints = tuple(parse_trade_print(item) for item in raw if isinstance(item, dict))
    cursor = payload.get("cursor")
    if cursor is not None and not isinstance(cursor, str):
        raise TradeFormatError("trades page cursor is not a string")
    return prints, cursor or None


class TradeTapeRepository:
    """Append trade prints once by venue trade id; a changed print is a data error."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def record(self, prints: Sequence[TradePrint], *, observed_at: datetime) -> int:
        added = 0
        for trade in prints:
            existing = self._session.get(MarketTradePrintRow, trade.trade_id)
            if existing is not None:
                # Fields, not the raw hash: a field Kalshi adds later is not a changed trade.
                if _print(existing) != replace(trade, payload_hash=existing.payload_hash):
                    raise ValueError(f"trade {trade.trade_id} changed after it was recorded")
                continue
            self._session.add(
                MarketTradePrintRow(
                    trade_id=trade.trade_id,
                    ticker=trade.ticker,
                    yes_price_units=trade.yes_price_units,
                    no_price_units=trade.no_price_units,
                    count_units=trade.count_units,
                    taker_outcome_side=trade.taker_outcome_side.value,
                    is_block_trade=trade.is_block_trade,
                    created_time=trade.created_time,
                    observed_at=observed_at,
                    payload_hash=trade.payload_hash,
                )
            )
            self._session.flush()
            added += 1
        return added

    def latest_time(self, ticker: str) -> datetime | None:
        value = self._session.scalar(
            select(func.max(MarketTradePrintRow.created_time)).where(
                MarketTradePrintRow.ticker == ticker
            )
        )
        return None if value is None else normalize_utc(value)

    def prints_after(self, ticker: str, after: datetime) -> tuple[TradePrint, ...]:
        rows = self._session.scalars(
            select(MarketTradePrintRow)
            .where(
                MarketTradePrintRow.ticker == ticker,
                MarketTradePrintRow.created_time > after,
            )
            .order_by(MarketTradePrintRow.created_time, MarketTradePrintRow.trade_id)
        )
        return tuple(_print(row) for row in rows)


class TradeClient(Protocol):
    async def get_trades_payload(
        self,
        *,
        ticker: str,
        min_ts: datetime | None = None,
        limit: int = 1_000,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]: ...


async def fetch_trades_since(
    client: TradeClient, ticker: str, since: datetime
) -> tuple[TradePrint, ...]:
    """Every print at or after ``since`` (whole seconds), following the cursor to its end."""
    prints: list[TradePrint] = []
    cursor: str | None = None
    for _ in range(MAX_TRADE_PAGES):
        payload = await client.get_trades_payload(ticker=ticker, min_ts=since, cursor=cursor)
        page, cursor = parse_trades_page(payload)
        prints.extend(page)
        if cursor is None:
            return tuple(prints)
    raise TradeFormatError(f"{ticker} trades exceeded {MAX_TRADE_PAGES} pages")


def _print(row: MarketTradePrintRow) -> TradePrint:
    return TradePrint(
        trade_id=row.trade_id,
        ticker=row.ticker,
        yes_price_units=row.yes_price_units,
        no_price_units=row.no_price_units,
        count_units=row.count_units,
        taker_outcome_side=OutcomeSide(row.taker_outcome_side),
        is_block_trade=row.is_block_trade,
        created_time=normalize_utc(row.created_time),
        payload_hash=row.payload_hash,
    )


def _text(payload: dict[str, JsonValue], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise TradeFormatError(f"trade payload is missing {key}")
    return value
