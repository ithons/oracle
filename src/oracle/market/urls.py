from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import parse_qs, urlparse

_TICKER_SEGMENT = r"[A-Z0-9]+(?:\.[A-Z0-9]+)*"
TICKER_RE = re.compile(rf"^[A-Z0-9]+(?:-{_TICKER_SEGMENT})+$")


@dataclass(frozen=True)
class MarketIdentifier:
    raw: str
    ticker: str
    source: str


class MarketIdentifierError(ValueError):
    pass


def parse_market_identifier(value: str) -> MarketIdentifier:
    raw = value.strip()
    if not raw:
        raise MarketIdentifierError("market identifier cannot be empty")
    if raw.startswith(("http://", "https://")):
        return _parse_url(raw)
    ticker = raw.upper()
    if not TICKER_RE.match(ticker):
        raise MarketIdentifierError(f"not a canonical Kalshi market ticker: {value}")
    return MarketIdentifier(raw=raw, ticker=ticker, source="ticker")


def _parse_url(raw: str) -> MarketIdentifier:
    parsed = urlparse(raw)
    host = (parsed.hostname or "").lower().rstrip(".")
    if host != "kalshi.com" and not host.endswith(".kalshi.com"):
        raise MarketIdentifierError(f"not a Kalshi market URL: {raw}")
    if parsed.username is not None or parsed.password is not None:
        raise MarketIdentifierError(f"Kalshi market URL must not contain credentials: {raw}")
    query = parse_qs(parsed.query)
    for key in ("ticker", "market_ticker", "market"):
        values = query.get(key)
        if values:
            ticker = values[0].upper()
            if TICKER_RE.match(ticker):
                return MarketIdentifier(raw=raw, ticker=ticker, source=f"query:{key}")

    candidates: list[str] = []
    for segment in parsed.path.split("/"):
        cleaned = re.sub(r"[^A-Za-z0-9.-]", "", segment).upper()
        if TICKER_RE.match(cleaned):
            candidates.append(cleaned)
    if candidates:
        return MarketIdentifier(raw=raw, ticker=candidates[-1], source="url_path")
    raise MarketIdentifierError(f"could not find a Kalshi market ticker in URL: {raw}")
