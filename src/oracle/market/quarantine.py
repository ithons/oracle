from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from pydantic import BaseModel

from oracle.core.types import JsonValue


class PriceLeakageError(ValueError):
    pass


PRICE_KEY_FRAGMENTS = (
    "candlestick",
    "depth",
    "lastprice",
    "liquidity",
    "marketprice",
    "noask",
    "nobid",
    "openinterest",
    "orderbook",
    "price",
    "spread",
    "trade",
    "volume",
    "yesask",
    "yesbid",
)

_SHORT_PRICE_KEYS = ("ask", "bid")

SAFE_KEY_EXCEPTIONS = {
    "expectedexpirationtime",
}

_PROBABILITY_VALUE = r"(?:100(?:\.0+)?|[0-9]{1,2}(?:\.[0-9]+)?)\s*(?:%|percent\b)"
_CONTRACT_VALUE = (
    r"(?:\$?\s*0\.\d{1,3}\b|[0-9]{1,3}(?:\.[0-9]+)?\s*(?:¢|cents?\b))"
)
_PRICE_LIKE_VALUE = rf"(?:{_PROBABILITY_VALUE}|{_CONTRACT_VALUE})"
_MARKET_SIGNAL = (
    r"(?:kalshi|polymarket|predictit|manifold(?:\.markets)?|prediction[ -]market|"
    r"sportsbook|betting\s+odds?|current\s+odds?|"
    r"(?:yes|no)[ _-]*(?:bid|ask|price|contract|share)|"
    r"market[ _-]*(?:probability|implied[ _-]*probability)|"
    r"contract[ _-]*(?:probability|price|chance))"
)
_SPECIFIC_SERIALIZED_PRICE_FIELD = (
    r"(?:yes|no)[ _-]*(?:bid|ask|price)|last[_-]?price|market[_-]?price|"
    r"implied[ _-]*probability|open[ _-]*interest|order[ _-]*book"
)
# In prose, "last price" and "market price" usually quote the underlying asset
# ("last price: $67,000"); only contract-scale values count as leakage there.
_PROSE_PRICE_FIELD = r"(?:last|market)\s+price"
_CONTRACT_SCALE_VALUE = (
    r"(?:\$\s*)?(?:0?\.\d{1,4}\b|1\.0{1,4}\b)|"
    r"\d{1,3}(?:\.\d+)?\s*(?:%|¢|cents?\b|percent\b)"
)
# Standard Kalshi rules boilerplate: settlement payouts and the trademark
# disclaimer name dollar amounts and Kalshi without quoting any market price.
_NON_QUOTE_CLAUSES = (
    re.compile(r"\bKalshi is not affiliated[^.]*\.?", re.IGNORECASE),
    re.compile(
        r"\bresolve[sd]?\s+(?:to|at)\s+(?:\$\s*)?\d+(?:\.\d+)?\b",
        re.IGNORECASE,
    ),
)
_GENERIC_SERIALIZED_PRICE_FIELD = (
    r"(?:bid|ask|price|odds|probability|volume|liquidity|depth|spread|trade)"
)
_SEMANTIC_PRICE_PATTERNS = (
    re.compile(rf"\b{_MARKET_SIGNAL}\b.{{0,80}}?{_PRICE_LIKE_VALUE}", re.IGNORECASE),
    re.compile(rf"{_PRICE_LIKE_VALUE}.{{0,80}}?\b{_MARKET_SIGNAL}\b", re.IGNORECASE),
    re.compile(
        rf"\b(?:{_SPECIFIC_SERIALIZED_PRICE_FIELD})\b"
        r"(?:\\*[\"']?)?\s*[:=]\s*(?:\\*[\"']?)?"
        r"[+-]?(?:\$\s*)?\d[\d,.]*",
        re.IGNORECASE,
    ),
    re.compile(
        rf"\b{_PROSE_PRICE_FIELD}\b\s*[:=]\s*(?:{_CONTRACT_SCALE_VALUE})",
        re.IGNORECASE,
    ),
    re.compile(
        rf"\b(?:{_GENERIC_SERIALIZED_PRICE_FIELD})\b\\*[\"']\s*:\s*"
        r"(?:\\*[\"']?)?"
        r"[+-]?(?:\$\s*)?\d[\d,.]*",
        re.IGNORECASE,
    ),
)


def normalize_key(key: object) -> str:
    return "".join(char for char in str(key).lower() if char.isalnum())


def find_price_leaks(value: object, path: str = "$") -> tuple[str, ...]:
    leaks: list[str] = []
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if isinstance(value, Mapping):
        for key, child in value.items():
            child_path = f"{path}.{key}"
            if _is_price_key(key):
                leaks.append(child_path)
            leaks.extend(find_price_leaks(child, child_path))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for index, child in enumerate(value):
            leaks.extend(find_price_leaks(child, f"{path}[{index}]"))
    elif isinstance(value, str) and contains_semantic_price_signal(value):
        leaks.append(path)
    return tuple(dict.fromkeys(leaks))


def contains_semantic_price_signal(value: str) -> bool:
    compact = " ".join(value.split())
    for clause in _NON_QUOTE_CLAUSES:
        compact = clause.sub(" ", compact)
    return any(pattern.search(compact) is not None for pattern in _SEMANTIC_PRICE_PATTERNS)


def _is_price_key(key: object) -> bool:
    normalized = normalize_key(key)
    if normalized in SAFE_KEY_EXCEPTIONS:
        return False
    if any(fragment in normalized for fragment in PRICE_KEY_FRAGMENTS):
        return True
    raw_key = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(key)).lower()
    tokens = re.findall(r"[a-z0-9]+", raw_key)
    return any(fragment in tokens for fragment in _SHORT_PRICE_KEYS)


def assert_price_blind(value: object) -> None:
    leaks = find_price_leaks(value)
    if leaks:
        formatted = ", ".join(leaks)
        raise PriceLeakageError(
            f"price-bearing fields or text are not allowed in blind context: {formatted}"
        )


def redact_price_fields(value: object) -> JsonValue:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if isinstance(value, Mapping):
        redacted: dict[str, JsonValue] = {}
        for key, child in value.items():
            if _is_price_key(key):
                continue
            redacted[str(key)] = redact_price_fields(child)
        return redacted
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [redact_price_fields(child) for child in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)
