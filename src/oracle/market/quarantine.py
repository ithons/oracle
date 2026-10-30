from __future__ import annotations

import re
import unicodedata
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

_PROBABILITY_VALUE = r"(?:100(?:\.0+)?|[0-9]{1,2}(?:\.[0-9]+)?)\s*(?:%|percent\b|pct\b|/\s*100\b)"
# A bare ".62" is a contract quote; the lookbehind keeps "1.62" and "v.2" out.
_CONTRACT_VALUE = r"(?:\$?\s*(?<![\w.,])0?\.\d{1,3}\b|[0-9]{1,3}(?:\.[0-9]+)?\s*(?:¢|cents?\b))"
_PRICE_LIKE_VALUE = rf"(?:{_PROBABILITY_VALUE}|{_CONTRACT_VALUE})"
_MARKET_SIGNAL = (
    r"(?:kalshi|polymarket|predictit|manifold(?:\.markets)?|prediction[ -]market|"
    r"sportsbook|betting\s+odds?|current\s+odds?|"
    r"(?:yes|no)[ _-]*(?:bid|ask|price|contract|share)|"
    r"market[ _-]*(?:probability|implied[ _-]*probability)|"
    r"contract[ _-]*(?:probability|price|chance))"
)
_SPECIFIC_SERIALIZED_PRICE_FIELD = (
    r"(?:yes|no)[ _-]*(?:bid|ask|price)|last[_-]*price|market[_-]*price|"
    r"implied[ _-]*probability|open[ _-]*interest|order[ _-]*book"
)
_PROSE_PRICE_FIELD = r"(?:last|market)[_-]*\s[ _-]*price"
_CONTRACT_SCALE_VALUE = (
    r"(?:\$\s*)?(?:0?\.\d{1,4}\b|1\.0{1,4}\b)|"
    r"\d{1,3}(?:\.\d+)?\s*(?:%|¢|cents?\b|percent\b)"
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


# Prose "last price" / "market price" with any number, as the serialized field
# pattern matched before the underlying-asset carve-out.
_PROSE_PRICE_QUOTE = re.compile(
    rf"\b{_PROSE_PRICE_FIELD}\b(?:\\*[\"']?)?\s*[:=]\s*(?:\\*[\"']?)?"
    r"[+-]?(?P<dollar>\$\s*)?(?P<number>\d[\d,.]*)",
    re.IGNORECASE,
)
_MARKET_SIGNAL_NEARBY = re.compile(rf"\b{_MARKET_SIGNAL}\b", re.IGNORECASE)
_THOUSANDS_FORMATTED = re.compile(r"[1-9]\d{0,2}(?:,\d{3})+(?:\.\d+)?")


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
    """Match the raw text and a normalized copy; a hit in either one is a leak.

    The normalized copy only adds hits: it folds fullwidth digits and letters (NFKC), drops
    invisible format characters and joins letters spelled out one at a time ("K a l s h i").
    The raw text is always matched as is, so normalizing can never hide a quote.
    """
    compact = " ".join(value.split())
    normalized = _normalized(compact)
    return _signal_in(compact) or (normalized != compact and _signal_in(normalized))


_SPACED_SINGLE_CHARACTERS = re.compile(r"\b\w\b(?:\s+\w\b)+")


def _normalized(compact: str) -> str:
    folded = "".join(
        char
        for char in unicodedata.normalize("NFKC", compact)
        if unicodedata.category(char) != "Cf"
    )
    folded = " ".join(folded.split())
    return _SPACED_SINGLE_CHARACTERS.sub(lambda match: "".join(match[0].split()), folded)


def _signal_in(compact: str) -> bool:
    if any(pattern.search(compact) is not None for pattern in _SEMANTIC_PRICE_PATTERNS):
        return True
    return any(
        _could_be_contract_quote(match["dollar"], match["number"])
        or _MARKET_SIGNAL_NEARBY.search(
            compact,
            max(match.start() - 80, 0),
            match.end() + 80,
        )
        is not None
        for match in _PROSE_PRICE_QUOTE.finditer(compact)
    )


def _could_be_contract_quote(dollar: str | None, number: str) -> bool:
    """Contracts trade between 0 and 100 cents, or $0 and $1.00.

    A prose quote outside that range ("last price: $67,000") names the underlying
    asset, so it is the only kind exempt from the serialized-field rule.
    """
    digits = number.rstrip(".,")
    if _THOUSANDS_FORMATTED.fullmatch(digits):
        return False
    if "," in digits:
        return True
    try:
        amount = float(digits)
    except ValueError:
        return True
    limit = 1.0 if dollar else 100.0
    return amount <= limit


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
