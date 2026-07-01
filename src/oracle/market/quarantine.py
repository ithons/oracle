from __future__ import annotations

from collections.abc import Mapping, Sequence

from pydantic import BaseModel

from oracle.core.types import JsonValue


class PriceLeakageError(ValueError):
    pass


PRICE_KEY_FRAGMENTS = (
    "ask",
    "bid",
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

SAFE_KEY_EXCEPTIONS = {
    "expectedexpirationtime",
}


def normalize_key(key: object) -> str:
    return "".join(char for char in str(key).lower() if char.isalnum())


def find_price_leaks(value: object, path: str = "$") -> tuple[str, ...]:
    leaks: list[str] = []
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if isinstance(value, Mapping):
        for key, child in value.items():
            normalized = normalize_key(key)
            child_path = f"{path}.{key}"
            if normalized not in SAFE_KEY_EXCEPTIONS and any(
                fragment in normalized for fragment in PRICE_KEY_FRAGMENTS
            ):
                leaks.append(child_path)
            leaks.extend(find_price_leaks(child, child_path))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for index, child in enumerate(value):
            leaks.extend(find_price_leaks(child, f"{path}[{index}]"))
    return tuple(leaks)


def assert_price_blind(value: object) -> None:
    leaks = find_price_leaks(value)
    if leaks:
        formatted = ", ".join(leaks)
        raise PriceLeakageError(
            f"price-bearing fields are not allowed in blind context: {formatted}"
        )


def redact_price_fields(value: object) -> JsonValue:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    if isinstance(value, Mapping):
        redacted: dict[str, JsonValue] = {}
        for key, child in value.items():
            normalized = normalize_key(key)
            if normalized not in SAFE_KEY_EXCEPTIONS and any(
                fragment in normalized for fragment in PRICE_KEY_FRAGMENTS
            ):
                continue
            redacted[str(key)] = redact_price_fields(child)
        return redacted
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return [redact_price_fields(child) for child in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)
