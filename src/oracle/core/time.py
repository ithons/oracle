from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    return datetime.now(UTC)


def normalize_utc(value: datetime) -> datetime:
    """Restore UTC lost by SQLite, or convert an aware timestamp to UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def utc_iso(value: datetime) -> str:
    return normalize_utc(value).isoformat()


def utc_iso_or_none(value: datetime | None) -> str | None:
    return utc_iso(value) if value is not None else None
