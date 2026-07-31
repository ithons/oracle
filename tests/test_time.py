from datetime import UTC, datetime, timedelta, timezone

from oracle.core.time import normalize_utc, utc_iso, utc_iso_or_none


def test_normalize_utc_restores_sqlite_naive_values() -> None:
    stored = datetime(2026, 7, 31, 16, 30, 45, 123456)

    normalized = normalize_utc(stored)

    assert normalized == datetime(2026, 7, 31, 16, 30, 45, 123456, tzinfo=UTC)
    assert utc_iso(stored) == "2026-07-31T16:30:45.123456+00:00"


def test_normalize_utc_converts_aware_offsets_and_preserves_none() -> None:
    eastern = timezone(-timedelta(hours=4))
    value = datetime(2026, 7, 31, 12, 30, tzinfo=eastern)

    assert normalize_utc(value) == datetime(2026, 7, 31, 16, 30, tzinfo=UTC)
    assert utc_iso(value) == "2026-07-31T16:30:00+00:00"
    assert utc_iso_or_none(None) is None
