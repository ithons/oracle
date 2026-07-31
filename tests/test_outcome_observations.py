from __future__ import annotations

from collections.abc import Callable
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import httpx
import pytest

from oracle.evaluation.outcome_observations import (
    KalshiOutcomeObservationProvider,
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeFetchStatus,
    OutcomeObservationDraft,
    OutcomeObservationIssue,
    OutcomeProvider,
    validate_outcome_observation,
)

_TICKER = "KXABC-26DEC31-T1"
_ATTEMPTED_AT = datetime(2026, 1, 2, 0, 1, tzinfo=UTC)
_FETCHED_AT = datetime(2026, 1, 2, 0, 2, tzinfo=UTC)


@pytest.mark.parametrize(
    ("tier", "expected_path"),
    [
        (OutcomeEndpointTier.LIVE, f"/trade-api/v2/markets/{_TICKER}"),
        (
            OutcomeEndpointTier.HISTORICAL,
            f"/trade-api/v2/historical/markets/{_TICKER}",
        ),
    ],
)
async def test_kalshi_provider_uses_exactly_one_explicit_endpoint(
    tier: OutcomeEndpointTier,
    expected_path: str,
) -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "market": {
                    "ticker": _TICKER,
                    "status": "finalized",
                    "result": "yes",
                    "settlement_ts": "2026-01-02T00:00:00Z",
                }
            },
        )

    provider = KalshiOutcomeObservationProvider(
        "https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        clock=_clock(_ATTEMPTED_AT, _FETCHED_AT),
    )

    result = await provider.observe_outcome(_TICKER, endpoint_tier=tier)

    assert calls == [expected_path]
    assert result.disposition is OutcomeDisposition.ACCEPTED
    assert result.outcome is True
    assert result.requested_ticker == _TICKER
    assert result.payload_ticker == _TICKER
    assert result.provider is OutcomeProvider.KALSHI
    assert result.endpoint_tier is tier
    assert result.attempted_at == _ATTEMPTED_AT
    assert result.fetched_at == _FETCHED_AT
    assert result.http_status_code == 200
    assert result.fetch_status is OutcomeFetchStatus.FETCHED
    assert result.provider_status == "finalized"
    assert result.observed_result == "yes"
    assert result.resolved_at == datetime(2026, 1, 2, tzinfo=UTC)
    assert result.issue is None
    with pytest.raises(FrozenInstanceError):
        result.outcome = False  # type: ignore[misc]


async def test_kalshi_provider_retains_not_found_response() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(404, json={"error": "market not found"})

    result = await KalshiOutcomeObservationProvider(
        "https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        clock=_clock(_ATTEMPTED_AT, _FETCHED_AT),
    ).observe_outcome(_TICKER, endpoint_tier=OutcomeEndpointTier.LIVE)

    assert calls == 1
    assert result.disposition is OutcomeDisposition.NOT_FOUND
    assert result.fetch_status is OutcomeFetchStatus.NOT_FOUND
    assert result.http_status_code == 404
    assert result.raw_payload == {"error": "market not found"}
    assert result.issue is OutcomeObservationIssue.NOT_FOUND


@pytest.mark.parametrize(
    ("response", "fetch_status", "disposition", "issue", "raw_payload"),
    [
        (
            httpx.Response(503, json={"error": "unavailable"}),
            OutcomeFetchStatus.HTTP_ERROR,
            OutcomeDisposition.FETCH_FAILED,
            OutcomeObservationIssue.HTTP_ERROR,
            {"error": "unavailable"},
        ),
        (
            httpx.Response(200, text="not-json"),
            OutcomeFetchStatus.FETCHED,
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.INVALID_PAYLOAD,
            "not-json",
        ),
    ],
)
async def test_kalshi_provider_retains_http_and_malformed_responses(
    response: httpx.Response,
    fetch_status: OutcomeFetchStatus,
    disposition: OutcomeDisposition,
    issue: OutcomeObservationIssue,
    raw_payload: object,
) -> None:
    result = await KalshiOutcomeObservationProvider(
        "https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(lambda _: response),
        clock=_clock(_ATTEMPTED_AT, _FETCHED_AT),
    ).observe_outcome(_TICKER, endpoint_tier=OutcomeEndpointTier.LIVE)

    assert result.fetch_status is fetch_status
    assert result.disposition is disposition
    assert result.issue is issue
    assert result.raw_payload == raw_payload


async def test_kalshi_provider_retains_transport_failure() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("offline", request=request)

    result = await KalshiOutcomeObservationProvider(
        "https://kalshi.test/trade-api/v2",
        transport=httpx.MockTransport(handler),
        clock=_clock(_ATTEMPTED_AT),
    ).observe_outcome(_TICKER, endpoint_tier=OutcomeEndpointTier.HISTORICAL)

    assert calls == 1
    assert result.disposition is OutcomeDisposition.FETCH_FAILED
    assert result.fetch_status is OutcomeFetchStatus.FETCH_ERROR
    assert result.http_status_code is None
    assert result.fetched_at is None
    assert result.raw_payload is None
    assert result.issue is OutcomeObservationIssue.FETCH_ERROR


@pytest.mark.parametrize(
    ("updates", "disposition", "issue"),
    [
        (
            {"payload_ticker": "OTHER"},
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.TICKER_MISMATCH,
        ),
        (
            {"provider_status": "determined"},
            OutcomeDisposition.UNRESOLVED,
            OutcomeObservationIssue.NOT_FINALIZED,
        ),
        (
            {"provider_status": " finalized "},
            OutcomeDisposition.UNRESOLVED,
            OutcomeObservationIssue.NOT_FINALIZED,
        ),
        (
            {"observed_result": "YES"},
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.INVALID_RESULT,
        ),
        (
            {"observed_result": " yes "},
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.INVALID_RESULT,
        ),
        (
            {"resolved_at": datetime(2026, 1, 2)},
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.INVALID_SETTLEMENT_TIME,
        ),
        (
            {"resolved_at": datetime(2026, 1, 2, 0, 3, tzinfo=UTC)},
            OutcomeDisposition.REJECTED,
            OutcomeObservationIssue.SETTLEMENT_AFTER_FETCH,
        ),
    ],
)
def test_validation_rejects_inexact_or_chronologically_invalid_truth(
    updates: dict[str, object],
    disposition: OutcomeDisposition,
    issue: OutcomeObservationIssue,
) -> None:
    values: dict[str, object] = {
        "requested_ticker": _TICKER,
        "payload_ticker": _TICKER,
        "provider": OutcomeProvider.KALSHI,
        "endpoint_tier": OutcomeEndpointTier.HISTORICAL,
        "attempted_at": _ATTEMPTED_AT,
        "fetched_at": _FETCHED_AT,
        "http_status_code": 200,
        "fetch_status": OutcomeFetchStatus.FETCHED,
        "provider_status": "finalized",
        "observed_result": "no",
        "resolved_at": datetime(2026, 1, 2, tzinfo=UTC),
        "raw_payload": {"market": {"ticker": _TICKER}},
        "issue": None,
    }
    values.update(updates)

    result = validate_outcome_observation(OutcomeObservationDraft(**values))  # type: ignore[arg-type]

    assert result.disposition is disposition
    assert result.issue is issue
    assert result.outcome is None


def _clock(*times: datetime) -> Callable[[], datetime]:
    values = iter(times)
    return lambda: next(values)
