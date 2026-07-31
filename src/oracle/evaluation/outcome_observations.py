from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Protocol, cast
from urllib.parse import quote

import httpx

from oracle.core.time import utc_now
from oracle.core.types import JsonValue


class OutcomeProvider(StrEnum):
    KALSHI = "kalshi"


class OutcomeEndpointTier(StrEnum):
    LIVE = "live"
    HISTORICAL = "historical"


class OutcomeFetchStatus(StrEnum):
    FETCHED = "fetched"
    NOT_FOUND = "not_found"
    HTTP_ERROR = "http_error"
    FETCH_ERROR = "fetch_error"


class OutcomeDisposition(StrEnum):
    ACCEPTED = "accepted"
    UNRESOLVED = "unresolved"
    NOT_FOUND = "not_found"
    REJECTED = "rejected"
    FETCH_FAILED = "fetch_failed"


class OutcomeObservationIssue(StrEnum):
    NOT_FOUND = "not_found"
    HTTP_ERROR = "http_error"
    FETCH_ERROR = "fetch_error"
    INVALID_PAYLOAD = "invalid_payload"
    TICKER_MISMATCH = "ticker_mismatch"
    NOT_FINALIZED = "not_finalized"
    INVALID_RESULT = "invalid_result"
    INVALID_SETTLEMENT_TIME = "invalid_settlement_time"
    SETTLEMENT_AFTER_FETCH = "settlement_after_fetch"


class OutcomeEvidenceIntegrityError(ValueError):
    """Raised when derived outcome state disagrees with its raw evidence."""


@dataclass(frozen=True, slots=True, kw_only=True)
class OutcomeObservationDraft:
    requested_ticker: str
    payload_ticker: str | None
    provider: OutcomeProvider
    endpoint_tier: OutcomeEndpointTier
    attempted_at: datetime
    fetched_at: datetime | None
    http_status_code: int | None
    fetch_status: OutcomeFetchStatus
    provider_status: str | None
    observed_result: str | None
    resolved_at: datetime | None
    raw_payload: JsonValue
    issue: OutcomeObservationIssue | None


@dataclass(frozen=True, slots=True, kw_only=True)
class OutcomeObservationResult(OutcomeObservationDraft):
    disposition: OutcomeDisposition
    outcome: bool | None


class OutcomeObservationProvider(Protocol):
    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        raise NotImplementedError


class KalshiOutcomeObservationProvider:
    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout_seconds = timeout_seconds
        self._transport = transport
        self._clock = clock

    async def observe_outcome(
        self,
        market_ticker: str,
        *,
        endpoint_tier: OutcomeEndpointTier,
    ) -> OutcomeObservationResult:
        attempted_at = self._clock()
        encoded_ticker = quote(market_ticker, safe="")
        path = _market_path(encoded_ticker, endpoint_tier)
        url = f"{self._base_url}{path}"
        try:
            async with httpx.AsyncClient(
                timeout=self._timeout_seconds,
                transport=self._transport,
                follow_redirects=False,
                trust_env=False,
            ) as client:
                response = await client.get(url)
        except httpx.HTTPError:
            return canonical_outcome_observation(
                requested_ticker=market_ticker,
                provider=OutcomeProvider.KALSHI,
                endpoint_tier=endpoint_tier,
                attempted_at=attempted_at,
                fetched_at=None,
                http_status_code=None,
                fetch_status=OutcomeFetchStatus.FETCH_ERROR,
                raw_payload=None,
            )

        fetched_at = self._clock()
        raw_payload = _response_payload(response)
        fetch_status, _ = _response_status(response.status_code)
        return canonical_outcome_observation(
            requested_ticker=market_ticker,
            provider=OutcomeProvider.KALSHI,
            endpoint_tier=endpoint_tier,
            attempted_at=attempted_at,
            fetched_at=fetched_at,
            http_status_code=response.status_code,
            fetch_status=fetch_status,
            raw_payload=raw_payload,
        )


def canonical_outcome_observation(
    *,
    requested_ticker: str,
    provider: OutcomeProvider,
    endpoint_tier: OutcomeEndpointTier,
    attempted_at: datetime,
    fetched_at: datetime | None,
    http_status_code: int | None,
    fetch_status: OutcomeFetchStatus,
    raw_payload: JsonValue,
) -> OutcomeObservationResult:
    if provider is not OutcomeProvider.KALSHI:
        raise OutcomeEvidenceIntegrityError(f"unsupported outcome provider: {provider!r}")
    market_payload = _market_payload(raw_payload)
    return validate_outcome_observation(
        OutcomeObservationDraft(
            requested_ticker=requested_ticker,
            payload_ticker=_string_field(market_payload, "ticker"),
            provider=provider,
            endpoint_tier=endpoint_tier,
            attempted_at=attempted_at,
            fetched_at=fetched_at,
            http_status_code=http_status_code,
            fetch_status=fetch_status,
            provider_status=_string_field(market_payload, "status"),
            observed_result=_string_field(market_payload, "result"),
            resolved_at=_datetime_field(market_payload, "settlement_ts"),
            raw_payload=raw_payload,
            issue=None,
        )
    )


def validate_outcome_evidence(
    observation: OutcomeObservationResult,
) -> OutcomeObservationResult:
    canonical = canonical_outcome_observation(
        requested_ticker=observation.requested_ticker,
        provider=observation.provider,
        endpoint_tier=observation.endpoint_tier,
        attempted_at=observation.attempted_at,
        fetched_at=observation.fetched_at,
        http_status_code=observation.http_status_code,
        fetch_status=observation.fetch_status,
        raw_payload=observation.raw_payload,
    )
    derived_fields = (
        "payload_ticker",
        "provider_status",
        "observed_result",
        "resolved_at",
        "issue",
        "disposition",
        "outcome",
    )
    mismatches = tuple(
        field
        for field in derived_fields
        if getattr(observation, field) != getattr(canonical, field)
    )
    if mismatches:
        raise OutcomeEvidenceIntegrityError(
            "outcome observation columns disagree with raw evidence: " + ", ".join(mismatches)
        )
    return canonical


def validate_outcome_observation(
    draft: OutcomeObservationDraft,
) -> OutcomeObservationResult:
    if draft.fetch_status is OutcomeFetchStatus.NOT_FOUND:
        return _result(
            draft,
            disposition=OutcomeDisposition.NOT_FOUND,
            issue=OutcomeObservationIssue.NOT_FOUND,
        )
    if draft.fetch_status in {
        OutcomeFetchStatus.HTTP_ERROR,
        OutcomeFetchStatus.FETCH_ERROR,
    }:
        issue = (
            OutcomeObservationIssue.HTTP_ERROR
            if draft.fetch_status is OutcomeFetchStatus.HTTP_ERROR
            else OutcomeObservationIssue.FETCH_ERROR
        )
        return _result(
            draft,
            disposition=OutcomeDisposition.FETCH_FAILED,
            issue=issue,
        )
    if not isinstance(draft.raw_payload, dict) or draft.payload_ticker is None:
        return _result(
            draft,
            disposition=OutcomeDisposition.REJECTED,
            issue=OutcomeObservationIssue.INVALID_PAYLOAD,
        )
    if draft.payload_ticker != draft.requested_ticker:
        return _result(
            draft,
            disposition=OutcomeDisposition.REJECTED,
            issue=OutcomeObservationIssue.TICKER_MISMATCH,
        )
    if draft.provider_status != "finalized":
        return _result(
            draft,
            disposition=OutcomeDisposition.UNRESOLVED,
            issue=OutcomeObservationIssue.NOT_FINALIZED,
        )
    if draft.observed_result not in {"yes", "no"}:
        return _result(
            draft,
            disposition=OutcomeDisposition.REJECTED,
            issue=OutcomeObservationIssue.INVALID_RESULT,
        )
    if (
        draft.fetched_at is None
        or draft.fetched_at.utcoffset() is None
        or draft.resolved_at is None
        or draft.resolved_at.utcoffset() is None
    ):
        return _result(
            draft,
            disposition=OutcomeDisposition.REJECTED,
            issue=OutcomeObservationIssue.INVALID_SETTLEMENT_TIME,
        )
    if draft.resolved_at > draft.fetched_at:
        return _result(
            draft,
            disposition=OutcomeDisposition.REJECTED,
            issue=OutcomeObservationIssue.SETTLEMENT_AFTER_FETCH,
        )
    return _result(
        draft,
        disposition=OutcomeDisposition.ACCEPTED,
        outcome=draft.observed_result == "yes",
        issue=None,
    )


def _market_path(encoded_ticker: str, endpoint_tier: OutcomeEndpointTier) -> str:
    if endpoint_tier is OutcomeEndpointTier.LIVE:
        return f"/markets/{encoded_ticker}"
    return f"/historical/markets/{encoded_ticker}"


def _response_payload(response: httpx.Response) -> JsonValue:
    try:
        return cast(JsonValue, response.json())
    except ValueError:
        return response.text


def _response_status(
    status_code: int,
) -> tuple[OutcomeFetchStatus, OutcomeObservationIssue | None]:
    if status_code == 404:
        return OutcomeFetchStatus.NOT_FOUND, OutcomeObservationIssue.NOT_FOUND
    if not 200 <= status_code < 300:
        return OutcomeFetchStatus.HTTP_ERROR, OutcomeObservationIssue.HTTP_ERROR
    return OutcomeFetchStatus.FETCHED, None


def _market_payload(raw_payload: JsonValue) -> dict[str, JsonValue] | None:
    if not isinstance(raw_payload, dict):
        return None
    nested = raw_payload.get("market", raw_payload)
    return nested if isinstance(nested, dict) else None


def _string_field(payload: dict[str, JsonValue] | None, field: str) -> str | None:
    if payload is None:
        return None
    value = payload.get(field)
    return value if isinstance(value, str) else None


def _datetime_field(payload: dict[str, JsonValue] | None, field: str) -> datetime | None:
    value = _string_field(payload, field)
    if value is None:
        return None
    normalized = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def _result(
    draft: OutcomeObservationDraft,
    *,
    disposition: OutcomeDisposition,
    issue: OutcomeObservationIssue | None,
    outcome: bool | None = None,
) -> OutcomeObservationResult:
    return OutcomeObservationResult(
        requested_ticker=draft.requested_ticker,
        payload_ticker=draft.payload_ticker,
        provider=draft.provider,
        endpoint_tier=draft.endpoint_tier,
        attempted_at=draft.attempted_at,
        fetched_at=draft.fetched_at,
        http_status_code=draft.http_status_code,
        fetch_status=draft.fetch_status,
        provider_status=draft.provider_status,
        observed_result=draft.observed_result,
        resolved_at=draft.resolved_at,
        raw_payload=draft.raw_payload,
        issue=issue,
        disposition=disposition,
        outcome=outcome,
    )
