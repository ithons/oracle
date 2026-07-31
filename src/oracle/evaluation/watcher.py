from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.types import JsonValue, OracleModel
from oracle.evaluation.schemas import MarketOutcome
from oracle.market.kalshi_client import KalshiClient, KalshiClientError
from oracle.market.schemas import MarketStatus
from oracle.persistence.repositories import EvaluationRepository
from oracle.persistence.session import session_scope


class MarketOutcomeProvider(Protocol):
    async def get_outcome(self, market_ticker: str) -> MarketOutcome | None:
        raise NotImplementedError


class OutcomeWatchResult(OracleModel):
    checked_runs: int
    resolved_markets: tuple[str, ...]
    unresolved_markets: tuple[str, ...]
    evaluated_runs: int
    evaluations_written: int
    policy_evaluations_written: int


async def watch_resolved_outcomes(
    session_factory: sessionmaker[Session],
    provider: MarketOutcomeProvider,
    *,
    limit: int = 100,
) -> OutcomeWatchResult:
    with session_scope(session_factory) as session:
        candidates = EvaluationRepository(session).list_completed_runs(limit=limit)

    outcome_cache: dict[str, MarketOutcome | None] = {}
    resolved_markets: set[str] = set()
    unresolved_markets: set[str] = set()
    evaluated_runs = 0
    evaluations_written = 0
    policy_evaluations_written = 0
    for candidate in candidates:
        if candidate.market_ticker not in outcome_cache:
            outcome_cache[candidate.market_ticker] = await provider.get_outcome(
                candidate.market_ticker
            )
        outcome = outcome_cache[candidate.market_ticker]
        if outcome is None:
            unresolved_markets.add(candidate.market_ticker)
            continue
        if outcome.market_ticker != candidate.market_ticker:
            raise ValueError(
                f"provider returned outcome for {outcome.market_ticker}, "
                f"expected {candidate.market_ticker}"
            )
        resolved_markets.add(candidate.market_ticker)
        with session_scope(session_factory) as session:
            repository = EvaluationRepository(session)
            repository.save_outcome(outcome)
            evaluations = repository.evaluate_run(candidate.run_id)
            policy_evaluations = repository.list_policy_evaluations(
                run_id=candidate.run_id,
            )
        evaluated_runs += 1
        evaluations_written += len(evaluations)
        policy_evaluations_written += len(policy_evaluations)

    return OutcomeWatchResult(
        checked_runs=len(candidates),
        resolved_markets=tuple(sorted(resolved_markets)),
        unresolved_markets=tuple(sorted(unresolved_markets)),
        evaluated_runs=evaluated_runs,
        evaluations_written=evaluations_written,
        policy_evaluations_written=policy_evaluations_written,
    )


class KalshiOutcomeProvider:
    def __init__(self, client: KalshiClient) -> None:
        self._client = client

    async def get_outcome(self, market_ticker: str) -> MarketOutcome | None:
        payload = await self._market_payload(market_ticker)
        if payload is None:
            return None
        market_payload = payload.get("market", payload)
        if not isinstance(market_payload, dict):
            return None
        market_payload_json = market_payload
        if market_payload_json.get("status") != MarketStatus.FINALIZED.value:
            return None
        resolved_at = _settlement_timestamp(market_payload_json)
        if resolved_at is None:
            return None
        outcome = _parse_outcome(market_payload_json)
        if outcome is None:
            return None
        return MarketOutcome(
            market_ticker=market_ticker,
            resolved_at=resolved_at,
            outcome=outcome,
            settlement_payload=_json_object(market_payload_json),
        )

    async def _market_payload(self, market_ticker: str) -> dict[str, JsonValue] | None:
        try:
            return await self._client.get_live_market_payload(market_ticker)
        except KalshiClientError as exc:
            if exc.status_code != 404:
                raise
        try:
            return await self._client.get_historical_market_payload(market_ticker)
        except KalshiClientError as exc:
            if exc.status_code == 404:
                return None
            raise


def _parse_outcome(payload: Mapping[str, JsonValue]) -> bool | None:
    value = payload.get("result")
    if not isinstance(value, str):
        return None
    normalized = value.strip().lower()
    if normalized == "yes":
        return True
    if normalized == "no":
        return False
    return None


def _settlement_timestamp(payload: Mapping[str, JsonValue]) -> datetime | None:
    value = payload.get("settlement_ts")
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return timestamp if timestamp.utcoffset() is not None else None


def _json_object(payload: Mapping[str, JsonValue]) -> dict[str, JsonValue]:
    return dict(payload)
