from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, OracleModel, StageStatus
from oracle.evaluation.outcome_observations import (
    OutcomeDisposition,
    OutcomeEndpointTier,
    OutcomeEvidenceIntegrityError,
    OutcomeFetchStatus,
    OutcomeObservationProvider,
    OutcomeObservationResult,
    validate_outcome_evidence,
)
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.repositories import (
    ArtifactRepository,
    EvaluationRepository,
    OutcomeObservationInput,
    OutcomeObservationRecord,
    OutcomeRepository,
)
from oracle.persistence.session import session_scope


class OutcomeSyncProgressSink(Protocol):
    def emit(
        self,
        *,
        stage: str,
        status: StageStatus,
        payload: dict[str, JsonValue],
    ) -> None:
        raise NotImplementedError


class OutcomeSyncFailure(OracleModel):
    market_ticker: str
    step: str
    error_type: str
    run_id: str | None = None


class OutcomeSyncSummary(OracleModel):
    selected_markets: int
    local_repairs_selected: int
    provider_candidates_selected: int
    provider_requests: int
    observations_persisted: int
    outcomes_accepted: int
    evaluated_runs: int
    forecast_evaluations: int
    policy_evaluations: int
    resolved_markets: tuple[str, ...]
    unresolved_markets: tuple[str, ...]
    debt_markets: tuple[str, ...]
    failures: tuple[OutcomeSyncFailure, ...]


class OutcomeSyncPartialError(RuntimeError):
    def __init__(self, summary: OutcomeSyncSummary) -> None:
        self.summary = summary
        super().__init__(
            f"Outcome synchronization failed for {len(summary.failures)} work item(s)."
        )


@dataclass(slots=True)
class _Accumulator:
    selected_markets: int = 0
    local_repairs_selected: int = 0
    provider_candidates_selected: int = 0
    provider_requests: int = 0
    observations_persisted: int = 0
    outcomes_accepted: int = 0
    evaluated_runs: int = 0
    forecast_evaluations: int = 0
    policy_evaluations: int = 0
    resolved_markets: set[str] = field(default_factory=set)
    unresolved_markets: set[str] = field(default_factory=set)
    debt_markets: set[str] = field(default_factory=set)
    failures: list[OutcomeSyncFailure] = field(default_factory=list)

    def summary(self) -> OutcomeSyncSummary:
        return OutcomeSyncSummary(
            selected_markets=self.selected_markets,
            local_repairs_selected=self.local_repairs_selected,
            provider_candidates_selected=self.provider_candidates_selected,
            provider_requests=self.provider_requests,
            observations_persisted=self.observations_persisted,
            outcomes_accepted=self.outcomes_accepted,
            evaluated_runs=self.evaluated_runs,
            forecast_evaluations=self.forecast_evaluations,
            policy_evaluations=self.policy_evaluations,
            resolved_markets=tuple(sorted(self.resolved_markets)),
            unresolved_markets=tuple(sorted(self.unresolved_markets)),
            debt_markets=tuple(sorted(self.debt_markets)),
            failures=tuple(self.failures),
        )


@dataclass(frozen=True, slots=True)
class _SelectedWork:
    market_ticker: str
    kind: str
    observation: OutcomeObservationRecord | None = None
    endpoint_tier: OutcomeEndpointTier | None = None


@dataclass(frozen=True, slots=True)
class _RunEvaluationFailure:
    run_id: str
    error: Exception


@dataclass(frozen=True, slots=True)
class _MarketEvaluationAttempt:
    evaluated_runs: int
    evaluated_run_ids: tuple[str, ...]
    forecast_evaluations: int
    policy_evaluations: int
    failures: tuple[_RunEvaluationFailure, ...]


class OutcomeSyncService:
    """Stores provider observations without coupling acceptance to scoring."""

    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        provider: OutcomeObservationProvider,
        blob_store: BlobStore,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._provider = provider
        self._blob_store = blob_store
        self._clock = clock

    async def synchronize(
        self,
        *,
        operation_id: str,
        limit: int = 100,
        progress: OutcomeSyncProgressSink | None = None,
    ) -> OutcomeSyncSummary:
        if not 1 <= limit <= 100:
            raise ValueError("outcome sync limit must be from 1 through 100")

        _emit(progress, "outcome_selection", StageStatus.RUNNING, {"limit": limit})
        work = self._select_work(limit)
        local_repairs = sum(item.kind != "provider" for item in work)
        provider_candidates = sum(item.kind == "provider" for item in work)
        accumulator = _Accumulator(
            selected_markets=len(work),
            local_repairs_selected=local_repairs,
            provider_candidates_selected=provider_candidates,
        )
        _emit(
            progress,
            "outcome_selection",
            StageStatus.COMPLETED,
            {
                "selected_markets": len(work),
                "local_repairs_selected": local_repairs,
                "provider_candidates_selected": provider_candidates,
            },
        )

        for item in work:
            await asyncio.sleep(0)
            if item.kind == "pending_acceptance":
                assert item.observation is not None
                accumulator.debt_markets.add(item.market_ticker)
                self._process_pending_observation(
                    item.observation,
                    accumulator=accumulator,
                    progress=progress,
                )
                continue
            if item.kind == "evaluation_debt":
                accumulator.debt_markets.add(item.market_ticker)
                self._process_evaluation_debt(
                    item.market_ticker,
                    accumulator=accumulator,
                    progress=progress,
                )
                continue
            await self._observe_market(
                operation_id=operation_id,
                market_ticker=item.market_ticker,
                endpoint_tier=item.endpoint_tier,
                accumulator=accumulator,
                progress=progress,
            )

        summary = accumulator.summary()
        final_status = StageStatus.FAILED if summary.failures else StageStatus.COMPLETED
        _emit(
            progress,
            "outcome_sync",
            final_status,
            {
                "selected_markets": summary.selected_markets,
                "provider_requests": summary.provider_requests,
                "failures": len(summary.failures),
            },
        )
        if summary.failures:
            raise OutcomeSyncPartialError(summary)
        return summary

    def _select_work(self, limit: int) -> tuple[_SelectedWork, ...]:
        with session_scope(self._session_factory) as session:
            repository = OutcomeRepository(session, self._blob_store)
            pending = repository.list_pending_acceptance_observations(limit=limit)
            debt = repository.list_evaluation_debt_markets(limit=limit)
            candidates = repository.list_sync_candidates(limit=limit)

        repairs: list[_SelectedWork] = []
        seen: set[str] = set()
        for observation in pending:
            if observation.market_ticker in seen:
                continue
            repairs.append(
                _SelectedWork(
                    market_ticker=observation.market_ticker,
                    kind="pending_acceptance",
                    observation=observation,
                )
            )
            seen.add(observation.market_ticker)
        for market_ticker in debt:
            if market_ticker in seen:
                continue
            repairs.append(
                _SelectedWork(
                    market_ticker=market_ticker,
                    kind="evaluation_debt",
                )
            )
            seen.add(market_ticker)
        repairs = repairs[:limit]

        provider_work: list[_SelectedWork] = []
        for candidate in candidates:
            if candidate.market_ticker in seen:
                continue
            provider_work.append(
                _SelectedWork(
                    market_ticker=candidate.market_ticker,
                    kind="provider",
                    endpoint_tier=candidate.endpoint_tier,
                )
            )
        return (*repairs, *provider_work[:limit])

    def _process_pending_observation(
        self,
        observation: OutcomeObservationRecord,
        *,
        accumulator: _Accumulator,
        progress: OutcomeSyncProgressSink | None,
    ) -> None:
        market_ticker = observation.market_ticker
        _emit(
            progress,
            "outcome_acceptance",
            StageStatus.RUNNING,
            {"market_ticker": market_ticker, "source": "persisted_observation"},
        )
        try:
            self._accept_observation(observation)
        except Exception as exc:
            accumulator.failures.append(_failure(market_ticker, "accept", exc))
            _emit(
                progress,
                "outcome_acceptance",
                StageStatus.FAILED,
                {"market_ticker": market_ticker, "error_type": type(exc).__name__},
            )
            return
        accumulator.outcomes_accepted += 1
        accumulator.resolved_markets.add(market_ticker)
        _emit(
            progress,
            "outcome_acceptance",
            StageStatus.COMPLETED,
            {"market_ticker": market_ticker},
        )
        self._process_evaluation_debt(
            market_ticker,
            accumulator=accumulator,
            progress=progress,
        )

    def _process_evaluation_debt(
        self,
        market_ticker: str,
        *,
        accumulator: _Accumulator,
        progress: OutcomeSyncProgressSink | None,
    ) -> None:
        _emit(
            progress,
            "outcome_evaluation",
            StageStatus.RUNNING,
            {"market_ticker": market_ticker},
        )
        try:
            attempt = self._evaluate_accepted_market(market_ticker)
        except Exception as exc:
            accumulator.failures.append(_failure(market_ticker, "evaluate", exc))
            _emit(
                progress,
                "outcome_evaluation",
                StageStatus.FAILED,
                {"market_ticker": market_ticker, "error_type": type(exc).__name__},
            )
            return
        accumulator.evaluated_runs += attempt.evaluated_runs
        accumulator.forecast_evaluations += attempt.forecast_evaluations
        accumulator.policy_evaluations += attempt.policy_evaluations
        accumulator.resolved_markets.add(market_ticker)
        if attempt.failures:
            for failure in attempt.failures:
                accumulator.failures.append(
                    _failure(
                        market_ticker,
                        "evaluate",
                        failure.error,
                        run_id=failure.run_id,
                    )
                )
            first = attempt.failures[0]
            failed_run_ids: list[JsonValue] = [
                failure.run_id for failure in attempt.failures
            ]
            evaluated_run_ids: list[JsonValue] = list(attempt.evaluated_run_ids)
            _emit(
                progress,
                "outcome_evaluation",
                StageStatus.FAILED,
                {
                    "market_ticker": market_ticker,
                    "evaluated_runs": attempt.evaluated_runs,
                    "failed_runs": len(attempt.failures),
                    "evaluated_run_ids": evaluated_run_ids,
                    "run_id": first.run_id,
                    "failed_run_ids": failed_run_ids,
                    "error_type": type(first.error).__name__,
                },
            )
            return
        completed_run_ids: list[JsonValue] = list(attempt.evaluated_run_ids)
        _emit(
            progress,
            "outcome_evaluation",
            StageStatus.COMPLETED,
            {
                "market_ticker": market_ticker,
                "evaluated_runs": attempt.evaluated_runs,
                "evaluated_run_ids": completed_run_ids,
            },
        )

    async def _observe_market(
        self,
        *,
        operation_id: str,
        market_ticker: str,
        endpoint_tier: OutcomeEndpointTier | None,
        accumulator: _Accumulator,
        progress: OutcomeSyncProgressSink | None,
    ) -> None:
        _emit(
            progress,
            "outcome_observation",
            StageStatus.RUNNING,
            {"market_ticker": market_ticker, "endpoint_tier": str(endpoint_tier)},
        )
        accumulator.provider_requests += 1
        try:
            if endpoint_tier is None:
                raise ValueError("provider outcome work requires an endpoint tier")
            observation = await self._provider.observe_outcome(
                market_ticker,
                endpoint_tier=endpoint_tier,
            )
            if observation.requested_ticker != market_ticker:
                raise ValueError("outcome provider returned an observation for a different market")
            if observation.endpoint_tier is not endpoint_tier:
                raise ValueError(
                    "outcome provider returned an observation from a different endpoint tier"
                )
            stored = self._persist_observation(
                operation_id=operation_id,
                observation=observation,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            accumulator.failures.append(_failure(market_ticker, "observe", exc))
            _emit(
                progress,
                "outcome_observation",
                StageStatus.FAILED,
                {"market_ticker": market_ticker, "error_type": type(exc).__name__},
            )
            return

        accumulator.observations_persisted += 1
        _emit(
            progress,
            "outcome_observation",
            StageStatus.COMPLETED,
            {
                "market_ticker": market_ticker,
                "disposition": stored.disposition.value,
            },
        )
        if stored.disposition is not OutcomeDisposition.ACCEPTED:
            accumulator.unresolved_markets.add(market_ticker)
            return
        self._process_pending_observation(
            stored,
            accumulator=accumulator,
            progress=progress,
        )

    def _persist_observation(
        self,
        *,
        operation_id: str,
        observation: OutcomeObservationResult,
    ) -> OutcomeObservationRecord:
        canonical = validate_outcome_evidence(observation)
        artifact_hash: str | None = None
        if canonical.fetch_status is not OutcomeFetchStatus.FETCH_ERROR:
            artifact_hash = self._blob_store.put_json(canonical.raw_payload)

        observation_input = OutcomeObservationInput(
            observation_id=_observation_id(operation_id, canonical.requested_ticker),
            operation_id=operation_id,
            market_ticker=canonical.requested_ticker,
            payload_ticker=canonical.payload_ticker,
            provider=canonical.provider,
            endpoint_tier=canonical.endpoint_tier,
            attempted_at=canonical.attempted_at,
            fetched_at=canonical.fetched_at,
            http_status=canonical.http_status_code,
            fetch_status=canonical.fetch_status,
            provider_status=canonical.provider_status,
            observed_outcome=canonical.outcome,
            provider_resolved_at=_aware_or_none(canonical.resolved_at),
            payload_artifact_hash=artifact_hash,
            disposition=canonical.disposition,
            issue=canonical.issue,
        )
        with session_scope(self._session_factory) as session:
            if artifact_hash is not None:
                ArtifactRepository(session, self._blob_store).register_blob(
                    artifact_hash,
                    content_type="application/json",
                    created_at=canonical.fetched_at or canonical.attempted_at,
                )
            return OutcomeRepository(session).append_observation(observation_input)

    def _accept_observation(
        self,
        observation: OutcomeObservationRecord,
    ) -> None:
        with session_scope(self._session_factory) as session:
            repository = OutcomeRepository(session, self._blob_store)
            current = repository.get_observation(observation.observation_id)
            if current is None:
                raise OutcomeEvidenceIntegrityError(
                    f"outcome observation {observation.observation_id!r} no longer exists"
                )
            if current.market_ticker != observation.market_ticker:
                raise OutcomeEvidenceIntegrityError(
                    "selected outcome observation changed markets before acceptance"
                )
            repository.verify_observation_evidence(current.observation_id)
            repository.accept_outcome(
                current.observation_id,
                market_ticker=current.market_ticker,
                accepted_at=self._clock(),
            )

    def _evaluate_accepted_market(self, market_ticker: str) -> _MarketEvaluationAttempt:
        with session_scope(self._session_factory) as session:
            repository = OutcomeRepository(session, self._blob_store)
            self._verify_accepted_outcome(repository, market_ticker)
            run_ids = tuple(
                candidate.run_id
                for candidate in repository.list_evaluation_debt_runs(market_ticker)
            )

        evaluated_at = self._clock()
        evaluated_runs = 0
        evaluated_run_ids: list[str] = []
        forecast_evaluations = 0
        policy_evaluations = 0
        failures: list[_RunEvaluationFailure] = []
        for run_id in run_ids:
            try:
                with session_scope(self._session_factory) as session:
                    self._verify_accepted_outcome(
                        OutcomeRepository(session, self._blob_store),
                        market_ticker,
                    )
                    result = EvaluationRepository(session).evaluate_accepted_run(
                        run_id,
                        evaluated_at=evaluated_at,
                        expected_market_ticker=market_ticker,
                    )
            except Exception as exc:
                failures.append(_RunEvaluationFailure(run_id=run_id, error=exc))
                continue
            evaluated_runs += 1
            evaluated_run_ids.append(run_id)
            forecast_evaluations += result.forecast_evaluation_count
            policy_evaluations += result.policy_evaluation_count
        return _MarketEvaluationAttempt(
            evaluated_runs=evaluated_runs,
            evaluated_run_ids=tuple(evaluated_run_ids),
            forecast_evaluations=forecast_evaluations,
            policy_evaluations=policy_evaluations,
            failures=tuple(failures),
        )

    @staticmethod
    def _verify_accepted_outcome(
        repository: OutcomeRepository,
        market_ticker: str,
    ) -> None:
        accepted = repository.get_accepted_outcome(market_ticker)
        if accepted is None:
            raise ValueError(f"market {market_ticker!r} has no accepted outcome")
        observation = repository.get_observation(accepted.accepted_observation_id)
        if observation is None:
            raise OutcomeEvidenceIntegrityError(
                "accepted outcome refers to a missing observation"
            )
        repository.verify_observation_evidence(observation.observation_id)
        if (
            observation.market_ticker != accepted.market_ticker
            or observation.observed_outcome != accepted.outcome
            or observation.provider_resolved_at != accepted.resolved_at
        ):
            raise OutcomeEvidenceIntegrityError(
                "accepted outcome disagrees with its verified observation"
            )


def _observation_id(operation_id: str, market_ticker: str) -> str:
    digest = sha256_json(
        {
            "operation_id": operation_id,
            "market_ticker": market_ticker,
        }
    )
    return f"outcome_observation:{digest}"


def _emit(
    sink: OutcomeSyncProgressSink | None,
    stage: str,
    status: StageStatus,
    payload: dict[str, JsonValue],
) -> None:
    if sink is not None:
        sink.emit(stage=stage, status=status, payload=payload)


def _failure(
    market_ticker: str,
    step: str,
    exc: Exception,
    *,
    run_id: str | None = None,
) -> OutcomeSyncFailure:
    return OutcomeSyncFailure(
        market_ticker=market_ticker,
        step=step,
        error_type=type(exc).__name__,
        run_id=run_id,
    )


def _aware_or_none(value: datetime | None) -> datetime | None:
    if value is None or value.utcoffset() is None:
        return None
    return value
