from __future__ import annotations

import logging
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase, JsonValue
from oracle.market.live_client import UNSUPPORTED_FEE_TYPE
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import (
    AggregationRow,
    ForecastJobRow,
    ForecastRunRow,
    MarketRevealRow,
    ResearchQualityReportRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.recommendation.schemas import MarketReveal
from oracle.research.quality import ResearchQualityStatus
from oracle.trading.fees import FeeType, taker_trade_fee_microdollars
from oracle.trading.schemas import ResearchQualityFloor, StrategyId
from oracle.trading.signals import SignalEdgePolicy, materialize_signal

logger = logging.getLogger(__name__)


class CampaignSignalMaterializer:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def materialize(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        min_research_quality: ResearchQualityFloor = ResearchQualityFloor.PASS,
    ) -> tuple[str, ...]:
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            operation = OperationRepository(session).get_by_idempotency_key(idempotency_key)
            if operation is None or operation.run_id is None:
                raise ValueError("completed campaign job has no linked forecast run")
            if not _research_quality_passed(session, operation.run_id, min_research_quality):
                return ()
            policy = _signal_edge_policy(session, operation.run_id)
            aggregations = {
                row.phase: AggregationResult.model_validate(row.payload)
                for row in session.execute(
                    select(AggregationRow).where(AggregationRow.run_id == operation.run_id)
                ).scalars()
                if row.payload is not None
            }
            reveal_row = session.execute(
                select(MarketRevealRow)
                .where(
                    MarketRevealRow.run_id == operation.run_id,
                    MarketRevealRow.purpose.in_(("decision", "forecast")),
                )
                .order_by(
                    (MarketRevealRow.purpose == "decision").desc(),
                    MarketRevealRow.revealed_at.desc(),
                    MarketRevealRow.id.desc(),
                )
                .limit(1)
            ).scalar_one_or_none()
            if reveal_row is None:
                raise ValueError("completed campaign forecast has no executable quote")
            reveal = MarketReveal.model_validate(reveal_row.payload)
            prices = _executable_prices(reveal)
            if prices is None:
                return ()
            yes_price, no_price = prices
            if not _fee_policy_modeled(reveal):
                logger.warning(
                    "Campaign signals withheld for run %s: fee policy %s is not modeled",
                    operation.run_id,
                    reveal.diagnostics.get("fee_multiplier_source"),
                )
                return ()
            fee_multiplier = Decimal(str(reveal.fee_multiplier))
            # The gate uses the per-contract model fee. A one-contract fill's cent rounding is
            # an order-level cost that allocation and risk price exactly on the real quantity.
            yes_fee = taker_trade_fee_microdollars(yes_price, 100, fee_multiplier)
            no_fee = taker_trade_fee_microdollars(no_price, 100, fee_multiplier)
            quote_reference = sha256_json(reveal.model_dump(mode="json"))
            strategy_phases = (
                (StrategyId.BLIND_AGGREGATE, ForecastPhase.BLIND_REVISION.value),
                (StrategyId.PRICE_AWARE_AGGREGATE, ForecastPhase.MARKET_AWARE.value),
            )
            repository = TradingDecisionRepository(session)
            signal_ids: list[str] = []
            for strategy, phase in strategy_phases:
                aggregation = aggregations.get(phase)
                if aggregation is None:
                    raise ValueError(f"completed campaign forecast has no {phase} aggregate")
                signal = materialize_signal(
                    mandate_id=job.mandate_id,
                    run_id=operation.run_id,
                    strategy=strategy,
                    contract_version_id=job.contract_version_id,
                    quote_reference=quote_reference,
                    aggregation=aggregation,
                    yes_price_units=yes_price,
                    no_price_units=no_price,
                    yes_fee_microdollars=yes_fee,
                    no_fee_microdollars=no_fee,
                    created_at=reveal.revealed_at,
                    policy=policy,
                )
                if signal is not None:
                    repository.save_signal(signal)
                    signal_ids.append(signal.id)
            return tuple(signal_ids)


def _fee_policy_modeled(reveal: MarketReveal) -> bool:
    """Decisions price fees with the same event-aware policy; flat or unknown never trades."""
    fee_type = reveal.diagnostics.get("fee_type")
    return fee_type not in (FeeType.FLAT.value, UNSUPPORTED_FEE_TYPE)


def _executable_prices(reveal: MarketReveal) -> tuple[int, int] | None:
    if reveal.yes_ask is None or reveal.no_ask is None:
        return None
    return round(reveal.yes_ask * 10_000), round(reveal.no_ask * 10_000)


def _research_quality_passed(
    session: Session, run_id: str, floor: ResearchQualityFloor
) -> bool:
    """Campaign signals honor the recommendation engine's data-quality gate.

    A DEGRADED report forces NO_EDGE in recommend(); a campaign run trades it
    only when its mandate explicitly admits DEGRADED research. FAIL never trades.
    """
    report = session.get(ResearchQualityReportRow, run_id)
    if report is None:
        raise ValueError("completed campaign forecast has no research quality report")
    admitted = {ResearchQualityStatus.PASS.value}
    if floor is ResearchQualityFloor.DEGRADED:
        admitted.add(ResearchQualityStatus.DEGRADED.value)
    if report.status in admitted:
        return True
    logger.warning(
        "Campaign signals withheld for run %s: research quality is %s",
        run_id,
        report.status,
    )
    return False


def _signal_edge_policy(session: Session, run_id: str) -> SignalEdgePolicy:
    run = session.get(ForecastRunRow, run_id)
    if run is None:
        raise ValueError(f"unknown forecast run {run_id!r}")
    snapshot = ConfigSnapshotRepository(session).get(run.config_hash)
    if snapshot is None:
        raise ValueError("completed campaign forecast has no config snapshot")
    policy = _recommendation_policy(snapshot)
    return SignalEdgePolicy.from_probabilities(
        min_edge=_policy_probability(policy, "min_recommendation_edge"),
        uncertainty_buffer=_policy_probability(policy, "uncertainty_buffer"),
    )


def _recommendation_policy(snapshot: dict[str, JsonValue]) -> dict[str, JsonValue]:
    manifest = snapshot.get("run_manifest")
    policy = manifest.get("recommendation_policy") if isinstance(manifest, dict) else None
    if not isinstance(policy, dict):
        raise ValueError("campaign forecast config snapshot has no recommendation policy")
    return policy


def _policy_probability(policy: dict[str, JsonValue], key: str) -> float:
    value = policy.get(key)
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"campaign forecast recommendation policy has no numeric {key}")
    return float(value)
