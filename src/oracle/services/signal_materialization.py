from __future__ import annotations

import logging
from dataclasses import dataclass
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
    AlphaSignalRow,
    ContractVersionRow,
    ForecastJobRow,
    ForecastRunRow,
    MarketRevealRow,
    ResearchQualityReportRow,
)
from oracle.persistence.repositories import ConfigSnapshotRepository, OperationRepository
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.recommendation.schemas import MarketReveal
from oracle.research.quality import ResearchQualityStatus
from oracle.trading.schemas import AlphaSignal, ResearchQualityFloor, StrategyId, StrategyRules
from oracle.trading.signals import (
    SignalBelief,
    SignalEdgePolicy,
    blend_with_market,
    market_midpoint,
    materialize_favorite_signal,
    materialize_signal,
)
from oracle.venue.kalshi.fees import FeeType, taker_trade_fee_microdollars

logger = logging.getLogger(__name__)


LEGACY_STRATEGIES = (StrategyId.BLIND_AGGREGATE, StrategyId.PRICE_AWARE_AGGREGATE)
# The blend pools the blind belief with the market, so it reads the blind aggregate.
_STRATEGY_PHASES = {
    StrategyId.BLIND_AGGREGATE: ForecastPhase.BLIND_REVISION.value,
    StrategyId.PRICE_AWARE_AGGREGATE: ForecastPhase.MARKET_AWARE.value,
    StrategyId.MARKET_BLEND: ForecastPhase.BLIND_REVISION.value,
}


@dataclass(frozen=True, slots=True)
class _Quote:
    run_id: str
    mandate_id: str
    contract_version_id: str
    reveal: MarketReveal
    reference: str
    yes_price: int
    no_price: int
    yes_fee: int
    no_fee: int


class CampaignSignalMaterializer:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def materialize(
        self,
        *,
        job_id: str,
        idempotency_key: str,
        min_research_quality: ResearchQualityFloor = ResearchQualityFloor.PASS,
        strategies: tuple[StrategyId, ...] = LEGACY_STRATEGIES,
        rules: StrategyRules | None = None,
    ) -> tuple[str, ...]:
        """One signal per strategy that has one, all priced from the same decision quote.

        Research quality gates only the strategies that read the forecast: the favorite
        baseline has no LLM input, so it trades every completed campaign forecast's market.
        """
        if rules is None and not set(strategies) <= set(LEGACY_STRATEGIES):
            raise ValueError("blend and baseline signals require mandate strategy rules")
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            operation = OperationRepository(session).get_by_idempotency_key(idempotency_key)
            if operation is None or operation.run_id is None:
                raise ValueError("completed campaign job has no linked forecast run")
            run_id = operation.run_id
            admitted = _research_quality_passed(session, run_id, min_research_quality)
            active = tuple(strategy for strategy in strategies if admitted or not strategy.uses_llm)
            if StrategyId.FAVORITE_BASELINE in active and _favorite_held_elsewhere(
                session, mandate_id=job.mandate_id, run_id=run_id, contract=job.contract_version_id
            ):
                active = tuple(s for s in active if s is not StrategyId.FAVORITE_BASELINE)
            if not active:
                return ()
            quote = _decision_quote(
                session,
                run_id=run_id,
                mandate_id=job.mandate_id,
                contract_version_id=job.contract_version_id,
                required=admitted,
            )
            if quote is None:
                return ()
            policy = _signal_edge_policy(session, run_id) if admitted else None
            aggregations = {
                row.phase: AggregationResult.model_validate(row.payload)
                for row in session.execute(
                    select(AggregationRow).where(AggregationRow.run_id == run_id)
                ).scalars()
                if row.payload is not None
            }
            repository = TradingDecisionRepository(session)
            signal_ids: list[str] = []
            for strategy in active:
                signal = _strategy_signal(strategy, quote, aggregations, policy, rules)
                if signal is not None:
                    repository.save_signal(signal)
                    signal_ids.append(signal.id)
            return tuple(signal_ids)


def _favorite_held_elsewhere(
    session: Session, *, mandate_id: str, run_id: str, contract: str
) -> bool:
    """Whether the baseline already bets on this market or its event through another signal.

    The baseline makes one bet per event across its scan picks and its per-forecast buys;
    a second would double the same outcome's exposure under a rule that claims no edge.
    """
    row = session.get(ContractVersionRow, contract)
    if row is None:
        raise ValueError(f"unknown contract version {contract!r}")
    tickers, events = UniverseRepository(session).favorite_pick_keys(mandate_id)
    if row.ticker in tickers or (row.event_ticker is not None and row.event_ticker in events):
        logger.warning("Baseline signal withheld for run %s: a scan pick holds it", run_id)
        return True
    if row.event_ticker is None:
        return False
    held = session.scalar(
        select(AlphaSignalRow.id)
        .join(ContractVersionRow, ContractVersionRow.id == AlphaSignalRow.contract_version_id)
        .where(
            AlphaSignalRow.mandate_id == mandate_id,
            AlphaSignalRow.strategy == StrategyId.FAVORITE_BASELINE.value,
            AlphaSignalRow.run_id != run_id,
            ContractVersionRow.event_ticker == row.event_ticker,
        )
        .limit(1)
    )
    if held is not None:
        logger.warning("Baseline signal withheld for run %s: its event is already held", run_id)
    return held is not None


def _decision_quote(
    session: Session,
    *,
    run_id: str,
    mandate_id: str,
    contract_version_id: str,
    required: bool,
) -> _Quote | None:
    reveal_row = session.execute(
        select(MarketRevealRow)
        .where(
            MarketRevealRow.run_id == run_id,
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
        if required:
            raise ValueError("completed campaign forecast has no executable quote")
        logger.warning("Baseline signal withheld for run %s: no decision quote", run_id)
        return None
    reveal = MarketReveal.model_validate(reveal_row.payload)
    prices = _executable_prices(reveal)
    if prices is None:
        return None
    if not _fee_policy_modeled(reveal):
        logger.warning(
            "Campaign signals withheld for run %s: fee policy %s is not modeled",
            run_id,
            reveal.diagnostics.get("fee_multiplier_source"),
        )
        return None
    yes_price, no_price = prices
    fee_multiplier = Decimal(str(reveal.fee_multiplier))
    # The gate uses the per-contract model fee. A one-contract fill's cent rounding is
    # an order-level cost that allocation and risk price exactly on the real quantity.
    return _Quote(
        run_id=run_id,
        mandate_id=mandate_id,
        contract_version_id=contract_version_id,
        reveal=reveal,
        reference=sha256_json(reveal.model_dump(mode="json")),
        yes_price=yes_price,
        no_price=no_price,
        yes_fee=taker_trade_fee_microdollars(yes_price, 100, fee_multiplier),
        no_fee=taker_trade_fee_microdollars(no_price, 100, fee_multiplier),
    )


def _strategy_signal(
    strategy: StrategyId,
    quote: _Quote,
    aggregations: dict[str, AggregationResult],
    policy: SignalEdgePolicy | None,
    rules: StrategyRules | None,
) -> AlphaSignal | None:
    if strategy is StrategyId.FAVORITE_BASELINE:
        if rules is None:
            raise ValueError("the favorite baseline requires mandate strategy rules")
        return materialize_favorite_signal(
            mandate_id=quote.mandate_id,
            run_id=quote.run_id,
            contract_version_id=quote.contract_version_id,
            quote_reference=quote.reference,
            yes_price_units=quote.yes_price,
            no_price_units=quote.no_price,
            yes_fee_microdollars=quote.yes_fee,
            no_fee_microdollars=quote.no_fee,
            created_at=quote.reveal.revealed_at,
            rules=rules,
        )
    if policy is None:
        raise RuntimeError("an LLM strategy reached signals without research admission")
    phase = _STRATEGY_PHASES[strategy]
    aggregation = aggregations.get(phase)
    if aggregation is None:
        raise ValueError(f"completed campaign forecast has no {phase} aggregate")
    belief: SignalBelief = aggregation
    if strategy is StrategyId.MARKET_BLEND:
        if rules is None:
            raise ValueError("the market blend requires mandate strategy rules")
        midpoint = market_midpoint(quote.reveal.yes_bid, quote.reveal.yes_ask)
        if midpoint is None:
            logger.warning("Blend signal withheld for run %s: no two-sided quote", quote.run_id)
            return None
        belief = blend_with_market(
            aggregation,
            market_probability=midpoint,
            llm_weight=rules.blend_llm_weight,
        )
    return materialize_signal(
        mandate_id=quote.mandate_id,
        run_id=quote.run_id,
        strategy=strategy,
        contract_version_id=quote.contract_version_id,
        quote_reference=quote.reference,
        aggregation=belief,
        yes_price_units=quote.yes_price,
        no_price_units=quote.no_price,
        yes_fee_microdollars=quote.yes_fee,
        no_fee_microdollars=quote.no_fee,
        created_at=quote.reveal.revealed_at,
        policy=policy,
    )


def _fee_policy_modeled(reveal: MarketReveal) -> bool:
    """Decisions price fees with the same event-aware policy; flat or unknown never trades."""
    fee_type = reveal.diagnostics.get("fee_type")
    return fee_type not in (FeeType.FLAT.value, UNSUPPORTED_FEE_TYPE)


def _executable_prices(reveal: MarketReveal) -> tuple[int, int] | None:
    if reveal.yes_ask is None or reveal.no_ask is None:
        return None
    return round(reveal.yes_ask * 10_000), round(reveal.no_ask * 10_000)


def _research_quality_passed(session: Session, run_id: str, floor: ResearchQualityFloor) -> bool:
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
