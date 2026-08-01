from __future__ import annotations

from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.core.types import ForecastPhase
from oracle.persistence.decision_repositories import TradingDecisionRepository
from oracle.persistence.models import AggregationRow, ForecastJobRow, MarketRevealRow
from oracle.persistence.repositories import OperationRepository
from oracle.recommendation.schemas import MarketReveal
from oracle.trading.fees import incremental_taker_fees_microdollars
from oracle.trading.schemas import StrategyId
from oracle.trading.signals import materialize_signal


class CampaignSignalMaterializer:
    def __init__(self, session_factory: sessionmaker[Session]) -> None:
        self._session_factory = session_factory

    def materialize(self, *, job_id: str, idempotency_key: str) -> tuple[str, ...]:
        with self._session_factory.begin() as session:
            job = session.get(ForecastJobRow, job_id)
            if job is None:
                raise ValueError(f"unknown forecast job {job_id!r}")
            operation = OperationRepository(session).get_by_idempotency_key(idempotency_key)
            if operation is None or operation.run_id is None:
                raise ValueError("completed campaign job has no linked forecast run")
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
            fee_multiplier = Decimal(str(reveal.fee_multiplier))
            yes_fee = incremental_taker_fees_microdollars(
                ((yes_price, 100),), fee_multiplier=fee_multiplier
            )[0]
            no_fee = incremental_taker_fees_microdollars(
                ((no_price, 100),), fee_multiplier=fee_multiplier
            )[0]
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
                )
                if signal is not None:
                    repository.save_signal(signal)
                    signal_ids.append(signal.id)
            return tuple(signal_ids)


def _executable_prices(reveal: MarketReveal) -> tuple[int, int] | None:
    if reveal.yes_ask is None or reveal.no_ask is None:
        return None
    return round(reveal.yes_ask * 10_000), round(reveal.no_ask * 10_000)
