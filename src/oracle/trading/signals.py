from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from oracle.aggregation.schemas import AggregationResult
from oracle.core.hashing import sha256_json
from oracle.trading.schemas import (
    AlphaSignal,
    OutcomeSide,
    StrategyId,
    hash_model,
)
from oracle.trading.types import PriceUnits

MICRODOLLARS_PER_CONTRACT_BPS = 100
_BPS_PER_PROBABILITY = 10_000


@dataclass(frozen=True, slots=True)
class SignalEdgePolicy:
    """Campaign edge thresholds, sourced from [forecasting] in the run's config.

    Edge definitions differ deliberately from recommendation/engine.py: here the
    uncertainty buffer is subtracted from both the point and the conservative
    edge, while the engine subtracts it from the conservative edge only. Because
    the point probability never sits below the conservative bound, both paths
    reduce to the same gate, conservative_p - price - fee - buffer >= min_edge,
    so this is a reporting difference in point_edge_bps, not a divergence.
    """

    min_edge_bps: int
    uncertainty_buffer_bps: int

    def __post_init__(self) -> None:
        if not 0 <= self.min_edge_bps <= _BPS_PER_PROBABILITY:
            raise ValueError("signal minimum edge must be within [0, 10000] bps")
        if not 0 <= self.uncertainty_buffer_bps <= _BPS_PER_PROBABILITY:
            raise ValueError("signal uncertainty buffer must be within [0, 10000] bps")

    @classmethod
    def from_probabilities(cls, *, min_edge: float, uncertainty_buffer: float) -> SignalEdgePolicy:
        return cls(
            min_edge_bps=round(min_edge * _BPS_PER_PROBABILITY),
            uncertainty_buffer_bps=round(uncertainty_buffer * _BPS_PER_PROBABILITY),
        )


def materialize_signal(
    *,
    mandate_id: str,
    run_id: str,
    strategy: StrategyId,
    contract_version_id: str,
    quote_reference: str,
    aggregation: AggregationResult,
    yes_price_units: PriceUnits,
    no_price_units: PriceUnits,
    yes_fee_microdollars: int,
    no_fee_microdollars: int,
    created_at: datetime,
    policy: SignalEdgePolicy,
) -> AlphaSignal | None:
    probability_bps = _probability_bps(aggregation.probability)
    lower_bps = _probability_bps(aggregation.interval_lower)
    upper_bps = _probability_bps(aggregation.interval_upper)
    candidates = (
        _candidate(
            OutcomeSide.YES,
            probability_bps,
            lower_bps,
            yes_price_units,
            yes_fee_microdollars,
            policy.uncertainty_buffer_bps,
        ),
        _candidate(
            OutcomeSide.NO,
            10_000 - probability_bps,
            10_000 - upper_bps,
            no_price_units,
            no_fee_microdollars,
            policy.uncertainty_buffer_bps,
        ),
    )
    eligible = tuple(
        candidate
        for candidate in candidates
        if candidate.point_edge_bps >= policy.min_edge_bps
        and candidate.conservative_edge_bps >= policy.min_edge_bps
    )
    if not eligible:
        return None
    chosen = max(
        eligible,
        key=lambda value: (value.conservative_edge_bps, value.point_edge_bps, value.side.value),
    )
    digest = sha256_json(
        {
            "mandate": mandate_id,
            "run": run_id,
            "strategy": strategy.value,
            "contract": contract_version_id,
            "quote": quote_reference,
        }
    )
    draft = AlphaSignal.model_construct(
        id=f"signal_{digest[:32]}",
        mandate_id=mandate_id,
        run_id=run_id,
        strategy=strategy,
        contract_version_id=contract_version_id,
        quote_reference=quote_reference,
        probability_bps=probability_bps,
        interval_lower_bps=lower_bps,
        interval_upper_bps=upper_bps,
        side=chosen.side,
        limit_price_units=chosen.price_units,
        fee_microdollars=chosen.fee_microdollars,
        point_edge_bps=chosen.point_edge_bps,
        conservative_edge_bps=chosen.conservative_edge_bps,
        created_at=created_at,
        signal_hash="0" * 64,
    )
    return AlphaSignal.model_validate(
        {**draft.model_dump(), "signal_hash": hash_model(draft, "signal_hash")}
    )


@dataclass(frozen=True, slots=True)
class _Candidate:
    side: OutcomeSide
    price_units: PriceUnits
    fee_microdollars: int
    point_edge_bps: int
    conservative_edge_bps: int


def _candidate(
    side: OutcomeSide,
    point_probability_bps: int,
    conservative_probability_bps: int,
    price_units: PriceUnits,
    fee_microdollars: int,
    buffer_bps: int,
) -> _Candidate:
    if fee_microdollars < 0:
        raise ValueError("signal fee must be non-negative")
    fee_bps = _ceiling_division(fee_microdollars, MICRODOLLARS_PER_CONTRACT_BPS)
    return _Candidate(
        side,
        price_units,
        fee_microdollars,
        point_probability_bps - price_units - fee_bps - buffer_bps,
        conservative_probability_bps - price_units - fee_bps - buffer_bps,
    )


def _probability_bps(value: float) -> int:
    return round(value * _BPS_PER_PROBABILITY)


def _ceiling_division(numerator: int, denominator: int) -> int:
    return (numerator + denominator - 1) // denominator
