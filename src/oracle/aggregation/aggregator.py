from __future__ import annotations

import math
import statistics
from collections.abc import Mapping
from dataclasses import dataclass, field

from oracle.aggregation.schemas import AggregationResult
from oracle.core.probability import clamp_probability, inv_logit, logit
from oracle.core.types import ForecastPhase, JsonValue
from oracle.forecasting.schemas import ForecastEstimate


@dataclass(frozen=True)
class AggregatorConfig:
    trim_fraction: float = 0.15
    disagreement_interval_scale: float = 0.65
    minimum_weight: float = 0.05
    agent_calibration_weights: Mapping[str, float] = field(default_factory=dict)


def aggregate_forecasts(
    estimates: tuple[ForecastEstimate, ...],
    phase: ForecastPhase,
    config: AggregatorConfig | None = None,
) -> AggregationResult:
    config = config or AggregatorConfig()
    if not estimates:
        raise ValueError("cannot aggregate an empty forecast set")
    if any(not estimate.locked for estimate in estimates):
        raise ValueError("only locked forecasts can be aggregated")

    weights = _normalized_weights(estimates, config)
    logits = {estimate.agent_id: logit(estimate.probability) for estimate in estimates}
    kept_agent_ids = _trimmed_agent_ids(logits, config.trim_fraction)
    weighted_logit = _weighted_mean(
        tuple(logits[agent_id] for agent_id in kept_agent_ids),
        tuple(weights[agent_id] for agent_id in kept_agent_ids),
    )
    probability = clamp_probability(inv_logit(weighted_logit), epsilon=0.0)
    disagreement = _weighted_disagreement(estimates, weights, probability)
    lower, upper = _aggregate_interval(estimates, probability, disagreement, config)
    diagnostics: dict[str, JsonValue] = {
        "kept_agent_ids": list(kept_agent_ids),
        "trimmed_agent_ids": [
            estimate.agent_id for estimate in estimates if estimate.agent_id not in kept_agent_ids
        ],
        "input_count": len(estimates),
        "logit_pool": weighted_logit,
        "agent_calibration_weights": dict(config.agent_calibration_weights),
        "agent_prior_weights": {
            estimate.agent_id: estimate.agent_weight for estimate in estimates
        },
    }
    return AggregationResult(
        method="robust_logit_pool",
        phase=phase,
        probability=probability,
        interval_lower=lower,
        interval_upper=upper,
        weights=weights,
        disagreement=disagreement,
        consensus_level=clamp_probability(1.0 - disagreement, epsilon=0.0),
        diagnostics=diagnostics,
    )


def _normalized_weights(
    estimates: tuple[ForecastEstimate, ...],
    config: AggregatorConfig,
) -> dict[str, float]:
    raw: dict[str, float] = {}
    for estimate in estimates:
        confidence_weight = 0.5 + estimate.confidence
        calibration_weight = 0.5 + estimate.estimated_calibration
        historical_weight = max(
            config.minimum_weight,
            config.agent_calibration_weights.get(estimate.agent_id, 1.0),
        )
        agent_prior_weight = max(config.minimum_weight, estimate.agent_weight)
        sample_weight = math.sqrt(max(estimate.effective_sample_size, 1.0))
        independence_weight = _independence_weight(estimate, estimates)
        raw[estimate.agent_id] = max(
            config.minimum_weight,
            confidence_weight
            * calibration_weight
            * historical_weight
            * agent_prior_weight
            * sample_weight
            * independence_weight,
        )
    total = sum(raw.values())
    return {agent_id: weight / total for agent_id, weight in raw.items()}


def _independence_weight(
    estimate: ForecastEstimate,
    estimates: tuple[ForecastEstimate, ...],
) -> float:
    this_evidence = set(estimate.evidence_ids)
    if not this_evidence:
        return 1.0
    overlaps: list[float] = []
    for other in estimates:
        if other.agent_id == estimate.agent_id:
            continue
        other_evidence = set(other.evidence_ids)
        if not other_evidence:
            continue
        union = this_evidence | other_evidence
        if union:
            overlaps.append(len(this_evidence & other_evidence) / len(union))
    max_overlap = max(overlaps, default=0.0)
    return max(0.4, 1.0 - 0.4 * max_overlap)


def _trimmed_agent_ids(logits: dict[str, float], trim_fraction: float) -> tuple[str, ...]:
    if len(logits) < 5 or trim_fraction <= 0:
        return tuple(logits)
    trim_count = int(len(logits) * trim_fraction)
    if trim_count == 0:
        return tuple(logits)
    median_logit = statistics.median(logits.values())
    ordered = sorted(logits, key=lambda agent_id: abs(logits[agent_id] - median_logit))
    keep_count = max(1, len(logits) - trim_count)
    return tuple(ordered[:keep_count])


def _weighted_mean(values: tuple[float, ...], weights: tuple[float, ...]) -> float:
    total_weight = sum(weights)
    if total_weight <= 0:
        raise ValueError("weights must sum to a positive value")
    return sum(value * weight for value, weight in zip(values, weights, strict=True)) / total_weight


def _weighted_disagreement(
    estimates: tuple[ForecastEstimate, ...],
    weights: dict[str, float],
    probability: float,
) -> float:
    variance = sum(
        weights[estimate.agent_id] * (estimate.probability - probability) ** 2
        for estimate in estimates
    )
    return clamp_probability(math.sqrt(variance) * 2.0, epsilon=0.0)


def _aggregate_interval(
    estimates: tuple[ForecastEstimate, ...],
    probability: float,
    disagreement: float,
    config: AggregatorConfig,
) -> tuple[float, float]:
    lower_width = statistics.mean(
        estimate.probability - estimate.interval_lower for estimate in estimates
    )
    upper_width = statistics.mean(
        estimate.interval_upper - estimate.probability for estimate in estimates
    )
    penalty = disagreement * config.disagreement_interval_scale
    lower = clamp_probability(probability - lower_width - penalty, epsilon=0.0)
    upper = clamp_probability(probability + upper_width + penalty, epsilon=0.0)
    return min(lower, probability), max(upper, probability)
