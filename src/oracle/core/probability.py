from __future__ import annotations

import math

EPSILON = 1e-6


def clamp_probability(value: float, epsilon: float = EPSILON) -> float:
    if math.isnan(value):
        raise ValueError("probability cannot be NaN")
    return min(1.0 - epsilon, max(epsilon, value))


def logit(probability: float) -> float:
    p = clamp_probability(probability)
    return math.log(p / (1.0 - p))


def inv_logit(value: float) -> float:
    if value >= 0:
        z = math.exp(-value)
        return 1.0 / (1.0 + z)
    z = math.exp(value)
    return z / (1.0 + z)


def validate_interval(lower: float, probability: float, upper: float) -> tuple[float, float, float]:
    if lower > probability or probability > upper:
        raise ValueError("forecast interval must contain the probability")
    return lower, probability, upper
