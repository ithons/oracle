from __future__ import annotations

import math

from oracle.core.probability import clamp_probability


def brier_score(probability: float, outcome: bool) -> float:
    observed = 1.0 if outcome else 0.0
    return (probability - observed) ** 2


def log_loss(probability: float, outcome: bool) -> float:
    p = clamp_probability(probability)
    observed_probability = p if outcome else 1.0 - p
    return -math.log(observed_probability)


def calibration_bucket(probability: float, bucket_count: int = 10) -> int:
    if bucket_count <= 0:
        raise ValueError("bucket_count must be positive")
    p = min(1.0, max(0.0, probability))
    if p == 1.0:
        return bucket_count - 1
    return int(p * bucket_count)
