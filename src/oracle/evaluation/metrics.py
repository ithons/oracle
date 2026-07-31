from __future__ import annotations

import math
from typing import Final, Literal

from oracle.core.probability import clamp_probability

CALIBRATION_BUCKET_COUNT: Final[Literal[10]] = 10


def brier_score(probability: float, outcome: bool) -> float:
    observed = 1.0 if outcome else 0.0
    return (probability - observed) ** 2


def log_loss(probability: float, outcome: bool) -> float:
    p = clamp_probability(probability)
    observed_probability = p if outcome else 1.0 - p
    return -math.log(observed_probability)


def calibration_bucket(probability: float) -> int:
    p = min(1.0, max(0.0, probability))
    if p == 1.0:
        return CALIBRATION_BUCKET_COUNT - 1
    return int(p * CALIBRATION_BUCKET_COUNT)
