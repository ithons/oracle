from __future__ import annotations

import random
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal


@dataclass(frozen=True, slots=True)
class BootstrapInterval:
    """90% interval of ROI in basis points over resampled events."""

    lower_bps: int
    median_bps: int
    upper_bps: int
    resamples: int


def roi_bps(profit_microdollars: int, starting_bankroll_microdollars: int) -> int:
    if starting_bankroll_microdollars <= 0:
        raise ValueError("starting bankroll must be positive")
    # Floor division skewed every negative sample down by up to 1 bps.
    ratio = Decimal(profit_microdollars * 10_000) / Decimal(starting_bankroll_microdollars)
    return int(ratio.quantize(Decimal(1), rounding=ROUND_HALF_EVEN))


def event_clustered_roi_interval(
    event_pnls_microdollars: Sequence[int],
    *,
    starting_bankroll_microdollars: int,
    fixed_cost_microdollars: int = 0,
    seed: int,
    resamples: int = 10_000,
) -> BootstrapInterval | None:
    if resamples < 1:
        raise ValueError("resamples must be positive")
    if not event_pnls_microdollars:
        return None
    rng = random.Random(seed)
    count = len(event_pnls_microdollars)
    samples = sorted(
        roi_bps(
            sum(rng.choice(event_pnls_microdollars) for _ in range(count))
            - fixed_cost_microdollars,
            starting_bankroll_microdollars,
        )
        for _ in range(resamples)
    )
    return BootstrapInterval(
        lower_bps=_percentile(samples, 5),
        median_bps=_percentile(samples, 50),
        upper_bps=_percentile(samples, 95),
        resamples=resamples,
    )


def _percentile(sorted_values: Sequence[int], percentile: int) -> int:
    index = (len(sorted_values) - 1) * percentile // 100
    return sorted_values[index]


# Two-sided 95% normal interval; markout drifts are bounded, so the mean is near normal fast.
_Z_95 = 1.959964


@dataclass(frozen=True, slots=True)
class MeanInterval:
    """Sample mean with a 95% normal-approximation interval of the mean."""

    count: int
    mean: float
    lower: float
    upper: float


def mean_interval(values: Sequence[float]) -> MeanInterval | None:
    if not values:
        return None
    count = len(values)
    mean = sum(values) / count
    if count == 1:
        return MeanInterval(count, mean, mean, mean)
    variance = sum((value - mean) ** 2 for value in values) / (count - 1)
    half_width = _Z_95 * (variance / count) ** 0.5
    return MeanInterval(count, mean, mean - half_width, mean + half_width)
