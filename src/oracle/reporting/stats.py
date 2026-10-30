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


_Z_95 = 1.959964
# Two-sided 95% Student t quantiles by degrees of freedom. A few dozen markouts are far from
# the normal limit, where z alone would make the go signal look surer than it is.
_T_95: tuple[tuple[int, float], ...] = (
    (9, 2.262157),
    (10, 2.228139),
    (11, 2.200985),
    (12, 2.178813),
    (13, 2.160369),
    (14, 2.144787),
    (15, 2.131450),
    (16, 2.119905),
    (17, 2.109816),
    (18, 2.100922),
    (19, 2.093024),
    (20, 2.085963),
    (21, 2.079614),
    (22, 2.073873),
    (23, 2.068658),
    (24, 2.063899),
    (25, 2.059539),
    (26, 2.055529),
    (27, 2.051831),
    (28, 2.048407),
    (29, 2.045230),
    (30, 2.042272),
    (40, 2.021075),
    (60, 2.000298),
    (120, 1.979930),
)
# Below this many values a mean's interval is too unreliable to read as go or kill.
MIN_INTERVAL_COUNT = 10


@dataclass(frozen=True, slots=True)
class MeanInterval:
    """Sample mean with a 95% Student t interval of the mean."""

    count: int
    mean: float
    lower: float
    upper: float


@dataclass(frozen=True, slots=True)
class InsufficientSample:
    """Too few values for an interval; the mean is kept for context only."""

    count: int
    mean: float


def t_quantile_975(degrees_of_freedom: int) -> float:
    """The t quantile at the largest tabled df not above ``degrees_of_freedom``, which is
    conservative between table rows; z past the table."""
    if degrees_of_freedom < _T_95[0][0]:
        raise ValueError(f"no t quantile tabled for {degrees_of_freedom} degrees of freedom")
    if degrees_of_freedom > _T_95[-1][0]:
        return _Z_95
    quantile = _T_95[0][1]
    for df, value in _T_95:
        if df > degrees_of_freedom:
            break
        quantile = value
    return quantile


def mean_interval(values: Sequence[float]) -> MeanInterval | InsufficientSample | None:
    if not values:
        return None
    count = len(values)
    mean = sum(values) / count
    if count < MIN_INTERVAL_COUNT:
        return InsufficientSample(count, mean)
    variance = sum((value - mean) ** 2 for value in values) / (count - 1)
    half_width = t_quantile_975(count - 1) * (variance / count) ** 0.5
    return MeanInterval(count, mean, mean - half_width, mean + half_width)
