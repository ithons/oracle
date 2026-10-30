from __future__ import annotations

import pytest

from oracle.reporting.stats import event_clustered_roi_interval, roi_bps


def test_clustered_bootstrap_samples_events_and_is_deterministic() -> None:
    event_pnls = (10_000_000, -2_000_000)

    first = event_clustered_roi_interval(
        event_pnls, starting_bankroll_microdollars=1_000_000_000, seed=7, resamples=500
    )
    second = event_clustered_roi_interval(
        event_pnls, starting_bankroll_microdollars=1_000_000_000, seed=7, resamples=500
    )

    assert first == second
    assert first is not None
    assert first.resamples == 500
    assert first.lower_bps <= first.median_bps <= first.upper_bps


def test_clustered_bootstrap_charges_fixed_cost_per_sample() -> None:
    interval = event_clustered_roi_interval(
        (1_000_000,),
        starting_bankroll_microdollars=1_000_000_000,
        fixed_cost_microdollars=3_000_000,
        seed=1,
        resamples=10,
    )

    assert interval is not None
    assert interval.lower_bps == interval.upper_bps == -20


def test_clustered_bootstrap_without_events_has_no_interval() -> None:
    assert event_clustered_roi_interval((), starting_bankroll_microdollars=1, seed=0) is None


def test_clustered_bootstrap_rejects_non_positive_resamples() -> None:
    with pytest.raises(ValueError, match="resamples"):
        event_clustered_roi_interval((1,), starting_bankroll_microdollars=1, seed=0, resamples=0)


def test_roi_bps_rounds_symmetrically() -> None:
    assert roi_bps(-99_999, 1_000_000_000) == -1
    assert roi_bps(99_999, 1_000_000_000) == 1
    assert roi_bps(-40_000, 1_000_000_000) == 0


def test_roi_bps_rejects_non_positive_bankroll() -> None:
    with pytest.raises(ValueError, match="bankroll"):
        roi_bps(1, 0)


def test_mean_interval_below_ten_values_is_insufficient_not_zero_width() -> None:
    from oracle.reporting import stats

    single = stats.mean_interval([250.0])
    small = stats.mean_interval([float(value) for value in range(9)])

    assert isinstance(single, stats.InsufficientSample)
    assert single.count == 1
    assert isinstance(small, stats.InsufficientSample)
    assert small.count == 9
    assert stats.mean_interval([]) is None


def test_mean_interval_uses_student_t_for_small_samples() -> None:
    from oracle.reporting import stats

    values = [float(value) for value in range(10)]
    interval = stats.mean_interval(values)

    assert isinstance(interval, stats.MeanInterval)
    # Mean 4.5, sample SD 3.02765, SE 0.957427; t(0.975, df=9) = 2.262157.
    assert interval.count == 10
    assert interval.mean == pytest.approx(4.5)
    assert interval.upper - interval.mean == pytest.approx(2.262157 * 0.957427, rel=1e-5)
    assert interval.mean - interval.lower == pytest.approx(2.262157 * 0.957427, rel=1e-5)


def test_mean_interval_t_quantile_shrinks_toward_normal() -> None:
    from oracle.reporting import stats

    assert stats.t_quantile_975(9) == pytest.approx(2.262157)
    assert stats.t_quantile_975(30) == pytest.approx(2.042272)
    # Between tabled degrees of freedom the larger, conservative quantile applies.
    assert stats.t_quantile_975(35) == pytest.approx(2.042272)
    assert stats.t_quantile_975(10_000) == pytest.approx(1.959964)
