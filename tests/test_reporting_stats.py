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
