from __future__ import annotations

import math

from oracle.evaluation.metrics import brier_score, calibration_bucket, log_loss


def test_brier_score() -> None:
    assert brier_score(0.8, True) == pytest_approx(0.04)


def test_log_loss() -> None:
    assert log_loss(0.8, True) == pytest_approx(-math.log(0.8))


def test_calibration_bucket() -> None:
    assert calibration_bucket(0.0) == 0
    assert calibration_bucket(1.0) == 9
    assert calibration_bucket(0.42) == 4


def pytest_approx(value: float) -> object:
    import pytest

    return pytest.approx(value)
