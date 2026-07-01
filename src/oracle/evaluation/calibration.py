from __future__ import annotations

from collections.abc import Iterable
from typing import Protocol


class AgentScoreLike(Protocol):
    @property
    def agent_id(self) -> str:
        raise NotImplementedError

    @property
    def phase(self) -> str:
        raise NotImplementedError

    @property
    def count(self) -> int:
        raise NotImplementedError

    @property
    def mean_brier(self) -> float:
        raise NotImplementedError

    @property
    def mean_log_loss(self) -> float:
        raise NotImplementedError



def calibration_weights_from_agent_scores(
    scores: Iterable[AgentScoreLike],
    *,
    phase: str | None = None,
    smoothing: float = 0.05,
    shrinkage_count: int = 20,
    min_weight: float = 0.25,
    max_weight: float = 4.0,
) -> dict[str, float]:
    if smoothing <= 0:
        raise ValueError("smoothing must be positive")
    if shrinkage_count < 0:
        raise ValueError("shrinkage_count must be non-negative")
    if min_weight <= 0 or max_weight < min_weight:
        raise ValueError("weight bounds are invalid")

    grouped = _group_scores(scores, phase=phase)
    if not grouped:
        return {}
    raw = {
        agent_id: _raw_reliability(rows, smoothing=smoothing)
        for agent_id, rows in grouped.items()
    }
    mean_raw = sum(raw.values()) / len(raw)
    if mean_raw <= 0:
        return dict.fromkeys(raw, 1.0)
    weights: dict[str, float] = {}
    for agent_id, rows in grouped.items():
        count = sum(row.count for row in rows)
        normalized = raw[agent_id] / mean_raw
        shrinkage = count / (count + shrinkage_count) if count + shrinkage_count > 0 else 1.0
        weight = 1.0 + shrinkage * (normalized - 1.0)
        weights[agent_id] = min(max_weight, max(min_weight, weight))
    return weights


def _group_scores(
    scores: Iterable[AgentScoreLike],
    *,
    phase: str | None,
) -> dict[str, list[AgentScoreLike]]:
    grouped: dict[str, list[AgentScoreLike]] = {}
    for score in scores:
        if phase is not None and score.phase != phase:
            continue
        if score.count <= 0:
            continue
        grouped.setdefault(score.agent_id, []).append(score)
    return grouped


def _raw_reliability(scores: list[AgentScoreLike], *, smoothing: float) -> float:
    total_count = sum(score.count for score in scores)
    weighted_error = sum(
        score.count * (score.mean_brier + score.mean_log_loss) for score in scores
    )
    mean_error = weighted_error / total_count
    return 1.0 / (mean_error + smoothing)
