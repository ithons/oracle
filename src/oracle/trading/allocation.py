from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from functools import cmp_to_key

from oracle.core.hashing import sha256_json
from oracle.trading.schemas import AllocationLine, AllocationPlan, StrategyId, hash_model
from oracle.trading.types import PriceUnits


@dataclass(frozen=True, slots=True)
class MarginalBlock:
    signal_id: str
    market_id: str
    event_id: str
    category: str
    quantity_units: int
    price_units: PriceUnits
    point_probability_bps: int
    conservative_probability_bps: int
    fee_microdollars_per_unit: int
    rule_based: bool = False
    """A rule strategy's block claims no edge, so it is sized by capital caps alone."""

    def __post_init__(self) -> None:
        if self.quantity_units <= 0:
            raise ValueError("marginal block quantity must be positive")
        if not 0 <= self.conservative_probability_bps <= self.point_probability_bps <= 10_000:
            raise ValueError("marginal block probabilities are invalid")
        if self.fee_microdollars_per_unit < 0:
            raise ValueError("marginal block fee must be non-negative")
        if not self.rule_based and self.conservative_profit_per_unit <= 0:
            raise ValueError("marginal blocks must have positive conservative profit")

    @property
    def capital_per_unit(self) -> int:
        return self.price_units + self.fee_microdollars_per_unit

    @property
    def point_profit_per_unit(self) -> int:
        return self.point_probability_bps - self.capital_per_unit

    @property
    def conservative_profit_per_unit(self) -> int:
        return self.conservative_probability_bps - self.capital_per_unit


@dataclass(frozen=True, slots=True)
class AllocationCapacity:
    available_cash_microdollars: int
    market_limits: dict[str, int]
    event_limits: dict[str, int]
    category_limits: dict[str, int]
    total_limit_microdollars: int

    def __post_init__(self) -> None:
        values = (
            self.available_cash_microdollars,
            self.total_limit_microdollars,
            *self.market_limits.values(),
            *self.event_limits.values(),
            *self.category_limits.values(),
        )
        if any(value < 0 for value in values):
            raise ValueError("allocation capacity cannot be negative")


def allocate_blocks(
    *,
    mandate_id: str,
    strategy: StrategyId,
    blocks: tuple[MarginalBlock, ...],
    capacity: AllocationCapacity,
    created_at: datetime,
) -> AllocationPlan:
    remaining_cash = capacity.available_cash_microdollars
    remaining_total = capacity.total_limit_microdollars
    market = dict(capacity.market_limits)
    event = dict(capacity.event_limits)
    category = dict(capacity.category_limits)
    allocations: dict[str, tuple[int, int, int, int]] = {}
    ordered = sorted(blocks, key=cmp_to_key(_compare_blocks))
    for block in ordered:
        unit_capital = block.capital_per_unit
        quantity = min(
            block.quantity_units,
            remaining_cash // unit_capital,
            remaining_total // unit_capital,
            market.get(block.market_id, 0) // unit_capital,
            event.get(block.event_id, 0) // unit_capital,
            category.get(block.category, 0) // unit_capital,
        )
        if quantity <= 0:
            continue
        capital = quantity * unit_capital
        remaining_cash -= capital
        remaining_total -= capital
        market[block.market_id] = market.get(block.market_id, 0) - capital
        event[block.event_id] = event.get(block.event_id, 0) - capital
        category[block.category] = category.get(block.category, 0) - capital
        prior = allocations.get(block.signal_id, (0, 0, 0, 0))
        allocations[block.signal_id] = (
            prior[0] + quantity,
            prior[1] + quantity * block.point_profit_per_unit,
            prior[2] + quantity * block.conservative_profit_per_unit,
            prior[3] + capital,
        )
    lines = tuple(
        AllocationLine(
            signal_id=signal_id,
            quantity_units=values[0],
            expected_profit_microdollars=values[1],
            conservative_profit_microdollars=values[2],
            worst_case_loss_microdollars=values[3],
        )
        for signal_id, values in sorted(allocations.items())
    )
    digest = sha256_json(
        {
            "mandate": mandate_id,
            "strategy": strategy.value,
            "created_at": created_at.isoformat(),
            "lines": [line.model_dump(mode="json") for line in lines],
        }
    )
    draft = AllocationPlan.model_construct(
        id=f"allocation_{digest[:32]}",
        mandate_id=mandate_id,
        strategy=strategy,
        created_at=created_at,
        lines=lines,
        expected_profit_microdollars=sum(line.expected_profit_microdollars for line in lines),
        conservative_profit_microdollars=sum(
            line.conservative_profit_microdollars for line in lines
        ),
        reserved_microdollars=sum(line.worst_case_loss_microdollars for line in lines),
        plan_hash="0" * 64,
    )
    return AllocationPlan.model_validate(
        {**draft.model_dump(), "plan_hash": hash_model(draft, "plan_hash")}
    )


def _compare_blocks(left: MarginalBlock, right: MarginalBlock) -> int:
    left_scaled = left.conservative_profit_per_unit * right.capital_per_unit
    right_scaled = right.conservative_profit_per_unit * left.capital_per_unit
    if left_scaled != right_scaled:
        return -1 if left_scaled > right_scaled else 1
    left_key = (-left.conservative_profit_per_unit, left.signal_id, left.market_id)
    right_key = (-right.conservative_profit_per_unit, right.signal_id, right.market_id)
    return (left_key > right_key) - (left_key < right_key)
