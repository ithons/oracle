from __future__ import annotations

from datetime import UTC, datetime
from itertools import product
from random import Random

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import ForecastPhase
from oracle.trading.allocation import AllocationCapacity, MarginalBlock, allocate_blocks
from oracle.trading.risk import PortfolioRiskState, RiskLineContext, evaluate_risk
from oracle.trading.schemas import RiskCaps, RiskDisposition, StrategyId
from oracle.trading.signals import SignalEdgePolicy, materialize_signal

_NOW = datetime(2026, 7, 31, 12, 0, tzinfo=UTC)
_POLICY = SignalEdgePolicy(min_edge_bps=200, uncertainty_buffer_bps=100)


def test_signal_requires_point_and_conservative_edge_after_buffer_and_fees() -> None:
    signal = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="book-1",
        aggregation=_aggregation(0.70, 0.65, 0.75),
        yes_price_units=4_000,
        no_price_units=6_100,
        yes_fee_microdollars=10_000,
        no_fee_microdollars=10_000,
        created_at=_NOW,
        policy=_POLICY,
    )

    assert signal is not None
    assert signal.side.value == "yes"
    assert signal.point_edge_bps == 2_800
    assert signal.conservative_edge_bps == 2_300
    assert signal.signal_hash != "0" * 64

    rejected = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="book-2",
        aggregation=_aggregation(0.60, 0.51, 0.70),
        yes_price_units=5_000,
        no_price_units=5_000,
        yes_fee_microdollars=0,
        no_fee_microdollars=0,
        created_at=_NOW,
        policy=_POLICY,
    )
    assert rejected is None


def test_blind_and_price_aware_signals_are_independent_immutable_records() -> None:
    blind = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="book-1",
        aggregation=_aggregation(0.70, 0.65, 0.75),
        yes_price_units=4_000,
        no_price_units=6_000,
        yes_fee_microdollars=0,
        no_fee_microdollars=0,
        created_at=_NOW,
        policy=_POLICY,
    )
    aware = materialize_signal(
        mandate_id="campaign-1",
        run_id="run-1",
        strategy=StrategyId.PRICE_AWARE_AGGREGATE,
        contract_version_id="contract-1",
        quote_reference="book-1",
        aggregation=_aggregation(0.68, 0.63, 0.73),
        yes_price_units=4_000,
        no_price_units=6_000,
        yes_fee_microdollars=0,
        no_fee_microdollars=0,
        created_at=_NOW,
        policy=_POLICY,
    )

    assert blind is not None and aware is not None
    assert blind.id != aware.id
    assert blind.signal_hash != aware.signal_hash
    assert blind.probability_bps == 7_000
    assert aware.probability_bps == 6_800


def test_fractional_allocator_matches_exhaustive_small_case() -> None:
    blocks = (
        _block("high", "m1", "e1", "a", quantity=3, conservative=8_000),
        _block("medium", "m2", "e2", "b", quantity=3, conservative=7_000),
        _block("low", "m3", "e3", "c", quantity=3, conservative=6_000),
    )
    capacity = AllocationCapacity(
        available_cash_microdollars=15_000,
        market_limits={"m1": 15_000, "m2": 15_000, "m3": 15_000},
        event_limits={"e1": 15_000, "e2": 15_000, "e3": 15_000},
        category_limits={"a": 15_000, "b": 15_000, "c": 15_000},
        total_limit_microdollars=15_000,
    )

    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        blocks=blocks,
        capacity=capacity,
        created_at=_NOW,
    )

    exhaustive = max(
        sum(
            quantity * block.conservative_profit_per_unit
            for quantity, block in zip(choice, blocks, strict=True)
        )
        for choice in product(range(4), repeat=3)
        if sum(
            quantity * block.capital_per_unit
            for quantity, block in zip(choice, blocks, strict=True)
        )
        <= capacity.total_limit_microdollars
    )
    assert plan.conservative_profit_microdollars == exhaustive
    assert plan.reserved_microdollars <= capacity.available_cash_microdollars


def test_risk_caps_hold_across_generated_single_market_portfolios() -> None:
    random = Random(19)
    caps = RiskCaps()
    for index in range(200):
        bankroll = 1_000_000_000
        existing = random.randrange(0, 50_000_001)
        requested = random.randrange(1, 20_001)
        unit_capital = random.randrange(1_000, 9_001)
        plan = allocate_blocks(
            mandate_id="campaign-1",
            strategy=StrategyId.BLIND_AGGREGATE,
            blocks=(
                _block(
                    f"signal-{index}",
                    "ticker",
                    "event",
                    "category",
                    quantity=requested,
                    price=unit_capital,
                    conservative=min(10_000, unit_capital + 500),
                ),
            ),
            capacity=AllocationCapacity(
                available_cash_microdollars=bankroll,
                market_limits={"ticker": bankroll},
                event_limits={"event": bankroll},
                category_limits={"category": bankroll},
                total_limit_microdollars=bankroll,
            ),
            created_at=_NOW,
        )
        decision = evaluate_risk(
            plan,
            contexts={
                f"signal-{index}": RiskLineContext(
                    f"signal-{index}", "ticker", "event", "category"
                )
            },
            state=_risk_state(existing=existing),
            caps=caps,
            decided_at=_NOW,
        )

        assert existing + decision.approved_reservation_microdollars <= 50_000_000
        assert decision.approved_reservation_microdollars <= 500_000_000


def test_drawdown_and_active_order_fail_closed() -> None:
    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        blocks=(_block("signal", "ticker", "event", "category", quantity=10),),
        capacity=AllocationCapacity(
            available_cash_microdollars=1_000_000,
            market_limits={"ticker": 1_000_000},
            event_limits={"event": 1_000_000},
            category_limits={"category": 1_000_000},
            total_limit_microdollars=1_000_000,
        ),
        created_at=_NOW,
    )
    drawdown = _risk_state(existing=0, equity=900_000_000)
    halted = evaluate_risk(
        plan,
        contexts={"signal": RiskLineContext("signal", "ticker", "event", "category")},
        state=drawdown,
        caps=RiskCaps(),
        decided_at=_NOW,
    )
    active = evaluate_risk(
        plan,
        contexts={
            "signal": RiskLineContext("signal", "ticker", "event", "category", True)
        },
        state=_risk_state(existing=0),
        caps=RiskCaps(),
        decided_at=_NOW,
    )

    assert halted.disposition is RiskDisposition.REJECTED
    assert halted.violations[0].code == "drawdown_halt"
    assert active.disposition is RiskDisposition.REJECTED
    assert active.violations[0].code == "active_order_exists"


def _aggregation(probability: float, lower: float, upper: float) -> AggregationResult:
    return AggregationResult(
        method="test",
        phase=ForecastPhase.BLIND_REVISION,
        probability=probability,
        interval_lower=lower,
        interval_upper=upper,
        weights={"agent": 1.0},
        disagreement=0.1,
        consensus_level=0.9,
        diagnostics={},
    )


def _block(
    signal: str,
    market: str,
    event: str,
    category: str,
    *,
    quantity: int,
    price: int = 5_000,
    conservative: int = 7_000,
) -> MarginalBlock:
    return MarginalBlock(
        signal_id=signal,
        market_id=market,
        event_id=event,
        category=category,
        quantity_units=quantity,
        price_units=price,
        point_probability_bps=min(10_000, conservative + 500),
        conservative_probability_bps=conservative,
        fee_microdollars_per_unit=0,
    )


def _risk_state(*, existing: int, equity: int = 1_000_000_000) -> PortfolioRiskState:
    return PortfolioRiskState(
        version=1,
        bankroll_microdollars=1_000_000_000,
        available_cash_microdollars=1_000_000_000,
        peak_equity_microdollars=1_000_000_000,
        equity_microdollars=equity,
        total_open_exposure_microdollars=existing,
        market_exposure_microdollars={"ticker": existing},
        event_exposure_microdollars={"event": existing},
        category_exposure_microdollars={"category": existing},
    )


def test_multi_level_lines_are_clipped_by_their_worst_unit_capital() -> None:
    blocks = (
        _block("signal", "ticker", "event", "category", quantity=100, price=5_200),
        _block("signal", "ticker", "event", "category", quantity=50, price=5_300),
    )
    plan = allocate_blocks(
        mandate_id="campaign-1",
        strategy=StrategyId.BLIND_AGGREGATE,
        blocks=blocks,
        capacity=AllocationCapacity(
            available_cash_microdollars=1_000_000_000,
            market_limits={"ticker": 1_000_000_000},
            event_limits={"event": 1_000_000_000},
            category_limits={"category": 1_000_000_000},
            total_limit_microdollars=1_000_000_000,
        ),
        created_at=_NOW,
    )
    line = plan.lines[0]
    assert line.worst_case_loss_microdollars % line.quantity_units

    decision = evaluate_risk(
        plan,
        contexts={"signal": RiskLineContext("signal", "ticker", "event", "category")},
        state=_risk_state(existing=0),
        caps=RiskCaps(),
        decided_at=_NOW,
    )

    assert decision.disposition is RiskDisposition.APPROVED
    assert decision.approved_quantity_units == 150
    assert decision.approved_reservation_microdollars >= plan.reserved_microdollars
