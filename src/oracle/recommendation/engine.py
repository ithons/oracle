from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from oracle.aggregation.schemas import AggregationResult
from oracle.core.time import utc_now
from oracle.core.types import JsonValue, RecommendationAction
from oracle.market.schemas import MarketStatus
from oracle.recommendation.fees import CURRENT_KALSHI_FEE_SCHEDULE, KalshiMemberType
from oracle.recommendation.schemas import (
    EdgeAudit,
    EdgeAuditRejectionReason,
    MarketReveal,
    Recommendation,
    RecommendationConfig,
    RecommendationSide,
    ShadowPolicyId,
    ShadowPolicyResult,
    SideEdgeAudit,
    TradeCandidate,
)


def recommend(
    aggregation: AggregationResult,
    reveal: MarketReveal,
    config: RecommendationConfig | None = None,
    *,
    raw_aggregation: AggregationResult | None = None,
    data_quality_blocked: bool = False,
    research_quality: Mapping[str, JsonValue] | None = None,
) -> Recommendation:
    config = config or RecommendationConfig()
    decision_time = utc_now()
    edge_set = _edge_set(aggregation, reveal, config, decision_time=decision_time)
    yes = edge_set.yes
    no = edge_set.no
    counterfactual_action, selected = _production_action(edge_set, config)
    shadow_policies = _shadow_policies(
        production_action=counterfactual_action,
        selected=selected,
        aggregation=aggregation,
        raw_aggregation=raw_aggregation,
        reveal=reveal,
        config=config,
        decision_time=decision_time,
    )
    action = (
        RecommendationAction.NO_EDGE if data_quality_blocked else counterfactual_action
    )
    audit = _edge_audit(
        edge_set,
        action=action,
        config=config,
        reveal=reveal,
        shadow_policies=shadow_policies,
        forced_rejection_reason=(
            EdgeAuditRejectionReason.DATA_QUALITY_BLOCKED
            if data_quality_blocked
            else None
        ),
        forced_blocked_side=selected.side if selected is not None else None,
    )
    diagnostics: dict[str, JsonValue] = {
        "yes_expected_edge": _json_float(yes.expected),
        "yes_conservative_edge": _json_float(yes.conservative),
        "no_expected_edge": _json_float(no.expected),
        "no_conservative_edge": _json_float(no.conservative),
        "min_edge": config.min_edge,
        "order_quantity": config.order_quantity,
        "market_status": reveal.market_status.value if reveal.market_status is not None else None,
        "quote_age_seconds": _json_float(edge_set.yes.quote_age_seconds),
        "max_quote_age_seconds": config.max_quote_age_seconds,
        "fee_schedule_id": CURRENT_KALSHI_FEE_SCHEDULE.schedule_id,
        "fee_multiplier": reveal.fee_multiplier,
        "kalshi_member_type": config.kalshi_member_type.value,
        "fee_fill_assumption": "single_fill",
        "yes_trade_fee": _json_float(yes.trade_fee),
        "yes_rounding_fee": _json_float(yes.rounding_fee),
        "yes_order_fee": _json_float(yes.order_fee),
        "yes_fee_per_contract": _json_float(yes.fee_per_contract),
        "no_trade_fee": _json_float(no.trade_fee),
        "no_rounding_fee": _json_float(no.rounding_fee),
        "no_order_fee": _json_float(no.order_fee),
        "no_fee_per_contract": _json_float(no.fee_per_contract),
        "edge_audit": audit.model_dump(mode="json"),
        "shadow_policies": [
            policy.model_dump(mode="json") for policy in shadow_policies
        ],
        "trade_candidate": (
            audit.trade_candidate.model_dump(mode="json")
            if audit.trade_candidate is not None
            else None
        ),
        "data_quality_blocked": data_quality_blocked,
        "counterfactual_production": {
            "action": counterfactual_action.value,
            "side": selected.side.value if selected is not None else None,
            "executable_price": selected.executable_price if selected is not None else None,
            "expected_edge": selected.expected if selected is not None else None,
            "conservative_edge": selected.conservative if selected is not None else None,
        },
    }
    if research_quality is not None:
        diagnostics["research_quality"] = dict(research_quality)
    if action is RecommendationAction.BUY_YES:
        return Recommendation(
            action=RecommendationAction.BUY_YES,
            executable_price=reveal.yes_ask,
            expected_edge=_edge_or_negative_inf(yes.expected),
            conservative_edge=_edge_or_negative_inf(yes.conservative),
            consensus_level=aggregation.consensus_level,
            liquidity_note=_execution_note(yes),
            diagnostics=diagnostics,
        )
    if action is RecommendationAction.BUY_NO:
        return Recommendation(
            action=RecommendationAction.BUY_NO,
            executable_price=reveal.no_ask,
            expected_edge=_edge_or_negative_inf(no.expected),
            conservative_edge=_edge_or_negative_inf(no.conservative),
            consensus_level=aggregation.consensus_level,
            liquidity_note=_execution_note(no),
            diagnostics=diagnostics,
        )
    best_expected = max(_edge_or_negative_inf(yes.expected), _edge_or_negative_inf(no.expected))
    best_conservative = max(
        _edge_or_negative_inf(yes.conservative),
        _edge_or_negative_inf(no.conservative),
    )
    return Recommendation(
        action=RecommendationAction.NO_EDGE,
        executable_price=None,
        expected_edge=best_expected,
        conservative_edge=best_conservative,
        consensus_level=aggregation.consensus_level,
        liquidity_note=_execution_note(edge_set.best_by_expected()),
        diagnostics=diagnostics,
    )


@dataclass(frozen=True)
class _Edge:
    side: RecommendationSide
    probability: float
    conservative_probability: float
    executable_price: float | None
    midpoint_price: float | None
    expected: float | None
    conservative: float | None
    break_even_probability: float | None
    actionable_probability: float | None
    available_quantity: float | None
    required_quantity: float
    trade_fee: float | None
    rounding_fee: float | None
    order_fee: float | None
    fee_per_contract: float | None
    market_active: bool
    quote_fresh: bool
    quote_age_seconds: float | None

    def has_sufficient_quantity(self) -> bool:
        return (
            self.available_quantity is not None
            and self.available_quantity >= self.required_quantity
        )

    def execution_eligible(self) -> bool:
        return self.market_active and self.quote_fresh and self.has_sufficient_quantity()

    def is_actionable(self, min_edge: float) -> bool:
        return (
            self.execution_eligible()
            and self.executable_price is not None
            and self.expected is not None
            and self.conservative is not None
            and self.expected >= min_edge
            and self.conservative >= min_edge
        )

    def point_edge_clears(self, min_edge: float) -> bool:
        return self.expected is not None and self.expected >= min_edge

    def conservative_edge_clears(self, min_edge: float) -> bool:
        return self.conservative is not None and self.conservative >= min_edge


@dataclass(frozen=True)
class _EdgeSet:
    yes: _Edge
    no: _Edge

    def best_by_expected(self) -> _Edge:
        if _edge_or_negative_inf(self.yes.expected) >= _edge_or_negative_inf(self.no.expected):
            return self.yes
        return self.no

    def best_actionable(self, min_edge: float) -> _Edge | None:
        yes_actionable = self.yes.is_actionable(min_edge)
        no_actionable = self.no.is_actionable(min_edge)
        if yes_actionable and (
            not no_actionable
            or _edge_or_negative_inf(self.yes.expected)
            >= _edge_or_negative_inf(self.no.expected)
        ):
            return self.yes
        if no_actionable:
            return self.no
        return None


def _edge_set(
    aggregation: AggregationResult,
    reveal: MarketReveal,
    config: RecommendationConfig,
    *,
    interval_fraction: float = 1.0,
    decision_time: datetime,
) -> _EdgeSet:
    if reveal.fee_schedule_id != CURRENT_KALSHI_FEE_SCHEDULE.schedule_id:
        raise ValueError(f"unsupported Kalshi fee schedule: {reveal.fee_schedule_id}")
    quote_age_seconds = _quote_age_seconds(reveal, decision_time)
    market_active = reveal.market_status is MarketStatus.ACTIVE
    quote_fresh = (
        quote_age_seconds is not None
        and quote_age_seconds <= config.max_quote_age_seconds
    )
    yes_conservative_probability = _interpolate_conservative_probability(
        point_probability=aggregation.probability,
        full_conservative_probability=aggregation.interval_lower,
        interval_fraction=interval_fraction,
    )
    no_point_probability = 1.0 - aggregation.probability
    no_full_conservative_probability = 1.0 - aggregation.interval_upper
    no_conservative_probability = _interpolate_conservative_probability(
        point_probability=no_point_probability,
        full_conservative_probability=no_full_conservative_probability,
        interval_fraction=interval_fraction,
    )
    return _EdgeSet(
        yes=_side_edge(
            side=RecommendationSide.YES,
            probability=aggregation.probability,
            conservative_probability=yes_conservative_probability,
            executable_price=reveal.yes_ask,
            midpoint_price=_midpoint(reveal.yes_bid, reveal.yes_ask),
            available_quantity=reveal.yes_ask_quantity,
            required_quantity=config.order_quantity,
            fee_multiplier=reveal.fee_multiplier,
            member_type=config.kalshi_member_type,
            market_active=market_active,
            quote_fresh=quote_fresh,
            quote_age_seconds=quote_age_seconds,
            buffer=config.uncertainty_buffer,
            min_edge=config.min_edge,
        ),
        no=_side_edge(
            side=RecommendationSide.NO,
            probability=no_point_probability,
            conservative_probability=no_conservative_probability,
            executable_price=reveal.no_ask,
            midpoint_price=_midpoint(reveal.no_bid, reveal.no_ask),
            available_quantity=reveal.no_ask_quantity,
            required_quantity=config.order_quantity,
            fee_multiplier=reveal.fee_multiplier,
            member_type=config.kalshi_member_type,
            market_active=market_active,
            quote_fresh=quote_fresh,
            quote_age_seconds=quote_age_seconds,
            buffer=config.uncertainty_buffer,
            min_edge=config.min_edge,
        ),
    )


def _side_edge(
    *,
    side: RecommendationSide,
    probability: float,
    conservative_probability: float,
    executable_price: float | None,
    midpoint_price: float | None,
    available_quantity: float | None,
    required_quantity: float,
    fee_multiplier: float,
    member_type: KalshiMemberType,
    market_active: bool,
    quote_fresh: bool,
    quote_age_seconds: float | None,
    buffer: float,
    min_edge: float,
) -> _Edge:
    fee_quote = (
        None
        if executable_price is None
        else CURRENT_KALSHI_FEE_SCHEDULE.quote(
            price=Decimal(str(executable_price)),
            quantity=Decimal(str(required_quantity)),
            fee_multiplier=Decimal(str(fee_multiplier)),
            member_type=member_type,
        )
    )
    order_fee = float(fee_quote.order_fee) if fee_quote is not None else None
    trade_fee = float(fee_quote.trade_fee) if fee_quote is not None else None
    rounding_fee = float(fee_quote.rounding_fee) if fee_quote is not None else None
    fee_per_contract = (
        float(fee_quote.fee_per_contract) if fee_quote is not None else None
    )
    if executable_price is None:
        return _Edge(
            side=side,
            probability=probability,
            conservative_probability=conservative_probability,
            executable_price=None,
            midpoint_price=midpoint_price,
            expected=None,
            conservative=None,
            break_even_probability=None,
            actionable_probability=None,
            available_quantity=available_quantity,
            required_quantity=required_quantity,
            trade_fee=trade_fee,
            rounding_fee=rounding_fee,
            order_fee=order_fee,
            fee_per_contract=fee_per_contract,
            market_active=market_active,
            quote_fresh=quote_fresh,
            quote_age_seconds=quote_age_seconds,
        )
    assert fee_per_contract is not None
    expected = probability - executable_price - fee_per_contract
    conservative = (
        conservative_probability - executable_price - fee_per_contract - buffer
    )
    return _Edge(
        side=side,
        probability=probability,
        conservative_probability=conservative_probability,
        executable_price=executable_price,
        midpoint_price=midpoint_price,
        expected=expected,
        conservative=conservative,
        break_even_probability=executable_price + fee_per_contract,
        actionable_probability=executable_price + fee_per_contract + buffer + min_edge,
        available_quantity=available_quantity,
        required_quantity=required_quantity,
        trade_fee=trade_fee,
        rounding_fee=rounding_fee,
        order_fee=order_fee,
        fee_per_contract=fee_per_contract,
        market_active=market_active,
        quote_fresh=quote_fresh,
        quote_age_seconds=quote_age_seconds,
    )


def _production_action(
    edge_set: _EdgeSet,
    config: RecommendationConfig,
) -> tuple[RecommendationAction, _Edge | None]:
    actionable = edge_set.best_actionable(config.min_edge)
    if actionable is None:
        return RecommendationAction.NO_EDGE, None
    if actionable.side is RecommendationSide.YES:
        return RecommendationAction.BUY_YES, actionable
    return RecommendationAction.BUY_NO, actionable


def _shadow_policies(
    *,
    production_action: RecommendationAction,
    selected: _Edge | None,
    aggregation: AggregationResult,
    raw_aggregation: AggregationResult | None,
    reveal: MarketReveal,
    config: RecommendationConfig,
    decision_time: datetime,
) -> tuple[ShadowPolicyResult, ...]:
    final_edges = _edge_set(
        aggregation,
        reveal,
        config,
        decision_time=decision_time,
    )
    half_interval_edges = _edge_set(
        aggregation,
        reveal,
        config,
        interval_fraction=0.5,
        decision_time=decision_time,
    )
    policies = [
        _policy_result(
            policy_id=ShadowPolicyId.CURRENT_CONSERVATIVE,
            action=production_action,
            selected=selected,
            rejection_reason=_primary_rejection_reason(
                final_edges,
                action=production_action,
                config=config,
                reveal=reveal,
            ),
        ),
        _policy_result_from_edges(
            policy_id=ShadowPolicyId.POINT_EDGE_ONLY,
            edge_set=final_edges,
            config=config,
            conservative_required=False,
            reveal=reveal,
        ),
        _policy_result_from_edges(
            policy_id=ShadowPolicyId.HALF_INTERVAL,
            edge_set=half_interval_edges,
            config=config,
            conservative_required=True,
            reveal=reveal,
        ),
        _raw_blind_policy(
            raw_aggregation,
            reveal,
            config,
            decision_time=decision_time,
        ),
    ]
    return tuple(policies)


def _policy_result_from_edges(
    *,
    policy_id: ShadowPolicyId,
    edge_set: _EdgeSet,
    config: RecommendationConfig,
    conservative_required: bool,
    reveal: MarketReveal,
) -> ShadowPolicyResult:
    selected = _best_shadow_edge(edge_set, config, conservative_required=conservative_required)
    if selected is None:
        return _policy_result(
            policy_id=policy_id,
            action=RecommendationAction.NO_EDGE,
            selected=None,
            rejection_reason=_primary_rejection_reason(
                edge_set,
                action=RecommendationAction.NO_EDGE,
                config=config,
                reveal=reveal,
                conservative_required=conservative_required,
            ),
        )
    return _policy_result(
        policy_id=policy_id,
        action=(
            RecommendationAction.BUY_YES
            if selected.side is RecommendationSide.YES
            else RecommendationAction.BUY_NO
        ),
        selected=selected,
        rejection_reason=None,
    )


def _raw_blind_policy(
    raw_aggregation: AggregationResult | None,
    reveal: MarketReveal,
    config: RecommendationConfig,
    *,
    decision_time: datetime,
) -> ShadowPolicyResult:
    if raw_aggregation is None:
        return ShadowPolicyResult(
            policy_id=ShadowPolicyId.RAW_BLIND_ONLY,
            action=RecommendationAction.NO_EDGE,
            available=False,
            primary_rejection_reason=None,
            note="Raw blind aggregation was unavailable to the recommendation engine.",
        )
    return _policy_result_from_edges(
        policy_id=ShadowPolicyId.RAW_BLIND_ONLY,
        edge_set=_edge_set(
            raw_aggregation,
            reveal,
            config,
            decision_time=decision_time,
        ),
        config=config,
        conservative_required=True,
        reveal=reveal,
    )


def _best_shadow_edge(
    edge_set: _EdgeSet,
    config: RecommendationConfig,
    *,
    conservative_required: bool,
) -> _Edge | None:
    candidates = (edge_set.yes, edge_set.no)
    actionable = [
        edge
        for edge in candidates
        if edge.execution_eligible()
        and edge.point_edge_clears(config.min_edge)
        and (
            not conservative_required
            or edge.conservative_edge_clears(config.min_edge)
        )
    ]
    if not actionable:
        return None
    return max(actionable, key=lambda edge: _edge_or_negative_inf(edge.expected))


def _policy_result(
    *,
    policy_id: ShadowPolicyId,
    action: RecommendationAction,
    selected: _Edge | None,
    rejection_reason: EdgeAuditRejectionReason | None,
    note: str | None = None,
) -> ShadowPolicyResult:
    return ShadowPolicyResult(
        policy_id=policy_id,
        action=action,
        side=selected.side if selected is not None else None,
        executable_price=selected.executable_price if selected is not None else None,
        expected_edge=selected.expected if selected is not None else None,
        conservative_edge=selected.conservative if selected is not None else None,
        primary_rejection_reason=rejection_reason,
        note=note,
    )


def _edge_audit(
    edge_set: _EdgeSet,
    *,
    action: RecommendationAction,
    config: RecommendationConfig,
    reveal: MarketReveal,
    shadow_policies: tuple[ShadowPolicyResult, ...],
    forced_rejection_reason: EdgeAuditRejectionReason | None = None,
    forced_blocked_side: RecommendationSide | None = None,
) -> EdgeAudit:
    primary_reason = forced_rejection_reason or _primary_rejection_reason(
        edge_set, action=action, config=config, reveal=reveal
    )
    primary_side = (
        None
        if action is not RecommendationAction.NO_EDGE
        else forced_blocked_side or edge_set.best_by_expected().side
    )
    return EdgeAudit(
        primary_rejection_reason=primary_reason,
        primary_blocked_side=primary_side,
        yes=_side_audit(edge_set.yes, config=config, reveal=reveal),
        no=_side_audit(edge_set.no, config=config, reveal=reveal),
        shadow_policies=shadow_policies,
        trade_candidate=_trade_candidate(edge_set, action=action, config=config),
    )


def _side_audit(
    edge: _Edge,
    *,
    config: RecommendationConfig,
    reveal: MarketReveal,
) -> SideEdgeAudit:
    point_edge_clears = edge.point_edge_clears(config.min_edge)
    conservative_edge_clears = edge.conservative_edge_clears(config.min_edge)
    midpoint_edge = (
        None
        if edge.midpoint_price is None or edge.fee_per_contract is None
        else edge.probability - edge.midpoint_price - edge.fee_per_contract
    )
    spread_fee_blocked = (
        edge.expected is not None
        and not point_edge_clears
        and midpoint_edge is not None
        and midpoint_edge >= config.min_edge
    )
    return SideEdgeAudit(
        side=edge.side,
        executable_price=edge.executable_price,
        probability=edge.probability,
        conservative_probability=edge.conservative_probability,
        midpoint_price=edge.midpoint_price,
        expected_edge=edge.expected,
        conservative_edge=edge.conservative,
        break_even_probability=edge.break_even_probability,
        actionable_probability=edge.actionable_probability,
        available_quantity=edge.available_quantity,
        required_quantity=edge.required_quantity,
        trade_fee=edge.trade_fee,
        rounding_fee=edge.rounding_fee,
        order_fee=edge.order_fee,
        fee_per_contract=edge.fee_per_contract,
        market_active=edge.market_active,
        quote_fresh=edge.quote_fresh,
        missing_executable_price=edge.executable_price is None,
        spread_fee_blocked=spread_fee_blocked,
        uncertainty_blocked=point_edge_clears and not conservative_edge_clears,
        liquidity_blocked=not edge.has_sufficient_quantity(),
        point_edge_clears=point_edge_clears,
        conservative_edge_clears=conservative_edge_clears,
    )


def _primary_rejection_reason(
    edge_set: _EdgeSet,
    *,
    action: RecommendationAction,
    config: RecommendationConfig,
    reveal: MarketReveal,
    conservative_required: bool = True,
) -> EdgeAuditRejectionReason | None:
    if action is not RecommendationAction.NO_EDGE:
        return None
    best = edge_set.best_by_expected()
    best_audit = _side_audit(best, config=config, reveal=reveal)
    if not best_audit.market_active:
        return EdgeAuditRejectionReason.MARKET_NOT_ACTIVE
    if not best_audit.quote_fresh:
        return EdgeAuditRejectionReason.STALE_QUOTE
    if best_audit.missing_executable_price:
        return EdgeAuditRejectionReason.MISSING_EXECUTABLE_PRICE
    if best_audit.liquidity_blocked:
        return EdgeAuditRejectionReason.INSUFFICIENT_QUANTITY
    if best_audit.spread_fee_blocked:
        return EdgeAuditRejectionReason.SPREAD_FEE_BLOCKED
    if not best_audit.point_edge_clears:
        return EdgeAuditRejectionReason.NO_BELIEF_EDGE
    if conservative_required and best_audit.uncertainty_blocked:
        return EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED
    return EdgeAuditRejectionReason.NO_BELIEF_EDGE


def _trade_candidate(
    edge_set: _EdgeSet,
    *,
    action: RecommendationAction,
    config: RecommendationConfig,
) -> TradeCandidate | None:
    if action is not RecommendationAction.NO_EDGE:
        return None
    candidates = [
        edge
        for edge in (edge_set.yes, edge_set.no)
        if edge.execution_eligible()
        and edge.point_edge_clears(config.min_edge)
        and not edge.conservative_edge_clears(config.min_edge)
        and edge.executable_price is not None
        and edge.expected is not None
        and edge.conservative is not None
        and edge.break_even_probability is not None
        and edge.actionable_probability is not None
    ]
    if not candidates:
        return None
    selected = max(candidates, key=lambda edge: _edge_or_negative_inf(edge.expected))
    assert selected.executable_price is not None
    assert selected.expected is not None
    assert selected.conservative is not None
    assert selected.break_even_probability is not None
    assert selected.actionable_probability is not None
    return TradeCandidate(
        action=(
            RecommendationAction.BUY_YES
            if selected.side is RecommendationSide.YES
            else RecommendationAction.BUY_NO
        ),
        side=selected.side,
        executable_price=selected.executable_price,
        probability=selected.probability,
        conservative_probability=selected.conservative_probability,
        point_edge=selected.expected,
        conservative_edge=selected.conservative,
        conservative_shortfall=max(0.0, config.min_edge - selected.conservative),
        uncertainty_gap=max(0.0, selected.expected - selected.conservative),
        break_even_probability=selected.break_even_probability,
        actionable_probability=selected.actionable_probability,
        note=(
            "Production rejected this as NO EDGE because the point estimate cleared "
            "the edge threshold, but the conservative uncertainty-adjusted edge did not."
        ),
    )


def _interpolate_conservative_probability(
    *,
    point_probability: float,
    full_conservative_probability: float,
    interval_fraction: float,
) -> float:
    fraction = min(1.0, max(0.0, interval_fraction))
    return point_probability - ((point_probability - full_conservative_probability) * fraction)


def _midpoint(bid: float | None, ask: float | None) -> float | None:
    if bid is None or ask is None:
        return None
    return (bid + ask) / 2.0


def _edge_or_negative_inf(value: float | None) -> float:
    return value if value is not None else float("-inf")


def _json_float(value: float | None) -> JsonValue:
    return value


def _quote_age_seconds(reveal: MarketReveal, decision_time: datetime) -> float | None:
    quoted_at = reveal.quoted_at
    if quoted_at is None or quoted_at.utcoffset() is None:
        return None
    age = (decision_time - quoted_at).total_seconds() + reveal.staleness_seconds
    return max(0.0, age)


def _execution_note(edge: _Edge) -> str | None:
    if not edge.market_active:
        return "Only active markets are eligible for a recommendation."
    if not edge.quote_fresh:
        if edge.quote_age_seconds is None:
            return "The executable quote timestamp was unavailable."
        return f"The executable quote was {edge.quote_age_seconds:.1f} seconds old."
    if edge.executable_price is None:
        return "No executable ask was available in the orderbook."
    if not edge.has_sufficient_quantity():
        available = edge.available_quantity or 0.0
        return (
            f"Only {available:g} contracts were available at the best ask; "
            f"{edge.required_quantity:g} were required."
        )
    return None
