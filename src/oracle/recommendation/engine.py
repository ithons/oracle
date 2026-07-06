from __future__ import annotations

from dataclasses import dataclass

from oracle.aggregation.schemas import AggregationResult
from oracle.core.types import JsonValue, RecommendationAction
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
) -> Recommendation:
    config = config or RecommendationConfig()
    edge_set = _edge_set(aggregation, reveal, config)
    yes = edge_set.yes
    no = edge_set.no
    action, selected = _production_action(edge_set, config)
    shadow_policies = _shadow_policies(
        production_action=action,
        selected=selected,
        aggregation=aggregation,
        raw_aggregation=raw_aggregation,
        reveal=reveal,
        config=config,
    )
    audit = _edge_audit(
        edge_set,
        action=action,
        config=config,
        reveal=reveal,
        shadow_policies=shadow_policies,
    )
    diagnostics: dict[str, JsonValue] = {
        "yes_expected_edge": _json_float(yes.expected),
        "yes_conservative_edge": _json_float(yes.conservative),
        "no_expected_edge": _json_float(no.expected),
        "no_conservative_edge": _json_float(no.conservative),
        "min_edge": config.min_edge,
        "edge_audit": audit.model_dump(mode="json"),
        "shadow_policies": [
            policy.model_dump(mode="json") for policy in shadow_policies
        ],
        "trade_candidate": (
            audit.trade_candidate.model_dump(mode="json")
            if audit.trade_candidate is not None
            else None
        ),
    }
    if action is RecommendationAction.BUY_YES:
        return Recommendation(
            action=RecommendationAction.BUY_YES,
            executable_price=reveal.yes_ask,
            expected_edge=_edge_or_negative_inf(yes.expected),
            conservative_edge=_edge_or_negative_inf(yes.conservative),
            confidence=aggregation.consensus_level,
            liquidity_note=_liquidity_note(reveal),
            diagnostics=diagnostics,
        )
    if action is RecommendationAction.BUY_NO:
        return Recommendation(
            action=RecommendationAction.BUY_NO,
            executable_price=reveal.no_ask,
            expected_edge=_edge_or_negative_inf(no.expected),
            conservative_edge=_edge_or_negative_inf(no.conservative),
            confidence=aggregation.consensus_level,
            liquidity_note=_liquidity_note(reveal),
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
        confidence=aggregation.consensus_level,
        liquidity_note=_liquidity_note(reveal),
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

    def is_actionable(self, min_edge: float) -> bool:
        return (
            self.expected is not None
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
) -> _EdgeSet:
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
            fee=reveal.fee_per_contract,
            buffer=config.uncertainty_buffer,
            min_edge=config.min_edge,
        ),
        no=_side_edge(
            side=RecommendationSide.NO,
            probability=no_point_probability,
            conservative_probability=no_conservative_probability,
            executable_price=reveal.no_ask,
            midpoint_price=_midpoint(reveal.no_bid, reveal.no_ask),
            fee=reveal.fee_per_contract,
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
    fee: float,
    buffer: float,
    min_edge: float,
) -> _Edge:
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
        )
    expected = probability - executable_price - fee
    conservative = conservative_probability - executable_price - fee - buffer
    return _Edge(
        side=side,
        probability=probability,
        conservative_probability=conservative_probability,
        executable_price=executable_price,
        midpoint_price=midpoint_price,
        expected=expected,
        conservative=conservative,
        break_even_probability=executable_price + fee,
        actionable_probability=executable_price + fee + buffer + min_edge,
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
) -> tuple[ShadowPolicyResult, ...]:
    final_edges = _edge_set(aggregation, reveal, config)
    half_interval_edges = _edge_set(aggregation, reveal, config, interval_fraction=0.5)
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
        _raw_blind_policy(raw_aggregation, reveal, config),
        _policy_result(
            policy_id=ShadowPolicyId.NO_DEPTH_ALLOWED,
            action=production_action,
            selected=selected,
            rejection_reason=_primary_rejection_reason(
                final_edges,
                action=production_action,
                config=config,
                reveal=reveal,
            ),
            note="Equivalent to production until a hard depth gate is introduced.",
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
        edge_set=_edge_set(raw_aggregation, reveal, config),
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
        if edge.point_edge_clears(config.min_edge)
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
) -> EdgeAudit:
    primary_reason = _primary_rejection_reason(
        edge_set,
        action=action,
        config=config,
        reveal=reveal,
    )
    primary_side = (
        None
        if action is not RecommendationAction.NO_EDGE
        else edge_set.best_by_expected().side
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
        if edge.midpoint_price is None
        else edge.probability - edge.midpoint_price - reveal.fee_per_contract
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
        missing_executable_price=edge.executable_price is None,
        spread_fee_blocked=spread_fee_blocked,
        uncertainty_blocked=point_edge_clears and not conservative_edge_clears,
        liquidity_blocked=reveal.depth is None or reveal.depth <= 0,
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
    if best_audit.missing_executable_price:
        return EdgeAuditRejectionReason.MISSING_EXECUTABLE_PRICE
    if best_audit.spread_fee_blocked:
        return EdgeAuditRejectionReason.SPREAD_FEE_BLOCKED
    if not best_audit.point_edge_clears:
        return EdgeAuditRejectionReason.NO_BELIEF_EDGE
    if conservative_required and best_audit.uncertainty_blocked:
        return EdgeAuditRejectionReason.UNCERTAINTY_BLOCKED
    if best_audit.liquidity_blocked:
        return EdgeAuditRejectionReason.LIQUIDITY_BLOCKED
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
        if edge.point_edge_clears(config.min_edge)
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


def _liquidity_note(reveal: MarketReveal) -> str | None:
    if reveal.depth is None:
        return "Orderbook depth was unavailable."
    if reveal.depth <= 0:
        return "No displayed depth at the executable price."
    return None
