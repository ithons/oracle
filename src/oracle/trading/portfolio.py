from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.trading.paper import exact_orderbook
from oracle.trading.schemas import OutcomeSide, Position, Valuation
from oracle.venue.kalshi.fees import incremental_taker_fees_microdollars


def campaign_portfolio_id(mandate_id: str, strategy: str) -> str:
    """Ledger portfolio of one mandate strategy; must match campaign decisions."""
    return f"portfolio_{mandate_id}_{strategy}"


def executable_exit_valuation(
    position: Position,
    *,
    orderbook_payload: dict[str, JsonValue],
    valued_at: datetime,
    fee_multiplier: Decimal = Decimal(1),
) -> Valuation:
    yes_bids, no_bids = exact_orderbook(orderbook_payload)
    bids = yes_bids if position.side is OutcomeSide.YES else no_bids
    remaining = position.quantity_units
    levels: list[tuple[int, int]] = []
    for price_units, available in sorted(bids, reverse=True):
        quantity = min(remaining, available)
        if quantity:
            levels.append((price_units, quantity))
            remaining -= quantity
        if remaining == 0:
            break
    snapshot_hash = sha256_json(orderbook_payload)
    # Time is part of the identity: an unchanged book on the next poll is a new
    # observation, not a conflicting rewrite of the previous one.
    valuation_id = (
        "valuation_"
        + sha256_json(
            {
                "position": position.id,
                "position_version": position.version,
                "book": snapshot_hash,
                "valued_at": valued_at.isoformat(),
            }
        )[:32]
    )
    if remaining:
        return Valuation(
            id=valuation_id,
            position_id=position.id,
            valued_at=valued_at,
            executable_exit_price_units=None,
            exit_fee_microdollars=0,
            market_value_microdollars=0,
            unrealized_pnl_microdollars=-(position.cost_microdollars + position.fees_microdollars),
            source_snapshot_hash=snapshot_hash,
        )
    fees = incremental_taker_fees_microdollars(
        tuple(levels), fee_multiplier=fee_multiplier, purchase=False
    )
    gross = sum(price * quantity for price, quantity in levels)
    fee = sum(fees)
    value = gross - fee
    average_price = gross // position.quantity_units
    return Valuation(
        id=valuation_id,
        position_id=position.id,
        valued_at=valued_at,
        executable_exit_price_units=average_price,
        exit_fee_microdollars=fee,
        market_value_microdollars=value,
        unrealized_pnl_microdollars=(
            value - position.cost_microdollars - position.fees_microdollars
        ),
        source_snapshot_hash=snapshot_hash,
    )
