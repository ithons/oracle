from __future__ import annotations

from datetime import datetime

from oracle.core.hashing import sha256_json
from oracle.trading.schemas import (
    Fill,
    LedgerAccount,
    LedgerPosting,
    LedgerTransaction,
    OutcomeSide,
    Position,
    SettlementVersion,
    hash_model,
)


def opening_balance_transaction(
    *,
    portfolio_id: str,
    mandate_id: str,
    bankroll_microdollars: int,
    occurred_at: datetime,
) -> LedgerTransaction:
    if bankroll_microdollars <= 0:
        raise ValueError("opening bankroll must be positive")
    return _transaction(
        portfolio_id=portfolio_id,
        sequence=1,
        occurred_at=occurred_at,
        previous_hash=None,
        identity={"kind": "opening_balance", "mandate": mandate_id},
        postings=(
            LedgerPosting(
                account=LedgerAccount.CASH,
                amount_microdollars=bankroll_microdollars,
                reference_type="campaign_mandate",
                reference_id=mandate_id,
            ),
            LedgerPosting(
                account=LedgerAccount.CAPITAL,
                amount_microdollars=-bankroll_microdollars,
                reference_type="campaign_mandate",
                reference_id=mandate_id,
            ),
        ),
    )


def reservation_transaction(
    *,
    portfolio_id: str,
    order_intent_id: str,
    amount_microdollars: int,
    sequence: int,
    occurred_at: datetime,
    previous_hash: str | None,
) -> LedgerTransaction:
    if amount_microdollars <= 0:
        raise ValueError("reservation amount must be positive")
    return _transaction(
        portfolio_id=portfolio_id,
        sequence=sequence,
        occurred_at=occurred_at,
        previous_hash=previous_hash,
        identity={"kind": "reservation", "intent": order_intent_id},
        postings=(
            LedgerPosting(
                account=LedgerAccount.CASH,
                amount_microdollars=-amount_microdollars,
                reference_type="order_intent",
                reference_id=order_intent_id,
            ),
            LedgerPosting(
                account=LedgerAccount.RESERVED_CASH,
                amount_microdollars=amount_microdollars,
                reference_type="order_intent",
                reference_id=order_intent_id,
            ),
        ),
    )


def fill_transaction(
    *,
    portfolio_id: str,
    fill: Fill,
    sequence: int,
    previous_hash: str | None,
) -> LedgerTransaction:
    total = fill.principal_microdollars + fill.fee_microdollars
    postings = [
        LedgerPosting(
            account=LedgerAccount.RESERVED_CASH,
            amount_microdollars=-total,
            reference_type="fill",
            reference_id=fill.id,
        ),
        LedgerPosting(
            account=LedgerAccount.POSITION_COST,
            amount_microdollars=fill.principal_microdollars,
            reference_type="fill",
            reference_id=fill.id,
        ),
    ]
    if fill.fee_microdollars:
        postings.append(
            LedgerPosting(
                account=LedgerAccount.FEES,
                amount_microdollars=fill.fee_microdollars,
                reference_type="fill",
                reference_id=fill.id,
            )
        )
    return _transaction(
        portfolio_id=portfolio_id,
        sequence=sequence,
        occurred_at=fill.filled_at,
        previous_hash=previous_hash,
        identity={"kind": "fill", "fill": fill.id},
        postings=tuple(postings),
    )


def release_transaction(
    *,
    portfolio_id: str,
    order_intent_id: str,
    amount_microdollars: int,
    sequence: int,
    occurred_at: datetime,
    previous_hash: str | None,
) -> LedgerTransaction | None:
    if amount_microdollars < 0:
        raise ValueError("released reservation cannot be negative")
    if amount_microdollars == 0:
        return None
    return _transaction(
        portfolio_id=portfolio_id,
        sequence=sequence,
        occurred_at=occurred_at,
        previous_hash=previous_hash,
        identity={"kind": "release", "intent": order_intent_id},
        postings=(
            LedgerPosting(
                account=LedgerAccount.RESERVED_CASH,
                amount_microdollars=-amount_microdollars,
                reference_type="order_intent",
                reference_id=order_intent_id,
            ),
            LedgerPosting(
                account=LedgerAccount.CASH,
                amount_microdollars=amount_microdollars,
                reference_type="order_intent",
                reference_id=order_intent_id,
            ),
        ),
    )


def settlement_transaction(
    *,
    portfolio_id: str,
    position: Position,
    settlement: SettlementVersion,
    sequence: int,
    previous_hash: str | None,
    prior_settlement: SettlementVersion | None = None,
) -> LedgerTransaction | None:
    payout_price = _side_payout_price(position.side, settlement.payout_price_units)
    payout = payout_price * position.quantity_units
    if prior_settlement is not None:
        prior_price = _side_payout_price(position.side, prior_settlement.payout_price_units)
        delta = payout - prior_price * position.quantity_units
        if delta == 0:
            return None
        return _transaction(
            portfolio_id=portfolio_id,
            sequence=sequence,
            occurred_at=settlement.observed_at,
            previous_hash=previous_hash,
            identity={"kind": "settlement_correction", "settlement": settlement.id},
            postings=(
                LedgerPosting(
                    account=LedgerAccount.CASH,
                    amount_microdollars=delta,
                    reference_type="settlement",
                    reference_id=settlement.id,
                ),
                LedgerPosting(
                    account=LedgerAccount.PNL_CORRECTION,
                    amount_microdollars=-delta,
                    reference_type="settlement",
                    reference_id=settlement.id,
                ),
            ),
        )
    initial_postings = [
        LedgerPosting(
            account=LedgerAccount.POSITION_COST,
            amount_microdollars=-position.cost_microdollars,
            reference_type="settlement",
            reference_id=settlement.id,
        )
    ]
    if payout:
        initial_postings.append(
            LedgerPosting(
                account=LedgerAccount.CASH,
                amount_microdollars=payout,
                reference_type="settlement",
                reference_id=settlement.id,
            )
        )
    pnl = position.cost_microdollars - payout
    if pnl:
        initial_postings.append(
            LedgerPosting(
                account=LedgerAccount.SETTLEMENT,
                amount_microdollars=pnl,
                reference_type="settlement",
                reference_id=settlement.id,
            )
        )
    return _transaction(
        portfolio_id=portfolio_id,
        sequence=sequence,
        occurred_at=settlement.observed_at,
        previous_hash=previous_hash,
        identity={"kind": "settlement", "settlement": settlement.id},
        postings=tuple(initial_postings),
    )


def _transaction(
    *,
    portfolio_id: str,
    sequence: int,
    occurred_at: datetime,
    previous_hash: str | None,
    identity: dict[str, str],
    postings: tuple[LedgerPosting, ...],
) -> LedgerTransaction:
    digest = sha256_json(
        {"portfolio": portfolio_id, "sequence": sequence, **identity}
    )
    draft = LedgerTransaction.model_construct(
        id=f"ledger_{digest[:32]}",
        portfolio_id=portfolio_id,
        sequence=sequence,
        occurred_at=occurred_at,
        postings=postings,
        previous_hash=previous_hash,
        transaction_hash="0" * 64,
    )
    return LedgerTransaction.model_validate(
        {**draft.model_dump(), "transaction_hash": hash_model(draft, "transaction_hash")}
    )


def _side_payout_price(side: OutcomeSide, yes_payout_price_units: int) -> int:
    return (
        yes_payout_price_units
        if side is OutcomeSide.YES
        else 10_000 - yes_payout_price_units
    )
