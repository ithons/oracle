"""Per-event PnL of settled mentions_maker fills, with an event-clustered bootstrap.

Read-only. Run from a workspace root: `.venv/bin/python scripts/maker_event_analysis.py`
"""

from __future__ import annotations

import random
import sqlite3
from collections import defaultdict
from dataclasses import dataclass

_FILLS = """
select i.mandate_id, cv.event_ticker, f.quantity_units, f.price_units, f.fee_microdollars,
    (select s.payout_price_units from settlement_versions s
     where s.contract_version_id = i.contract_version_id
     order by s.version desc limit 1)
from fills f
join order_intents i on i.id = f.order_intent_id
join contract_versions cv on cv.id = i.contract_version_id
where i.strategy = 'mentions_maker' and i.side = 'no'
"""
_RESAMPLES = 4_000
_SEED = 1


@dataclass(slots=True)
class Tally:
    contracts: float = 0.0
    sold_yes: float = 0.0
    yes_paid: float = 0.0
    pnl: float = 0.0

    def add(self, contracts: float, yes_price: float, payout: float, fee: float) -> None:
        self.contracts += contracts
        self.sold_yes += contracts * yes_price
        self.yes_paid += contracts * payout
        self.pnl += contracts * (yes_price - payout) - fee

    def line(self) -> str:
        return (
            f"n={self.contracts:8.1f} sold YES={self.sold_yes / self.contracts:.3f} "
            f"YES rate={self.yes_paid / self.contracts:.3f} pnl={self.pnl:8.2f}"
        )


def _edge_interval(events: list[Tally]) -> tuple[float, float]:
    rng = random.Random(_SEED)
    samples = []
    for _ in range(_RESAMPLES):
        picks = [rng.choice(events) for _ in events]
        sold = sum(pick.sold_yes for pick in picks)
        paid = sum(pick.yes_paid for pick in picks)
        samples.append((sold - paid) / sum(pick.contracts for pick in picks) * 100)
    samples.sort()
    return samples[_RESAMPLES // 20], samples[_RESAMPLES * 19 // 20]


def main() -> None:
    connection = sqlite3.connect("file:data/oracle.sqlite3?mode=ro", uri=True)
    events: dict[tuple[str, str], Tally] = defaultdict(Tally)
    buckets: dict[int, Tally] = defaultdict(Tally)
    total = Tally()
    for mandate, event, quantity, price, fee, payout in connection.execute(_FILLS):
        if payout is None:
            continue
        contracts, yes_price = quantity / 100, (10_000 - price) / 10_000
        for tally in (events[(mandate, event)], buckets[min(int(yes_price * 5), 4)], total):
            tally.add(contracts, yes_price, payout / 10_000, fee / 1_000_000)
    if not events:
        raise SystemExit("no settled mentions_maker fills in this database")
    print(f"all settled: {total.line()} in {len(events)} events")
    ranked = sorted(events.items(), key=lambda item: item[1].pnl)
    for (_, event), tally in (*ranked[:6], *ranked[-5:]):
        print(f"{event[:40]:40} {tally.line()}")
    print(f"positive events: {sum(tally.pnl > 0 for tally in events.values())} of {len(events)}")
    for bucket in sorted(buckets):
        print(f"sold YES {bucket / 5:.1f}-{(bucket + 1) / 5:.1f}: {buckets[bucket].line()}")
    low, high = _edge_interval(list(events.values()))
    point = (total.sold_yes - total.yes_paid) / total.contracts * 100
    print(f"edge {point:.2f}c per contract, event bootstrap 90% interval [{low:.2f}, {high:.2f}]")


if __name__ == "__main__":
    main()
