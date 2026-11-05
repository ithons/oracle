# Research report: market-making

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

## Market-making research for Oracle: findings

**Verdict:** I found no positive edge. A simple passive quoter that sits one tick inside the best bid and re-pegs every minute nets about zero at small size, under both the pessimistic and optimistic fill bounds. At full size it loses significantly. The half-spread it earns is almost entirely lost to adverse selection. Maker fees are not the binding constraint. Choosing the side by the favorite-longshot bias adds nothing. I do not recommend building this into Oracle as a strategy.

**Method.** I replayed recorded trade prints against minute-candle quotes for 280 settled markets.
- Each minute the rule re-pegs a bid one tick inside the best bid, or joins the best bid when the spread is only one tick. It uses the market's own tick table (`price_ranges`).
- **Pessimistic fill:** an opposite-side taker print strictly through our price. The fill size is the volume printed through us.
- **Optimistic fill:** a print at our price, assuming we are first in the queue.
- Block trades are excluded; the sample turned out to contain none.
- Positions hold to settlement. The alternative exit sells at the bid about an hour later, as a taker, paying the taker fee.
- Fees come from Oracle's own code: `FeePolicy.maker_multiplier` (0.25x for `quadratic_with_maker_fees`, 0.5x for combo, 0 for plain `quadratic`) and `taker_trade_fee_microdollars` / `accumulate_order_rounding`, applied per order with each minute treated as one order. Fees are resolved at fill time from `/series/fee_changes` history plus event overrides.
- Confidence intervals are 95%, from a bootstrap that resamples events (2000 reps).
- Size cap is 10 contracts per window and side, with an uncapped run for capacity.

### Results at 10 contracts per window (both quoting sides)

**Cleanest cut, excluding 15-minute markets and windows within 1h of close (120 events):**

| | Fill rate | PnL per $ at settlement | Mark-to-mid after 60m, per $ |
|---|---|---|---|
| Pessimistic | 38% of windows | +1.1% [−3.1, +5.4] | −0.6% [−2.0, +0.8] |
| Optimistic | 67% of windows | +1.4% [−1.5, +4.2] | +0.2% [−0.6, +1.1] |

Per contract in the pessimistic case:
- Half-spread captured: +1.72c.
- Price move against us 60 minutes after the fill (the markout): +0.11c relative to our fill price, so adverse selection is about 1.6c.
- Fee: 0.12c.
- Net: about 0.

**All markets (161 events):**
- **Settlement PnL:** pessimistic −0.5% per $ [−3.7, +2.9]; optimistic +0.3% [−2.1, +2.7].
- **Spread vs adverse selection:** half-spread 1.1–1.4c, markout after 60 minutes −0.05 to +0.30c.
- **Mark-to-mid after 60m:** pessimistic −1.7% [−3.1, −0.4]. That apparent significance is an artifact: 15-minute markets close before a 60-minute mark exists, so their fills fall back to settlement PnL.
- **Selection effect:** at the same quoted prices, settlement payoff conditional on a fill is about 1–1.5c worse than unconditional (+1.3c unconditional vs −0.16c / +0.29c filled). This is approximate, because one figure is weighted by contracts and the other by minutes.
- **Exit at the bid about 1h later:** −4% to −6% per $ in every cut. The taker exit costs more than the maker entry earns.
- **Fill rate per quoted minute:** improving inside the spread, 2.4% (pessimistic) vs 2.3% (optimistic). Joining the best bid, 0.7% vs 3.4%.

**By category (pessimistic):** most categories bracket zero.
- Crypto: −9.7% [−17, −3].
- Commodities: −5.4% [−11, −1].
- Science and Technology: −6.0% [−10, −1].
- Mentions: +7.8% [−1.5, +17] pessimistic; +11.1% [+2, +20] optimistic.
- Sports: −2.1% [−11, +5].

**By fee type:** markets with maker fees pay 0.39c per contract, against 0.05c (rounding only) on plain quadratic. Adverse selection is about 4x the maker fee.

**By fill price:**
- 10–25c is significantly negative under both bounds: −42% [−78, −1] pessimistic and −51% [−81, −14] optimistic. This fits longshots being overpriced in that range.
- 75–90c is +8.3% [+0.5, +15] under the optimistic bound only.
- The other buckets bracket zero.

**Favorite-longshot side selection:** no edge. Favorites settled worse than their quotes (unconditional −3.8c) and longshots better, which is the reverse of the bias, though not significant with 161 events.
- Favorite side, pessimistic: −1.5% [−9.9, +5.8].
- Longshot side, pessimistic: +2.8% [−20, +25].

### Capacity and full-size trading
- **Uncapped, all markets:** −29% per $ [−38, −14] pessimistic and −18% [−29, −4] optimistic. 54% of that capital sits in three 15-minute BTC markets, where stale one-minute quotes get swept as the outcome resolves.
- **Uncapped, excluding 15-minute markets:** −12.6% [−24, +7] pessimistic and +3.1% [−8, +17] optimistic. Size is where the adverse selection lives.
- **Fillable volume per active hour:** median 11.7 contracts (pessimistic) or 143 (optimistic). The means (9,166 and 12,759) are driven by the giant markets.
- Expected PnL per hour has a median of $0. With no edge, capacity is moot.

### The queue-position problem, and how far to trust each bound
- **Live order books (192 snapshots):** 55% sit at a one-tick spread, so the rule must join the best bid rather than improve on it. The median queue at the best bid is 277 contracts. Clearing it would take a median of 9.5h of sell flow (quartiles 1.7h and 132h), estimated by assuming sells are half of 24h volume.
- **Joining:** the optimistic touch fill (3.4% per minute) is far too generous. Reality is close to the pessimistic 0.7% per minute.
- **Improving by a tick:** the pessimistic rule counts every sell at the old bid as a fill. That remains optimistic in one specific way: it assumes no other market maker responds to or pennies our quote.
- **Other residual optimism in both bounds:** one-minute latency is treated as free, and there is no partial-queue model.
- Trade-through fills give an upper bound on adverse selection and a lower bound on fill probability. Touch fills give the reverse.

**Against Burgi, Deng and Whelan:** "makers earn more than takers" is a relative claim. Here, takers pay the spread, makers lose it to selection, and a naive quoter nets about zero. The two are consistent.

### Can Oracle's paper broker simulate this?
**Not today.** `PaperBroker.execute` only crosses the book as an immediate-or-cancel order. The supervisor ticks every 15 minutes (`scan_interval`). Nothing in `src/` ingests trade prints.

**It could be done honestly with the fill model `sim.py` already implements:**
1. Poll `/markets/trades?ticker&min_ts` each tick, or use the websocket.
2. Add a resting-order state. `OrderEventKind.ACKNOWLEDGED` already exists.
3. Post one tick inside a book observed at least one poll earlier.
4. Fill only on prints strictly through our price, up to the volume printed through. Never credit fills at our own price.
5. Charge maker fees through `FeePolicy.maker_multiplier` and `accumulate_order_rounding`.
6. Cancel and replace every tick, and label the results as an upper bound because competitors and queue position are not modeled.

A 15-minute tick would make quote staleness much worse than this replay's one minute, so the trade poll needs about one minute or less.

**Kalshi demo exchange:** the demo broker (`kalshi_demo.py`) only has an immediate-or-cancel submit, so it would need a post-only resting-order submit plus cancel and fill reconciliation. The demo exchange can validate post-only mechanics, maker-fee charging and `/portfolio/orders/{id}/queue_position`. Its order flow is synthetic and thin, so it cannot validate adverse selection or PnL. I placed no orders.

### Sampling and truncation
- **Sample:** 280 markets, 161 events, 731 one-hour windows, of which 657 had a two-sided quote. 172,139 trade prints.
- **Time range:** only markets settled after the 2026-08-30 historical cutoff; windows drawn from the last 60 days of each market's life.
- **Filters:** volume of at least 500 contracts; multivariate (combo) markets excluded.
- **Quotas:**
  - Series per category: Sports 12, others 6.
  - Per series: 3 events, 2 markets per event, 3 windows per market.
  - Windows are drawn uniformly from active hours, so fill rates are conditional on there being flow.
- **Coverage gaps:**
  - Elections: no eligible recently settled markets; it appears in the live snapshots only.
  - Companies: 1 event. Entertainment: 1 series.
  - 3 windows hit the 25-page trade cap; the replay is restricted to the minutes actually covered.
  - 1 market was skipped after repeated 429s.
- **Different sampling for short-lived markets:** 15-minute and other short-lived markets (65) were added in a second pass. Their window is the final hour of life, which is their whole life, rather than a random hour. All of them land in the "<6h to close", and that is the one time bucket with a significantly negative 60-minute markout. This is why I lead with the cut that excludes them.
- **Fees:** for fills before a series' first recorded fee change, the dearer of the known policies is charged; no episode was affected.
- **Rate limit:** collection ran at about 3 requests/second until your instruction, then at 2. A sibling's `pkill -f collect.py` killed my first collector; I restarted it as `mm_collect.py` from cache.

### Files
All in `scratchpad/quant_mm/`. No tracked files in the Oracle repo were modified.
- **Scripts:** `kalshi_http.py`, `mm_collect.py`, `sim.py`, `tables.py`, `snapshot.py`, `snap_stats.py`
- **Data:** `data/manifest.json` (plus `data/manifest_pass1.json`), `data/markets/*.json`, `data/snapshots.json`, `series_all.json`, `fee_changes_series.json`, `openapi.yaml`, and an HTTP cache under `cache/`
- **Outputs:** `tables.txt` (condensed tables, best place to start), `results.json`, `sim_final.txt`, `snap_stats.txt`

To re-run, use `/Users/mahdi/code/oracle/.venv/bin/python tables.py`; it runs offline from the cache.
