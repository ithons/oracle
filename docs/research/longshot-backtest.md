# Research report: longshot-backtest

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

## Kalshi taker backtest: settled binary markets (offline, zero-cost)

Repo untouched (git status clean). Everything is in `scratchpad/backtest/`. I used only public GETs and no LLM calls. Rate was at most about 1.1 req/s, with backoff on 429. That is under the 2/s ceiling. Total requests were about 3,100 (755 for listing and live candles, 2,334 for archived candles, plus probes and two aborted runs). I only killed processes I started myself.

### Headline
- **Favorites are roughly fairly priced; fees cause the loss.** Gross return on favorites is about 0 at every band. The 0.07 fee turns that into -0.8% to -2% net. No favorite band is significantly positive net at either lead.
- **Longshots lose heavily.** Under 10c the net return is -42% to -87%. Losses continue through 10-30c (-22% to -51%).
- **The most actionable result is liquidity.** Without a spread filter, favorite_baseline returns -14.5%. With it, -1.2%. The cause is books like bid 0.01 / ask 0.98: they look like 98c favorites but won only 52% of the time. A two-sided book with spread <= 10c is a precondition, not a refinement.

### Sample (no silent caps)
- **Series:** 600 drawn by category from `/series` with lifetime volume >= 10k: 35 per non-sports category, 120 Sports. Another 51 series were carried over from an aborted first run (alphabetical CLOSESTSTATE to KXAIRDROPHYPE).
- **Listing depth:** one newest-first page of 400 per series from live `/markets` (status=settled, mve_filter=exclude) and one from `/historical/markets`.
  - 353 series with nothing settled after the 2026-08-30 cutoff were never queried in the archive. This drops series that ended before Aug 30.
  - 43 live and about 27 historical series had their single page stop short of 2026-05-01, so only their newest markets are included.
- **Window:** close_time 2026-05-01 to 2026-10-27.
- **Eligibility:** binary, result yes/no, not KXMVE, open at least 1h before the entry time, lifetime volume >= 100 contracts. The volume floor dropped 5,514 markets; it uses information only known after the fact.
- **Caps:** 3 per event (dropped 5,767) and 60 per series per half (dropped 14,191).
- **Final:** 6,276 markets, 188 series, 3,622 events. After the spread <= 10c filter: 4,644 markets, 182 series, 2,819 events.
  - 2,772 markets settled after the cutoff, 1,872 from the archive.
  - 2,379 sports, 2,265 non-sports.
  - Non-sports is mostly weather: 1,207 Climate and Weather markets, with about ten temperature series at the 120 cap.
  - Main universe: 11,090 executable sides (7,336 at 24h, the rest at 72h).

### Entry construction
- Entry time is `close_time` minus 24h or 72h, using hourly candles.
- YES price is `yes_ask.close` and NO price is `1 - yes_bid.close`, taken from the latest candle ending at or before entry.
- **Post-cutoff markets:** the batch `/markets/candlesticks` endpoint with `include_latest_before_start`. Its synthetic candle carries the quote forward.
- **Archived markets:** the batch endpoint returns nothing for most of them, so I re-quoted them per market via `/historical/markets/{t}/candlesticks` with a 72h lookback.
- **No offer:** an ask of 1.00 or a bid of 0 is treated as no offer; crossed quotes are dropped.
- **Missing quotes:** 51 of 8,904 entries had none. The last-trade fallback was never needed, so it is unused.
- **Staleness:** median 0.5h, p90 2.9h, p99 25h.

### Fee, return and CI method
- Cost = ceil to the cent of (C·P + ceil to $0.000001 of 0.07·C·P·(1-P)), in integer micro-dollars.
- Return = (100·C·win - cost) / cost.
- fee_multiplier was 1.0 for all 6,273 markets that joined to a series.
- CIs are 90%, from 1,000 bootstrap draws resampling events.

### Q2: return per $1 by price bucket (main universe, C=1; the C=10 column is the same trades with C=10)
| bucket | 24h n | 24h win | 24h ret [90% CI] | 24h ret C=10 | 72h n | 72h win | 72h ret [90% CI] |
|---|---|---|---|---|---|---|---|
| 0-5 | 1007 | .008 | -.788 [-.906,-.644] | -.712 | 380 | .003 | -.868 [-1.0,-.605] |
| 5-10 | 718 | .046 | -.416 [-.575,-.243] | -.372 | 315 | .029 | -.614 [-.850,-.351] |
| 10-20 | 853 | .107 | -.327 [-.443,-.213] | -.314 | 289 | .073 | -.513 [-.693,-.324] |
| 20-30 | 657 | .210 | -.220 [-.324,-.122] | -.200 | 194 | .284 | +.058 [-.138,+.257] |
| 30-40 | 525 | .318 | -.115 [-.215,-.023] | -.105 | 174 | .322 | -.110 [-.275,+.054] |
| 40-50 | 568 | .419 | -.101 [-.179,-.028] | -.097 | 141 | .348 | -.249 [-.401,-.086] |
| 50-60 | 741 | .533 | -.052 [-.084,-.021] | -.048 | 203 | .547 | -.025 [-.080,+.030] |
| 60-70 | 510 | .641 | -.032 [-.088,+.023] | -.027 | 151 | .649 | -.020 [-.111,+.084] |
| 70-80 | 631 | .712 | -.072 [-.116,-.035] | -.065 | 200 | .685 | -.108 [-.178,-.041] |
| 80-90 | 692 | .858 | -.004 [-.029,+.020] | -.000 | 191 | .832 | -.035 [-.095,+.022] |
| 90-95 | 449 | .913 | -.019 [-.043,+.004] | -.014 | 166 | .922 | -.011 [-.052,+.028] |
| 95-100 | 965 | .965 | -.021 [-.031,-.012] | -.014 | 370 | .981 | -.004 [-.016,+.007] |

- Both sides of a market enter this table. In 50-60, both sides of a near-coin-flip market can land in the same bucket, so its win rate is partly mechanical.
- **Sports vs non-sports at 24h:**
  - Non-sports longshots are worse: 0-5c -83%, 5-10c -66%, 10-20c -53%.
  - Sports longshots are noisier: 5-10c -8.5% [-38%, +23%].
  - Non-sports 80-90c is +3.8% [-0.1%, +7.5%]. Sports 80-90c is -2.6%, 90-95c -3.1%, 95-100c -4.2% [-6.5%, -2.2%].
  - The full split by sports, lead and half is in `results.json`.

### Q3: strategies (one trade per market per lead, $1 stake, C=1, spread <= 10c)
Max drawdown (DD) is in $ on an equity curve ordered by close_time.

| strategy | lead | n | win | net ret [90% CI] | ret C=10 | gross ret | DD $ |
|---|---|---|---|---|---|---|---|
| a fav [0.80,0.97] | 24h | 1527 | .898 | -.012 [-.026,+.003] | -.007 | +.001 | 31.1 |
| a fav [0.80,0.97] | 72h | 522 | .904 | -.016 [-.040,+.008] | -.011 | -.004 | 11.1 |
| b [0.70,0.97] | 24h | 2158 | .844 | -.029 [-.044,-.014] | -.024 | -.013 | 68.5 |
| b [0.70,0.97] | 72h | 722 | .843 | -.042 [-.071,-.017] | -.036 | -.026 | 30.7 |
| b [0.85,0.97] | 24h | 1234 | .916 | -.011 [-.026,+.003] | -.007 | -.001 | 24.4 |
| b [0.85,0.97] | 72h | 442 | .923 | -.012 [-.035,+.013] | -.007 | -.001 | 7.2 |
| b [0.90,0.99] | 24h | 1408 | .948 | -.021 [-.031,-.010] | -.014 | -.010 | 38.1 |
| b [0.90,0.99] | 72h | 528 | .962 | -.006 [-.023,+.009] | +.001 | +.005 | 5.7 |
| c longshot < 0.10 | 24h | 1725 | .024 | -.633 [-.739,-.517] | -.571 | -.537 | 1092 |
| c longshot < 0.10 | 72h | 695 | .014 | -.753 [-.894,-.574] | -.679 | -.653 | 523 |
| d random side, no guard | 24h | 4154 | .457 | -.218 [-.255,-.180] | -.205 | -.179 | 904 |
| d random side, guard [0.10,0.99] | 24h | 3289 | .571 | -.092 [-.125,-.060] | -.083 | -.057 | 317 |
| d random side, no guard | 72h | 1376 | .435 | -.285 [-.352,-.205] | -.247 | -.222 | 396 |
| d random side, guard [0.10,0.99] | 72h | 1029 | .573 | -.126 [-.181,-.074] | -.118 | -.095 | 140 |

- **How I read (d):** pick a seeded random side per market per lead, then apply the guard as a filter. Adding the guard to favorite_baseline changes nothing, since that band is already inside [0.10, 0.99].
- **favorite_baseline by subset at 24h:**
  - sports -2.7% [-4.7%, -0.7%]; non-sports +1.2% [-0.9%, +3.1%]
  - spread <= 5c -1.2%; live -1.7%; historical -0.2%
  - with no spread filter: -14.5% [-16.2%, -12.9%]
- **At 72h:** live 0.0% vs historical -4.0%. Lead effects are unstable.
- **Band grid** (24h / 72h, from lows 0.60 to 0.95 crossed with highs 0.95, 0.97, 0.99):
  - Best point estimates: [0.85, 0.95] at -0.8% / -1.2%, and [0.80, 0.95] at -0.9% / -1.8%. Both CIs include zero.
  - Any band with low <= 0.75 is significantly negative (-1.9% to -4.7%).
  - A high of 0.99 is worse at 24h (-1.5% to -2.2%).

### Recommended thresholds
These minimize loss for a fee-paying taker who has no edge of their own; they do not make that taker profitable.
- **favorite_min = 0.85, favorite_max = 0.95.** Do not go below 0.80: 0.70-0.80 is significantly negative. Do not use 0.99 as the upper bound: at C=1, 99c plus fee rounds to 100c, so the best possible return is zero, and the 24h result is -2%.
- **min_entry_price = 0.10 is a hard floor** (below it: -42% to -87%, CIs far from zero). The data supports raising it further. 10-30c still loses 22-51% at 24h, and buckets only start overlapping zero around 0.30 to 0.50. I would not go beyond what the bucket table shows; choosing between 0.10 and something like 0.30 is your call.
- **Require a two-sided book with spread <= 0.10 before any entry.** This matters more than the band choice.
- **Larger orders help slightly.** C=10 improves every result by about 0.5pp because the per-order rounding is spread over more contracts.

### Caveats
- **Candles are not fills.** No depth or size is checked: a 1-contract fill at the candle-close ask is assumed, and quotes are carried forward from the latest candle, up to 25h stale at p99. Cutting to staleness <= 24h moves nothing.
- **The spread filter was chosen after seeing results.** I added it after the first pass showed 95-100c asks winning only 68%. Unfiltered rows are kept in `results.json` for comparison.
- **Selection bias:**
  - Series were drawn from lifetime volume, and the archive was only queried for series still active after Aug 30, which favors survivors.
  - The volume floor uses after-the-fact volume.
  - Weather dominates non-sports; ten temperature series sit at the cap.
- **Early-close look-ahead:** 12.6% of sides are from markets whose close_time came more than 1 day before expected_expiration_time. Excluding them leaves favorites unchanged (-1.3% / -1.2%) and makes longshots slightly less bad (-55% / -71%). The conclusion holds.
- **Fee assumption:** 0.07 rate with no maker rebates, one order per trade, balance rounded down to the cent. Every joined series had fee_multiplier 1.0.

### Files (in `scratchpad/backtest/`)
- **Scripts:**
  - `collect.py`: listing, sampling, live candles
  - `refetch_hist.py`: archived candles
  - `analyze.py`: fees, buckets, bootstrap, strategies, band grid
  - `sensitivity.py`: early-close and staleness checks
- **Raw data** (in `data/`):
  - `sample.jsonl`: the 6,276 sampled markets
  - `entries.jsonl` plus `entries_hist_fix.jsonl`: quote at each entry
  - `sides.csv`: per-side table with returns
  - `listed_markets.jsonl`: full listing before caps, 16MB
  - `sample_report.json`, `listing_truncated.jsonl`
- **Results:** `data/results.json` (every table) and `analysis.txt` (printed tables).
