# Research report: polymarket-signal

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

## Cross-venue research: is the Polymarket price a profitable signal for trading on Kalshi?

**Short answer: no.** The Polymarket (PM) mid is not a profitable signal for Kalshi, and it is not an arbitrage. Kalshi alone is about as accurate as PM. The "buy when the Kalshi ask is below the PM mid" rule loses money net of fees, and loses clearly once you allow realistic fill delay or trade in-game. The live gaps that clear fees are mostly 0.5 to 2c with thin top-of-book size.

**Coordinator note:** after the outage I resumed from the disk cache and lowered every venue to 1.67 req/s (0.6s interval) with backoff, so concurrent processes stay at or under 2/s. The only processes I touched were my own; I stopped my own earlier `backtest_fetch.py` once, to reduce its sample. No tracked Oracle files were modified (`git status` is clean). There were no LLM calls, no orders and no authentication.

### 1. Matched pairs
Matching is deterministic, and every pair carries a confidence score.

**Sports game winners** (47 leagues; key is league + ET date ± 1 + ticker start time + team code or fuzzy name):
- **Open now:** 1,028 of 1,137 Kalshi events matched, giving 2,362 market legs.
- **Settled since 2026-08-30** (the Kalshi live-data cutoff): 9,098 of 10,593 events matched, giving 19,855 legs.
- **Validation:** for pairs with confidence ≥ 0.9, Kalshi and PM resolved the same way on 18,770 and differently on 12 (0.06%). Several of the 12 are PM 50-50 resolutions on cancelled or forfeited matches, which is a real rule difference.
- Pairs at confidence 0.8 disagreed about 15% of the time and are excluded from the backtest.
- Copa del Rey "Reg Time" legs were checked: both venues settle on 90 minutes plus stoppage, so they are equivalent.

**Non-sports (open only): 941 pairs.**
- House 2026: 700
- Governor 2026: 64
- Senate 2026: 60
- Fed decision: 20
- House/Senate control: 4
- 93 more from rule-read families: TIME Person of the Year, Palestine recognition, DWTS, Netflix rank, Spotify top artist, measles, album releases, Israel-Saudi normalization.

**Dropped after reading both venues' rules:**
- **Rotten Tomatoes:** Kalshi "above N" vs PM "at least N".
- **Burnham cabinet:** Kalshi "next to leave" vs PM "first of the listed names".
- **Supreme Court:** confirmed vs nominated.
- **Anthropic IPO:** announces vs completes.
- **Presidential vs vice-presidential nominee:** the fuzzy matcher paired these by mistake.
- **BTC/ETH daily:** Kalshi uses CF Benchmarks at 5pm ET, PM uses a Binance candle at noon ET.
- **KXFED / CPI:** Kalshi "above X" vs PM "equals X".
- **Unread families:** 769 lower-quality fuzzy candidates were dropped because their rules were not read.
- **Louisiana Senate:** `SENATELA-26` was dropped because Kalshi's rule text says "Senator of **Kentucky**". It was the largest live "gap" (6.8c), and it is a rules defect, not alpha.

### 2. Live gap table (snapshot 2026-10-29 21:33Z)
Net edge = PM fair for that side − Kalshi ask − 0.07·mult·P(1−P).

Of 3,305 quoted pairs, 700 rows were net-positive. After requiring confidence ≥ 0.85, PM spread ≤ 3c, a pre-game market and an ask between 0.03 and 0.97, **159 rows remain**:
- Median net edge is **0.49c**; only 23 rows clear 1c and 2 clear 2c.
- Median top-of-book size is 58 contracts, worth a median $0.28 of expected PnL with PM mid taken as truth.

Top rows:

| Ticker | Side | Ask × size | PM fair | Net edge |
|---|---|---|---|---|
| KXFEDDECISION-27APR-C26 | YES | 0.05 × 1 | 0.085 | 3.2c |
| KXFEDDECISION-27JAN-H25 | NO | 0.71 × 86 | 0.745 | 2.1c |
| KXNCAAMBGAME-26NOV02CHSOUSF-CHSO | YES | 0.04 × 647 | 0.06 | 1.7c |
| KXHOUSERACE-NC07-26-D | YES | 0.24 × 8,886 | 0.27 | 1.7c |
| KXDANCINGWITHTHESTARS-…-CWOO | YES | 0.03 × 10,574 | 0.045 | 1.3c |
| KXHOUSERACE-NJ02-26-D | YES | 0.29 × 18,811 | 0.315 | 1.1c |

Most of the rest are House and governor favorites, where PM prices fatter long-shot tails than Kalshi. This is consistent with venue-specific long-shot bias rather than mispricing. The full table is in `data/live_gaps_report.txt`; `live_gaps.csv` also has sweep depth.

### 3. Backtest
- **Sample:** 3,521 settled legs (one leg per two-way game, all legs for three-way soccer) across 2,261 games.
- **Data:** hourly history over the 10 days before close, plus 1-minute history for 500 legs over the last 8 hours.
- **Rules:** point-in-time, settled by the Kalshi result, first trigger per market and side, CIs from bootstrapping over games.

**Pre-game, hourly, X = 2c (chosen in advance):** 532 trades over 459 games.

| Variant | PnL per contract (95% CI) | Return per trade (95% CI) |
|---|---|---|
| Fill at the signal candle | **−1.1c** [−4.6, +2.6] | **−8.5%** [−19.6%, +4.2%] |
| Fill at the next hour | −3.2c [−6.8, +0.6] | −13.1% [−23%, −1.5%] |
| Strict as-of (PM read up to ~1h stale) | −1.0c | ,  |

- **Robustness:** no X from 0 to 12c is positive with a CI excluding zero.
- **Gap size:** returns by gap bucket do not rise with the gap.
- **Entry profile:** median entry is 84 hours before start, and 65% of entries have a Kalshi spread of 3c or more.
- **By league:** only NHL is positive, +19c [+7, +31] on 47 trades. That is 1 of 9 leagues, consistent with chance; treat it as a hypothesis, not a finding.
- **Last ~5h before start (1-minute data):** almost no fee-clearing triggers (97 at X = 0, at −2.5c per contract).

**Controls:**
- Using Kalshi's own previous mid as "fair" gives −3.9c, which is worse.
- Buying unconditionally at the ask gives −13.5c (the cost of crossing the spread).
- At the last pre-game hour, Kalshi alone predicts as well as PM:
  - Brier score: Kalshi 0.2010, PM 0.2014, average of the two 0.2011.
  - Regressing (outcome − Kalshi mid) on (PM − Kalshi mid) gives a slope of −0.41 [−1.31, +0.55], so the gap carries no information.

**In-game, 1-minute data, X = 2c:**
- Filled at the next minute: **−2.8c per contract [−3.8, −1.8]**, −14% per trade, 860 trades.
- Filling immediately or 5 minutes later gives the same result.
- This is adverse selection, not a lag to exploit.

**Equity curve:** `data/equity_pregame_headline.png` drifts to about −$5.7 per contract over 532 trades (low near −$11.5 in mid-September), with no persistent edge. `equity_ingame_lag1m.png` is the in-game equivalent.

**Which venue leads:**
- **History feeds:** the correlation at a 1-minute lag peaks with PM *after* Kalshi (0.81 in-game).
- **Live clock test (3 NHL games, 12 minutes, both venues polled on my own clock every 10s):** the history timestamps sit within about ±30s of the live quotes. On the one liquid game, live moves were simultaneous (correlation 0.85 at lag 0).
- **Conclusion:** neither venue leads by more than about 10–20s. If anything Kalshi leads in sports. PM does not lead. The evidence from live polling is small.

**Verdict: negative.** The PM price is not a profitable signal or an arbitrage for trading on Kalshi.

### 4. Oracle implementation sketch (if you still want it as a paper strategy)
- **Strategy identity:** add `StrategyId.XVENUE_FAIR` with `ForecastPhase.MARKET_AWARE`. It is price-aware by construction, so it must never feed the blind pipeline.
- **Fair-value provider:** a `PolymarketFairValueProvider` takes a stored pair (Kalshi ticker, PM token, confidence, rule notes) and calls `/book` or `/midpoint`. It emits an `AggregationResult`-shaped object:
  - probability = PM mid;
  - interval = mid ± (half the PM spread + a staleness term + a bias term for the venue).
- **Signal and costs:** that object goes into `trading/signals.materialize_signal` with fees from `trading/fees.taker_fee_steps` (series or event fee policy).
- **Gating:** require pair confidence ≥ 0.9, PM spread ≤ 2c, a pre-game market, and a fresh PM quote (≤ 30s).
- **Custody:** PM calls need their own provider-receipt type.
- Given the backtest, run it as a paper-only experiment.

### 5. Caveats
- **Rule mismatches:** postponement and cancellation rules differ (PM 50-50 or "No" vs Kalshi's 48-hour clause), as do Senate "sworn in" vs "wins", control rules, and Kalshi rule-text defects such as Louisiana.
- **Fees:** I did not see `fee_*_override` fields in the events dump, so series multipliers were used (KXMLBGAME is 0.5).
- **Order rounding:** the per-order cent rounding is modelled in the live sweep but left out of per-contract backtest returns.
- **Liquidity:** top-of-book is often 1 to 100 contracts.
- **Bias:** PM mids look biased toward long shots.
- **Sample coverage:** the backtest covers sports only, over 2 months. Long-tail leagues (college football, tennis, esports) were sampled at 900 games. Non-sports pairs have no settled history in this window.

### Files
Everything is in `scratchpad/quant_xvenue/`:
- **Shared code and fetching:** `common.py` (clients, cache, fee model), `fetch_universe.py`
- **Matching:** `sports_match.py`, `general_match.py`, `nonsports_match.py`
- **Live table:** `live_gaps.py`, `live_report.py`
- **Backtest:** `backtest_fetch.py`, `offline_snapshot.py`, `backtest_analyze.py`
- **Clock test:** `poll_align.py`
- **Data (`data/`):**
  - Pairs: `sports_pairs_{open,settled}.json`, `nonsports_pairs.json`, `nonsports_match_summary.json`
  - Live: `live_gaps.json`, `live_gaps.csv`, `live_gaps_report.{json,txt}`
  - Backtest: `backtest_results.json`, `backtest_trades_headline.json`, `bt_*.json`, `equity_pregame_headline.png`, `equity_ingame_lag1m.png`
  - Clock test: `clock_test.json`
- **Raw responses:** `cache/`
