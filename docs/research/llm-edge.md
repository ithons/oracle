# Research report: llm-edge

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

## Oracle for-profit strategy sweep: ranked findings (2026-10-29)

**Bottom line:**
- The evidence does not support trading the LLM probability directly. In the one public Kalshi trading test, every LLM lost (Prophet Arena, https://arxiv.org/html/2510.17638v2). Liquid prices beat LLMs on their own (AIA Forecaster: 0.1258 vs market 0.1106, https://arxiv.org/html/2511.07678v1).
- Inside Oracle, the current 10/day x 14d x $0.92 campaign costs $129, which is 6.4% of each $1,000 strategy bankroll over two weeks. At that size the LLM pipeline is a cost center whatever its skill.
- The best-supported money is structural: posting maker orders in mention markets, where YES is overpriced and plain `quadratic` series charge makers no fee. The LLM's most defensible role there is a rule-risk filter, not an alpha source.

Method: four parallel lanes using public Kalshi GETs plus fetched literature. No LLM or paid calls were made and no tracked files were touched. Everything is in `scratchpad/llm_edge/`:
- `settled/`: calibration.csv, logistic.csv, longshot_strategies.csv, surprise_classification.csv
- `mentions/`: calibration.csv, strategies.csv, baserate_vs_market.csv, liquidity.csv, orderbook_depth_sample.csv
- `latency/`: summary_table.csv and the per-event CSVs
- `literature/references.md`
- `design_h4_h5.md`: H4/H5 design grounded in the code

Labels below: "confirmed" means two independent sources agree; "single-lane" means a hypothesis only.

### Code facts that drive the economics
- **Risk caps** (`trading/schemas.py:139-143`): 5% per market, 10% per event, 20% per category, 50% total open, 10% drawdown. With $1k that is at most $50 per market.
- **Forecast cost:** the Gemini call ceiling is 2 + 7x6 = 44 calls per forecast (`services/preflight.py:47-67`). $0.92 per forecast is 1.8% of a full $50 position.
  - Buying the favorite side at 95c gets about 52 contracts and at most $2.60 upside. A forecast on that market has to capture more than 35% of the maximum upside just to break even.
- **Paper broker is taker-only.** It walks the book (`trading/paper.py`, `services/paper_execution.py`) and has no resting or maker fill model.
- **Fee types:** 15,325 of 15,488 series are fee_type `quadratic`, meaning no maker fee, per the comment in `trading/fees.py:29-30` (Kalshi's fee_type doc). All 467 Mentions series are `quadratic` with multiplier 1.
- **Universe scorer** (`trading/universe.py::_forecastability_score`) rewards volume and narrow spread, which selects the most efficient markets.

### H5 worked break-even (basis for ranks 3 and 4)
Assumptions:
- LLM minus market disagreement d with SD 0.10 at mid prices.
- Real share alpha = 0.33. That is AIA's fitted weight [0.12, 0.47], from a frontier model with heavier research than Gemini Flash, so it is optimistic.
- Taker cost of about 3c (fee 1.75c at 50c plus half the spread).

Result:
- E[max over sides of (alpha·d − cost)+] is about 0.66c per contract.
- At $50 per market (about 100 contracts at 50c) that is $0.66 per forecast, below the $0.92 cost.
- It breaks even near a $70/market cap and reaches about +$3.3 per forecast at $250/market, if the book depth exists.
- Maker execution turns the cost negative (you collect half the spread) and roughly doubles this.

---

## Ranked strategies

### 1. Pre-event maker NO in mention markets (quant core; optional LLM reading of prepared remarks)
**Expected PnL:** positive, about +4 to 5c per filled contract gross, before adverse selection.
**Confidence:** medium. The bias is confirmed; maker fill realism is unmeasured.

**Evidence:**
- **The bias is real.** Over 2,113 pre-event prices (115 events, 68 series), YES resolves below the mid in every bucket from 5c to 95c, by 4.0c on average.
  - 30-40c bucket: mid 0.345, YES rate 0.268.
  - 60-70c bucket: mid 0.647, YES rate 0.582.
  - Independent confirmation: the WSJ's 35k-market analysis found YES at 50c paid about 40% of the time (secondary report: https://www.marketscreener.com/news/polymarket-kalshi-a-retail-losing-machine-ce7f5bdbdd80f52c).
- **Taker-side, the bias is gone.** "NO on everything" made +0.8c gross and −0.3c net, CI [−2.6, +1.9].
- **Maker-side, the cost flips.** Selling YES (bidding NO) at or near the YES ask earns the 4c bias plus about 1.5c of half-spread (median spread 3c), with no fee.
  - Burgi, Deng and Whelan found Kalshi makers far ahead of takers (−9.6% vs −31.5%; makers buying at 50c+ made +2.6%; https://www.karlwhelan.com/Papers/Kalshi.pdf).
- **Single-lane subset:** Fed-chair words, NO under 30c, made +3.8c even as a taker (strategies.csv: n=298, CI [+1.3, +6.1]). That is only 22 events.
- **What does not work:** per-word historical base rates lose to the market.
  - Brier 0.1924 vs 0.1545; trading the gap loses 6.0c at a gap over 0.1.
  - Fed transcript base rate: 0.1656 vs 0.1215.
  - The 2602.21229 LLM ceiling is about 0.001 Brier (0.7 market + 0.3 LLM blend 0.1392 vs market 0.1402, https://arxiv.org/abs/2602.21229). An LLM forecasting word probabilities from scratch adds nothing here.
- **Capacity:** about 16 words per event (Fed 25).
  - Live books: median $285 fillable within 5c on the YES side, $47 on NO.
  - Lifetime volume per event: median 124k contracts.
  - Realistic: $1k to $5k per event across all words.

**Required data:** live order book snapshots plus our own fill logs. The key unknown is fill rate and fill-conditional hit rate.

**Implementation in Oracle:**
1. Add a resting-order fill model to `trading/paper.py` and `services/paper_execution.py`. A fill should require trades printing through our price after posting, with a conservative queue position.
2. Add a maker FeeRole path in `trading/fees.py`, which already parses fee types.
3. Add a new `StrategyId` that does not use `campaign_decisions.py`'s forecast signal. Its signal is `p_fair = mid − 0.04`, set per type from `mentions/calibration.csv`.
4. Cancel all quotes before the event starts. Words get priced in 0 to 4 s once spoken (latency lane), so resting through the live event is pure adverse selection.
5. Respect the per-event cap. Mention words are highly correlated within an event.

**Cost:** engineering only; no LLM spend per trade.

**Kill criteria:**
- Over the first 300 filled contracts across at least 30 events, the fill-conditional YES rate is at or above the fill price minus 1c. That means adverse selection ate the bias.
- Or fewer than 20% of posted quotes fill before the event.

**Risks:**
- The CFTC is probing mention markets, and Kalshi has pulled sports mentions (NPR, https://www.npr.org/2026/08/13/nx-s1-5930689/cftc-probe-mention-markets-prediction-markets-kalshi).
- Settlement-source quirks: the Melania mention market settled NO because the live stream was muted.

### 2. LLM rule-risk filter (H1 recast from alpha to loss avoidance)
**Expected PnL:** avoided losses, which are concentrated and large.
**Confidence:** high that it helps; the dollar value is unquantified.

**Evidence:**
- **As alpha, H1 is dead.** Rule-driven surprises (rule, data source or timing) occurred in 1 of 4,429 settled markets: KXGDP-26JUL30-T1.5, priced 85c, resolved NO when the value came in exactly at 1.5 under a "more than 1.5" rule. At most 3 of 4,429 counting unclear cases. 32 of the 39 surprises were genuine news.
- **The sample hides where the real rule risk sits.** Fair-price ("scalar") settlements were filtered out, and that is where the big disputes ended up:
  - Khamenei, about $54M: death carve-out, settled at 0.02 to 0.51 (https://www.financemagnates.com/fintech/khamenei-out-market-becomes-legal-headache-for-kalshi/).
  - Super Bowl halftime Cardi B, $47M: Rule 6.3(c) unresolvable, YES settled at 26c (https://defirate.com/prediction-markets/how-contracts-settle/).
  - Michigan, $18.6M: settled early, then clawed back (https://beincrypto.com/kalshi-wrong-winners-18-million-michigans-comeback/).
- These are top-volume markets, which a volume-weighted selector actively favors.

**Implementation:**
1. One cheap LLM call per candidate in `services/universe.py` before job reservation, not the 44-call pipeline. It flags:
   - death or incapacity carve-outs
   - "live broadcast or stream" settlement sources
   - unresolvable or fair-price clauses
   - strict inequalities at the source's rounding precision
   - title and rule mismatches
2. Feed the flag into a risk multiplier in `trading/risk.py` (cap at 1% instead of 5%) or into a new `UniverseReason` exclusion.
3. Log the flag on `universe_decisions` through a new migration in `persistence/migrations.py`.

**Kill criterion:** after 6 months, flagged markets show no higher rate of scalar or disputed settlement, or of losses greater than 50c, than unflagged ones of matched volume.

### 3. Blind-LLM-as-feature stacked model (H4), maker-executed and research-gated
**Expected PnL:** currently negative per forecast; see the H5 break-even above.
**Confidence:** low that it is positive.

**Evidence:**
- The additive gain from blending is 0.003 to 0.005 Brier. Only AIA fits weights out of sample (LLM weight 0.33). Halawi's 4:1 crowd:LLM blend reaches 0.146 vs crowd 0.149 (https://arxiv.org/html/2402.18563).
- **The price-aware revision is effectively the market price.** ForecastBench found GPT-4.5, once shown the price, correlated 0.994 with it and copied it exactly on 26 of 122 questions (https://forecastingresearch.substack.com/p/ai-llm-forecasting-model-forecastbench-benchmark). Oracle's price-aware portfolio is not a distinct strategy.
- **Where the edge could live:** mid prices (0.2 to 0.8), long horizons, and categories that look underconfident at 24h.
  - Our 24h slopes: Entertainment 1.93, Science and Technology 1.46, Politics 1.12.
  - Le 2026 found Kalshi's calibration slope reaches 1.32 beyond a month (https://arxiv.org/html/2602.19520v1).
  - Le also finds entertainment overconfident, which conflicts with our slope. Treat this as unresolved.

**What Oracle already logs:**
- aggregations (blind and final probability, interval, weights, diagnostics)
- per-agent forecasts by phase
- market_reveals (bid, ask, depth, spread)
- universe_observations (full payload: volume, OI, times, category)
- forecast_jobs.research_quality
- policy_decisions and policy_evaluations (including no-trade decisions, outcome, realized_return)
- outcomes

**What it must add** (append-only, new migration):
1. Post-forecast price markouts at +1h, +6h, +24h and at cutoff, for every run including untraded ones. This is the fast validation signal.
2. Pre-reveal mid 24h and 7d earlier, from candlesticks.
3. Columnized series_ticker, category, hours_to_horizon, volume_24h, OI, top-of-book sizes, research source count and age.
4. An exploration flag. Make about 20% of daily slots uniformly random among eligible markets to remove selection bias.
5. A paired no-LLM baseline probability (a calibration model of the market price) at the same timestamp.

**Model:** walk-forward by settlement date.
  `logit P = b0 + b1·logit(p_mid) + b2·(logit(q_blind) − logit(p_mid)) + b3·[that gap]·liquidity + bucket dummies + log(hours) + category (ridge) + agent dispersion + research quality`
- Make the stacked model the second `StrategyId` in place of the price-aware aggregate. Keep the market-aware revision for evaluation only.
- Gate in `trading/signals.py` and `services/campaign_decisions.py`.

**Sample size:**
- 150 to 300 settled runs to fit about 8 coefficients (10 to 20 events per coefficient).
- 100 to 400 to detect a 0.01 paired Brier gain, assuming the per-question paired Brier difference has SD 0.05 to 0.10. Replace that assumption with the empirical SD after 100 runs.
- About 1,100 trades to detect 3c per contract of PnL at 50c.
- Markouts give a go or kill read in about 2 weeks.

**Cost:** about $0.92 x N; $138 to $276 for 150 to 300 runs. Cut it first:
- Shrink the six-agent roster in `config/agents.toml`; the agents have identical inputs, so six is likely redundant.
- Add a 1-call triage step before the full pipeline.

**Kill criteria:**
- b2's 95% CI includes 0 after 300 settled runs.
- Or the stacked model fails to beat the no-LLM calibration model on out-of-sample log loss.
- Or, among the first 100 runs, the +24h markout drift toward q_blind is at most 0 (the market does not move toward q_blind).

### 4. Forecast spend allocation (H5): replace the universe scorer
Score per market m:
`Score_m = (E[max over sides of (alpha·d − (ask − mid) − fee(ask) − buffer)+] · Q_m − C_f) / C_f`
- Q_m = min(depth at prices within the edge, market cap / capital per contract).
- d is drawn from a prior that depends on category, price bucket, horizon and liquidity.
- Dispatch only markets with Score > 0, keeping the existing event and category diversity.

Changes against `_forecastability_score`:
- Stop rewarding volume.
- Cap capacity by displayed depth, not by volume.
- Penalize tails and 2-3c longshots automatically, since the memory notes the current ranking favors them.
- Price horizon in through the d prior.

Practical rules until fitted:
- Prices 0.15 to 0.85 only.
- Horizon at least 3 to 7 days.
- Skip Economics and Financials ladders, mentions (handled by strategy 1), sports in-game, and 15-minute crypto/FX (pure quant, no LLM edge).
- Raise the per-market cap or bankroll so that C_f / position is at most 0.5%.

**Kill criterion:** the realized PnL per forecast dollar of the new selector does not exceed that of uniformly random eligible selection over 200 forecasts.

### 5. Economics/Financials data-release ladders a day out (single-lane hypothesis)
**Evidence:**
- 24h logistic slopes: Economics 0.84 (se 0.11), Financials 0.77 (se 0.09), so both are overconfident.
- Buying YES above 90c at 24h returned −19.9% and −17.4%.

**Caveats:** only n=57 and 58, and one Q4-2025 GDP cluster drives much of it.

**Strategy:** quote or fade the overpriced near-certain strikes against a quant nowcast. The LLM role is at most parsing consensus and nowcast sources.

**Kill criterion:** the slope stays at or above 0.95 on a fresh out-of-sample window of at least 100 events.

---

## Dropped (unsupported)
- **News-latency trading (H3).**
  - Every scheduled-release series checked (CPI, payrolls, U3, claims, GDP, Fed) closes 1 to 5 minutes before the print; 26 events had zero trades after close.
  - Live reveals (Oscars, conclave, spoken words) clear in 0 to 4 s.
  - Document releases (Nobel, SCOTUS) leave windows of tens of seconds to 2 minutes. The stale size was swept by one fast trader, worth $0 to $50 per event for 100 contracts at +5 to +30 s.
  - The two GDP cases came from release-date errors, so they are not repeatable.
  - The only Kalshi-related study (whose abstract doesn't name the platform) finds prices adjust 0.64-for-1 within the minute (https://arxiv.org/abs/2606.07811).
- **Naive taker longshot or favorite strategies.**
  - Prices at 24h are calibrated (slope 1.036, se 0.04).
  - Buy NO below 10c nets −0.58%; buy YES above 90c nets −5.8%.
  - 2,175 of 2,570 sub-10c quotes had a yes bid of 0, so they were untradeable.
  - Burgi also shows the bias weakening in 2025.
- **Mention base-rate models and LLM word forecasting:** both lose to the market (see strategy 1).
- **Trading the price-aware aggregate as an independent strategy:** it is effectively the market price (see strategy 3).
- **The 1h logistic slope of 1.217:** an artifact. Bars fall mid-event for sports and mentions, and many quotes are bid 0 / ask 1c. Do not build on it.

## Caveats
- The settled sample covers Feb to Aug 2026 and is volume-selected, so it skews toward summer for heavy series. Strike ladders are correlated, so the effective n is much smaller than the row counts.
- All PnL figures are taker-side from hourly candles and trade prints, not executable depth. Fees are not rounded per order.
- Shared-IP rate limits capped sample sizes.
- Any LLM backtest would leak future information (https://arxiv.org/abs/2506.00723), so validation must be live and forward-only, which is the reason for the markout logging.
- Only public information may be used; Kalshi rules bar trading on material non-public information.
- Real money still needs the owner's explicit go-ahead.
