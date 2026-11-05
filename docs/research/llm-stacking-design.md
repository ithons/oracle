# H4 and H5 design notes (code-grounded)

## Economics facts from the code
- Risk caps (trading/schemas.py:139-143): market 5%, event 10%, category 20%, total open 50%,
  drawdown halt 10% of bankroll. Default bankroll $1,000 per strategy, so max $50 per market.
- Gemini call ceiling 2 + 7*6 = 44 calls per forecast (preflight.py:47-67); rate card $1.50/M in,
  $7.50/M out (providers/rate_cards.py). Task-given cost ~$0.92 per forecast.
- Break-even: a forecast must earn >= $0.92 of expected net trading PnL. With $50 max position:
  at YES price 0.50, 100 contracts, need >= 0.92c realized net edge per contract IF it trades.
  If P(trade | forecast) = 0.3, required realized net edge on traded markets ~3.1c/contract.
  At 0.95 (buying the favorite side) $50 buys ~52 contracts with at most 5c upside each: max
  gross profit $2.6, so a 0.92 forecast needs a > 35% capture of the max upside. Longshot-side
  forecasts on a $1k bankroll are close to uneconomic.
  => Forecast cost / max position = 1.8%. Either bankroll per market rises (>= $250/market makes
  cost 0.4%), or cost per forecast falls (cheap triage), or the selector targets markets where
  displayed depth can absorb the full cap at the edge price.

## H4 feature model: what is already logged vs missing
Already persisted per run:
- aggregations: phase in {blind, blind_revision?, market_aware/final}, probability, interval,
  weights, diagnostics (disagreement) -> features q_blind, q_final, interval width, dispersion.
- forecasts: per-agent probability/interval/confidence per phase -> agent spread.
- market_reveals: revealed_at, yes_bid/ask, no_bid/ask, depth, spread, payload.
- universe_observations: full enriched market payload at scan (volume, volume_24h, OI,
  last_price, close/expiration/occurrence times, category, series via enrichment).
- forecast_jobs: research_quality, trade_cutoff_at, rank; universe_decisions: score_bps.
- policy_decisions / policy_evaluations: every decision incl. no-trade, outcome, realized_return.
- outcomes / outcome_observations: finalized result.
Missing (must add, append-only, new migration):
1. Post-forecast price markouts: mid and executable bid/ask at +1h, +6h, +24h and at trade
   cutoff for EVERY forecast run (traded or not). This is the fastest validation signal:
   does the market move toward q_blind? Gives evidence in days, not at settlement.
2. Pre-forecast price history: mid 24h and 7d before reveal (momentum / recent-news feature),
   from candlesticks at reveal time.
3. Columnized features (avoid JSON scraping): series_ticker, category, hours_to_horizon at reveal,
   volume_24h, open_interest, top-of-book sizes, research source count and newest source age.
4. An exploration flag: whether the market was chosen by the ranked selector or by a random
   exploration slot (selection-bias correction; recommend 20% of daily slots random among
   eligible).
5. A no-LLM baseline probability logged alongside: the longshot-calibration model's output for
   the same market at the same timestamp (so the stacking test is paired).

Model (fit offline, walk-forward by settlement date, never random split):
  logit P(yes) = b0 + b1*logit(p_mid) + b2*(logit(q_blind) - logit(p_mid))
               + b3*(logit(q_blind)-logit(p_mid))*liq + b4*bucket_dummies(p_mid)
               + b5*log(hours_to_horizon) + b6*category effects (hierarchical / ridge)
               + b7*agent_dispersion + b8*research_quality
  Trade only when the stacked probability minus the executable price minus fee clears the gate.
  The LLM claims an edge only if b2 > 0 with CI excluding 0 AND the stacked model beats the
  no-LLM model (b2 = b3 = b7 = 0) on out-of-sample log loss.

Sample size: paired Brier difference per question typically has SD 0.05-0.10 (assumption, to be
replaced by the empirical SD from the first 100 settled runs). Detecting a 0.01 mean Brier
improvement at 2 sigma needs n = (2*SD/0.01)^2 = 100-400 settled forecasts; detecting a 3c net
per-contract PnL edge at a 0.5 price (per-contract SD ~0.5) needs (2*0.5/0.03)^2 ~ 1,100 trades.
Logistic with ~8 features: >= 10-20 events per coefficient -> 150-300 settled runs minimum.
At 10 forecasts/day that is 15-30 days for the Brier test, months for a PnL test. Markouts
(+24h price move toward q) are ~3-5x less noisy and give a go/kill signal in ~2 weeks.

## H5 selector score (expected PnL per forecast dollar)
For eligible market m at scan time with executable YES ask a, NO ask a' (=1-yes_bid):
  c_m(side) = fee(price) + buffer             (spread is already in using the ask)
  D_m        = prior distribution of d = q_stack - p_mid (category, bucket, horizon, liquidity),
               fitted from logged runs; before data, use d ~ N(0, s_cat) with s_cat from literature.
  edge_m     = E[ max(alpha * d - (a - p_mid) - c, 0, alpha*(-d) - (a' - (1-p_mid)) - c') ]
               where alpha in [0,1] is the fitted share of LLM-market disagreement that is real
               (b2 from H4; prior alpha 0.1-0.2 until measured).
  Q_m        = min(depth available at prices within the edge, cap_market / capital_per_contract)
  Score_m    = (edge_m * Q_m - C_forecast) / C_forecast
Dispatch only markets with Score_m > 0, highest first, subject to event/category diversity.
Key differences vs the current _forecastability_score: (1) volume is not rewarded (volume
predicts efficiency; Q is bounded by depth, not volume), (2) spread enters via the ask in edge,
(3) longshots are penalized automatically because max upside per dollar of cap is small on the
favorite side and the LLM is bad at tail probabilities, (4) horizon enters via s_cat(horizon).

