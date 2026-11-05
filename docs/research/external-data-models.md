# Research report: external-data-models

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

## Verdict
Neither family beats doing nothing after fees. Weather (B) loses money, and the result is statistically clear. Crypto (A) is indistinguishable from zero. I don't recommend adding either as a live trading strategy. The crypto t-distribution model is at most a candidate paper-only shadow signal, and it needs a test window longer than 10 days in one regime first. I skipped economic releases (C): the window had one GDP release and no CPI settlement, so the sample is too small to say anything.

## Method (shared)
- **Entry price:** the yes_ask close of the Kalshi candle ending at the entry time. The NO ask is 100 minus the yes_bid close. An ask of 100c or a bid of 0c counts as an empty book, and only prices from 3c to 97c are tradable.
- **Trade rule:** buy a side when fair minus ask minus the exact per-contract fee is at least the buffer.
- **Fees:** the exact Kalshi taker fee from Oracle's own `oracle.trading.fees.taker_fee_steps` (ceil to $0.000001, then the order balance rounded to $0.01).
- **Grid:** buffers of 2c, 5c and 8c, at 1 and 10 contracts per trade.
- **Brier:** model vs Kalshi mid, on markets quoted on both sides.
- **Bootstrap:** 10k resamples by event. Crypto is clustered by settlement print, so KXBTC and KXBTCD for the same hour count as one cluster.
- **No-lookahead:**
  - Crypto spot is the Coinbase close of the last completed minute.
  - DVOL (Deribit's implied-vol index) is the last completed hourly bar.
  - Realized vol uses the prior 24h of 1-minute returns.
  - Weather calibration for day D only uses days up to D-2.

## A. Crypto: KXBTCD (10 days, 232 events), KXETHD (5 days, 117), KXBTC ranges (4 days, 93)
- **Model:** lognormal, or Student-t with 4 degrees of freedom, on spot. Vol is either DVOL or 24h realized vol. Variance uses tau minus 40s because settlement is a 60s average of the BRTI index.
- **Entries:** hourly events at 40 and 15 minutes before close. Daily 5pm events at 6h, 3h and 1h before close.
- **Brier (model vs Kalshi mid):** Kalshi is better in every case.

| Series | dvol | rv24 | rv24_t4 | Kalshi mid |
|---|---|---|---|---|
| KXBTCD | 0.0954 | 0.0930 | 0.0912 | 0.0887 |
| KXETHD | 0.0937 | 0.0909 | 0.0893 | 0.0886 |
| KXBTC | 0.0871 | 0.0857 | 0.0848 | 0.0844 |

- **Blend:** a 50/50 blend of t4 and mid beats mid by only 0.0001 to 0.0002 on two series, which is within noise.
- **PnL:** every grid cell's 95% CI spans zero, and dvol at a 2c buffer loses significantly.
- **Primary spec:** rv24_t4, 5c buffer, 10 contracts, pooled. I picked this spec after the grid ran, on Brier, so with a 54-cell grid some positive cells are expected by chance.
  - 1206 trades, net +$90.02 after $123.98 in fees, on $5,810 staked (+1.5%).
  - 95% CI [-$251, +$420]; probability PnL is at or below zero: 0.29.
- **Edge doesn't hold up:** claimed edge averaged 8.3c per contract, but realized PnL was 0.75c. On the traded markets only, model Brier is 0.151 vs Kalshi mid 0.144.

## B. Weather: KXHIGH for NY, CHI, MIA, AUS, DEN, LAX, PHIL (Aug 30 to Oct 28, 420 events)
- **Forecasts:** two archived Open-Meteo sources.
  - The Single Runs API gives exact as-of forecasts from the 00Z run (archived since Apr 2, 2026). "r1" enters at noon local the day before; "r0" enters at 9am local on the day.
  - The Previous Runs API ("p1" and "p2") adds two more entry setups.
- **Calibration:** Normal distribution around the forecast high, with a trailing 45-day bias and 120-day spread. Ground truth is Kalshi's own `expiration_value`.
- **Model selection:** chosen only on pre-test data. The top three by RMSE were AIFS, NBM and ICON; RMSE was about 2.2 to 2.7F.
- **Brier:** the model is well calibrated but less sharp than the market, and Kalshi wins in every city.

| Setup | Model | Kalshi mid |
|---|---|---|
| sel3:r1 | 0.127 | 0.111 |
| sel3:r0 | 0.154 | 0.125 |

- **PnL:** negative in every cell. Primary (sel3 r0 and r1 pooled, 5c buffer, 10 contracts):
  - 1946 trades, net -$739.74 on $7,150 staked (-10.3%).
  - 95% CI [-$1,146, -$327]; probability PnL is at or below zero: 0.9995.
- **Edge doesn't hold up:** claimed edge averaged 14.8c, but realized PnL was -3.8c per contract. On the traded markets, model Brier is 0.194 vs mid 0.151, which is adverse selection.

## Live measurement (2026-10-29 about 21:39Z, top of book, 10 contracts)
- **Crypto** (`out/live_edges_crypto.csv`, spot read seconds after the book):
  - 9 to 16c "edges" on the KXBTCD and KXETHD 22:00Z hourly events, for example KXETHD-26OCT2918-T2289.99 NO at 61c (fair 0.787) and KXBTCD-26OCT2918-T79599.99 NO at 75c (fair 0.867).
  - They are symmetric around spot: the model sells both tails, so the market is pricing more volatility than the model. This is exactly the kind of signal that realized about 0.75c in the backtest.
  - Ignore the crypto rows in `live_edges_all_run1.csv`; spot there was read about a minute before the book.
- **Weather** (`live_edges_all_run1.csv`, Oct 30 markets):
  - The model shows 20 to 47c "edges", for example KXHIGHAUS-26OCT30-T73 NO at 34c (fair 0.82) and KXHIGHCHI-26OCT30-T60 NO at 54c (fair 0.94).
  - These are model error, not opportunities: the model uses the 00Z run while the market already has the 12Z and 18Z runs. Do not trade them.

## Adding it to Oracle as a non-LLM strategy, if wanted later as paper-only
- **Provider:** a `FairValueProvider` protocol keyed by series prefix (KXBTCD, KXETHD, KXBTC, KXHIGH*). It returns a probability with a lower and upper interval, the same shape as `AggregationResult`. That feeds the existing `trading.signals.materialize_signal` under a new `StrategyId.QUANT_FAIR_VALUE`, so the paper broker, allocation, risk, valuation and settlement all stay unchanged. Drawdown halts are already per strategy portfolio, so it isolates cleanly.
- **Blockers:**
  - `AlphaSignalRow.run_id` is a foreign key to `forecast_runs`. That needs either a synthetic run row of a new kind with no provider calls, or a new migration appended to `persistence/migrations.py`.
  - The mandate fingerprint pins `src/oracle/**/*.py`, so landing the provider means ending the running campaign and approving a new one.
  - Fee input should use the order-level steps already in place.
- **Unverified:** whether `UniverseRules` admits hourly crypto markets that are already open at scan time (`max_daily_forecasts=8`, close-horizon window, the in-play exclusion).

## Caveats
- **Reduced coverage:** the Kalshi rate budget is shared with sibling agents on this IP and hit frequent 429s. Weather went from 20 cities to 7, and crypto got 10, 5 and 4 days.
- **Depth:** depth at the ask is unknown historically, so fills of 10 contracts are assumed. Live sizes show hundreds of contracts for KXBTCD and 18 to 83 for weather.
- **Unmodeled:** the basis between Coinbase spot and the BRTI index. Weather settles on The Weather Company values, which the residuals absorb.
- **Correlated cities:** nearby cities such as NY and PHIL are correlated, so the weather CI is somewhat narrow, but the result is not close to the line.

## Files
All under `scratchpad/quant_ext/`. No tracked files in the repo were modified.
- **Scripts:**
  - Shared: `common.py` (cached HTTP, rate limiting shared across processes, Oracle fee import, bootstrap), `backtest_core.py`
  - Crypto: `crypto_fetch.py`, `crypto_backtest.py`
  - Weather: `weather_fetch.py`, `weather_fetch_models.py`, `weather_fetch_runs.py`, `weather_model.py`, `model_select.py`, `weather_backtest.py`
  - Summary and live: `final_summary.py`, `live_edges.py` (takes `crypto` or `weather` as an argument)
- **Results in `out/`:**
  - `pooled_primary.json`, `pooled_primary_equity.png`
  - `crypto_report.json`, `crypto_equity.png`, `weather_report.json`, `weather_equity.png`
  - Per-cell `*_trades.csv` and `*_obs.csv`
  - `weather_model_selection.json`, `weather_selected_models.json`
  - `live_edges_crypto.csv`, `live_edges_all_run1.csv`, plus their summaries
- **Raw data** is in `data/` and the HTTP cache is in `cache/` (about 800MB together).
- Run with `.venv/bin/python` in that directory.
