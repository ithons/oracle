# Research report: price-path-signals

Recovered verbatim from the agent's final report (scripts and raw data did not survive; `scratchpad/` paths below no longer exist).

**Price-path signals on Kalshi: none of the 102 variants survives fees and multiple-testing correction. One variant passes Holm on paper, but it does not hold up (point 1 below).**

**Data.** 12,238 settled non-combo binary markets. They come from 1,490 series and 5,321 events, settled 2026-09-01 to 10-28.
- 6,676 are sports and 5,562 are not.
- The markets come from one rotating 3-hour settlement-time window per day (685,541 listed). I added the full settled history of 217 non-sports series, because the windows alone had too few non-sports markets.
- Filters: lifetime at least 12h, final volume at least 200, and at most 3 markets per event. Each series is capped at 8 markets for sports and 40 for non-sports. Flat-fee series are excluded.
- Hourly candles cover up to 10 days before close; 586k candles in total.
- Entry is at the ask (NO side = 1 − yes_bid). Exit is at the bid of the held side, or at settlement.
- Fees use Oracle's `oracle.trading.fees` (imported read-only): 0.07·C·P·(1−P) rounded up to $0.000001, then the order balance rounded down to $0.01. The series fee multiplier is applied. Selling before settlement pays a second taker fee.
- Base size is 10 contracts per trade. I also re-ran at 1 and 100 contracts, and with entry one hour later.
- Signals read only candles ending at or before the entry time. Only one position per market per variant is open at a time.
- The CI is a 90% bootstrap that resamples whole events (4,000 draws). Holm and BH corrections are across all 102 variants.

**Multiple testing.** 84 variants were written to a file before any result: `data/preregistered_grid_v1_84.json`. After the first run showed fades losing about 25%, I added 18 "follow the move" variants (family F), so the denominator is 102. The 1-contract, 100-contract and one-hour-lag runs re-price the same trades, so they don't count as extra tests.

**Every variant (10 contracts, same-hour entry):** mean return per trade, 90% CI, Holm p, max drawdown, sports vs non-sports mean, mean with one-hour-later entry. All curves are drawn in time order in `out/equity_key_variants.png`; per-variant equity CSVs are in `out/equity_q10_lag0/`.
```
R = fade a move >= t cents over k hours; hold h hours or S = to settlement
R_k1_t10_h6   5280 -24.5 [-27.6,-21.1] holm=1 dd=$3050 sp=-23.3 ns=-25.6 lag1=-23.9
R_k1_t10_h24  4409 -22.7 [-26.7,-18.7] holm=1 dd=$2115 sp=-23.3 ns=-22.1 lag1=-22.5
R_k1_t10_hS   3844 -18.3 [-22.9,-13.5] holm=1 dd=$1193 sp=-19.5 ns=-16.5 lag1=-17.0
R_k1_t20_h6   2466 -27.1 [-32.7,-21.1] holm=1 dd=$1397 sp=-25.4 ns=-29.4 lag1=-30.8
R_k1_t20_h24  2295 -24.9 [-31.2,-18.6] holm=1 dd=$1071 sp=-26.4 ns=-22.7 lag1=-28.4
R_k1_t20_hS   2156 -22.3 [-28.9,-15.3] holm=1 dd=$833  sp=-24.8 ns=-18.2 lag1=-24.5
R_k3_t10_h6   6406 -25.3 [-28.0,-22.6] holm=1 dd=$3787 sp=-24.1 ns=-26.2 lag1=-23.5
R_k3_t10_h24  5004 -24.5 [-28.1,-21.0] holm=1 dd=$2462 sp=-23.1 ns=-25.9 lag1=-20.2
R_k3_t10_hS   4168 -20.0 [-24.5,-15.6] holm=1 dd=$1309 sp=-19.7 ns=-20.5 lag1=-13.9
R_k3_t20_h6   3123 -27.7 [-32.4,-22.6] holm=1 dd=$1634 sp=-26.7 ns=-28.6 lag1=-27.4
R_k3_t20_h24  2785 -26.2 [-31.7,-20.4] holm=1 dd=$1247 sp=-28.8 ns=-23.1 lag1=-24.0
R_k3_t20_hS   2550 -23.0 [-29.1,-16.4] holm=1 dd=$851  sp=-27.2 ns=-17.7 lag1=-20.0
R_k6_t10_h6   6848 -25.4 [-28.2,-22.5] holm=1 dd=$3968 sp=-22.7 ns=-27.2 lag1=-27.4
R_k6_t10_h24  5113 -25.5 [-29.2,-21.7] holm=1 dd=$2690 sp=-22.5 ns=-28.5 lag1=-27.1
R_k6_t10_hS   4177 -19.8 [-24.6,-14.8] holm=1 dd=$1329 sp=-19.1 ns=-20.6 lag1=-20.7
R_k6_t20_h6   3367 -27.4 [-32.1,-22.4] holm=1 dd=$1704 sp=-25.2 ns=-29.3 lag1=-30.5
R_k6_t20_h24  2928 -25.3 [-30.8,-19.3] holm=1 dd=$1290 sp=-26.1 ns=-24.5 lag1=-27.4
R_k6_t20_hS   2638 -22.4 [-29.1,-15.3] holm=1 dd=$881  sp=-24.6 ns=-19.8 lag1=-21.2
M = follow a move >= t cents over k hours (24-72h momentum)
M_k24_t5_h24  6220 -12.4 [-14.0,-10.9] holm=1 dd=$4019 sp=-7.9 ns=-16.6 lag1=-16.0
M_k24_t5_hS   3953  -8.0 [-10.4, -5.6] holm=1 dd=$1414 sp=-6.6 ns=-10.1 lag1=-11.7
M_k24_t10_h24 4094 -10.3 [-12.2, -8.5] holm=1 dd=$2560 sp=-6.3 ns=-14.3 lag1=-14.6
M_k24_t10_hS  3012  -7.1 [ -9.5, -4.4] holm=1 dd=$1122 sp=-5.7 ns=-9.0  lag1=-10.6
M_k24_t20_h24 2387  -7.9 [ -9.9, -5.9] holm=1 dd=$1238 sp=-4.7 ns=-11.3 lag1=-12.4
M_k24_t20_hS  1981  -5.8 [ -8.2, -3.2] holm=1 dd=$715  sp=-4.3 ns=-7.7  lag1=-11.2
M_k48_t5_h24  4671 -12.5 [-14.1,-10.8] holm=1 dd=$3158 sp=-8.3 ns=-15.6 lag1=-16.3
M_k48_t5_hS   2349  -6.0 [ -9.5, -2.4] holm=1 dd=$710  sp=-5.1 ns=-7.3  lag1=-11.3
M_k48_t10_h24 2981 -11.0 [-12.9, -9.0] holm=1 dd=$1965 sp=-7.7 ns=-13.8 lag1=-14.3
M_k48_t10_hS  1779  -6.5 [ -9.9, -3.1] holm=1 dd=$645  sp=-5.6 ns=-7.7  lag1=-10.1
M_k48_t20_h24 1696 -10.5 [-12.8, -8.2] holm=1 dd=$1168 sp=-6.5 ns=-14.1 lag1=-15.5
M_k48_t20_hS  1170  -7.1 [-10.6, -3.4] holm=1 dd=$509  sp=-4.8 ns=-10.0 lag1=-14.8
M_k72_t5_h24  4014 -13.2 [-14.9,-11.4] holm=1 dd=$2868 sp=-9.1 ns=-16.0 lag1=-15.6
M_k72_t5_hS   1958  -6.0 [ -9.6, -2.2] holm=1 dd=$617  sp=-5.0 ns=-7.2  lag1=-9.7
M_k72_t10_h24 2616 -11.8 [-13.9, -9.9] holm=1 dd=$1862 sp=-8.9 ns=-14.0 lag1=-13.9
M_k72_t10_hS  1514  -6.1 [ -9.7, -2.4] holm=1 dd=$591  sp=-7.1 ns=-4.8  lag1=-8.1
M_k72_t20_h24 1512 -10.0 [-12.3, -7.9] holm=1 dd=$1032 sp=-6.5 ns=-13.1 lag1=-13.9
M_k72_t20_hS  1015  -6.6 [-10.1, -3.1] holm=1 dd=$441  sp=-6.0 ns=-7.4  lag1=-12.1
C = buy the leading side in the final n hours, hold to settlement; bucket = leader's ask price
C_n6_all      6280  -4.1 [-5.4,-2.8] holm=1 dd=$2071 sp=-4.2 ns=-3.4 lag1=-3.6
C_n6_b50_70   2386  -3.8 [-6.7,-1.0] holm=1 dd=$635  sp=-4.2 ns=+5.2 lag1=-3.6
C_n6_b70_85   1754  -6.2 [-8.5,-3.9] holm=1 dd=$911  sp=-5.9 ns=-10.4 lag1=-5.4
C_n6_b85_95   1183  -3.4 [-5.2,-1.7] holm=1 dd=$395  sp=-3.3 ns=-4.5 lag1=-3.5
C_n6_b95_99    957  -1.8 [-3.0,-0.7] holm=1 dd=$191  sp=-1.4 ns=-2.8 lag1=-1.1
C_n24_all     8804  -3.5 [-4.5,-2.5] holm=1 dd=$2573 sp=-4.4 ns=-1.9 lag1=-3.5
C_n24_b50_70  2628  -3.5 [-6.3,-0.8] holm=1 dd=$697  sp=-3.8 ns=-1.8 lag1=-2.5
C_n24_b70_85  1970  -4.9 [-6.9,-2.8] holm=1 dd=$798  sp=-5.4 ns=-2.1 lag1=-5.2
C_n24_b85_95  1483  -5.0 [-6.7,-3.3] holm=1 dd=$686  sp=-4.9 ns=-5.4 lag1=-4.8
C_n24_b95_99  2723  -1.7 [-2.4,-1.0] holm=1 dd=$480  sp=-3.1 ns=-1.1 lag1=-1.2
C_n72_all     9557  -4.1 [-5.1,-3.2] holm=1 dd=$3245 sp=-5.0 ns=-2.8 lag1=-3.7
C_n72_b50_70  2735  -4.7 [-7.4,-2.1] holm=1 dd=$947  sp=-4.7 ns=-5.2 lag1=-4.0
C_n72_b70_85  2172  -5.6 [-7.6,-3.6] holm=1 dd=$1019 sp=-6.0 ns=-4.5 lag1=-5.2
C_n72_b85_95  1618  -5.1 [-6.8,-3.4] holm=1 dd=$767  sp=-5.5 ns=-4.4 lag1=-4.6
C_n72_b95_99  3032  -2.0 [-2.6,-1.3] holm=1 dd=$607  sp=-3.5 ns=-1.4 lag1=-1.6
C_n6_fixedclose    28 +1.0 [+0.9,+1.1] holm=0.03 dd=$0 ns only lag1=+0.9   <- nominal only, see point 1
C_n24_fixedclose   74 -0.6 [-5.2,+3.5] holm=1 dd=$23 ns only lag1=+0.1
C_n72_fixedclose  117 -3.0 [-10.6,+4.1] holm=1 dd=$44 ns only lag1=-4.4
Volume, open interest and spread conditioned
R_k3_t10_h24_hivol 2650 -24.7 [-30.5,-18.6] | R_k3_t10_h24_lovol 2100 -21.4 [-26.2,-16.4]
R_k3_t10_hS_hivol  2508 -23.5 [-29.6,-17.0] | R_k3_t10_hS_lovol  1708 -15.5 [-22.2,-8.7]
M_k24_t10_hS_hivol 2281  -7.1 [-9.7,-4.2]   | M_k24_t10_hS_lovol  701  -4.4 [-10.0,+1.5] (sports +0.4)
C_n6_all_hioi  1413 -4.8 [-7.8,-1.9] | C_n6_all_looi  4843 -3.9 [-5.2,-2.4]
C_n24_all_hioi  922 -3.8 [-6.9,-0.7] | C_n24_all_looi 7812 -3.4 [-4.5,-2.4]
C_n72_all_hioi  533 -2.5 [-5.8,+0.6] | C_n72_all_looi 8951 -4.2 [-5.2,-3.3]
R_k3_t10_h24_spread3 2924 -17.6 [-24.1,-11.0] | R_k3_t10_hS_spread3 2679 -13.4 [-20.9,-5.5]
M_k24_t10_hS_spread3 2272 -5.0 [-7.8,-2.1]
Time of day (ET) and day of week
R_k3_t10_h24_et00_06 1088 -10.5 [-19.4,-1.4] | _et06_12 1776 -16.5 [-22.7,-9.9]
R_k3_t10_h24_et12_18 2486 -26.2 [-31.7,-20.9] | _et18_24 1801 -28.6 [-34.0,-23.0]
R_k3_t10_h24_weekday 3329 -23.7 [-27.9,-19.1] | _weekend 1835 -25.7 [-31.6,-19.8]
C_n24_all_et00_06 5763 -3.7 [-5.1,-2.3] | _et06_12 7101 -3.7 [-4.9,-2.6]
C_n24_all_et12_18 7633 -3.6 [-4.7,-2.6] | _et18_24 7023 -3.7 [-4.8,-2.5]
C_n24_all_weekday 5375 -3.4 [-4.7,-2.1] | _weekend 4606 -3.8 [-5.2,-2.3]
CLK_overnight_leader 19870 -8.5 [-8.8,-8.2] dd=$12911 | CLK_overnight_lagger 19870 -32.3 [-33.5,-31.0]
CLK_weekend_leader 3416 -5.7 [-7.1,-4.3]
F = follow the short-horizon move (added after the first run)
F_k1_t10_h6 5280 -11.8 [-13.2,-10.2] | F_k1_t10_h24 4409 -9.2 [-11.2,-7.1] | F_k1_t10_hS 3844 -6.8 [-9.2,-4.4]
F_k1_t20_h6 2466  -8.7 [-10.6,-6.8]  | F_k1_t20_h24 2295 -6.8 [-9.1,-4.5]  | F_k1_t20_hS 2156 -4.8 [-7.3,-2.2]
F_k3_t10_h6 6406 -11.6 [-12.9,-10.3] | F_k3_t10_h24 5004 -8.9 [-10.8,-6.9] | F_k3_t10_hS 4168 -6.1 [-8.5,-3.9]
F_k3_t20_h6 3123  -9.3 [-10.9,-7.7]  | F_k3_t20_h24 2785 -7.5 [-9.5,-5.4]  | F_k3_t20_hS 2550 -5.2 [-7.4,-2.8]
F_k6_t10_h6 6848 -11.5 [-12.7,-10.2] | F_k6_t10_h24 5113 -8.3 [-10.1,-6.4] | F_k6_t10_hS 4177 -5.7 [-8.1,-3.4]
F_k6_t20_h6 3367  -9.6 [-11.1,-8.1]  | F_k6_t20_h24 2928 -7.6 [-9.5,-5.6]  | F_k6_t20_hS 2638 -5.1 [-7.4,-2.8]
```
The September and October halves have the same sign for every variant except `C_n6_fixedclose`, which has too few trades to split meaningfully.

**Findings**
1. **The one Holm pass, `C_n6_fixedclose`, is not a real edge.** It is 28 trades in 18 events, all from 4 sister series (KXANTH/DEEP/OPEN/MOON VREQ/VSPEND). Every trade bought at 0.98-0.99 and won.
   - Because there are no losses, the bootstrap has zero spread and the p-value hits its floor of 1/4000.
   - With 0 losses in 28, the true loss rate could still be up to about 10% (rule of three), while break-even at 0.99 needs it under about 1%.
   - At 1 contract, the cent rounding wipes it out (+0.07%, Holm p = 1).
   - Total profit is $2.70.
   - Only 168 of the 12,238 markets have a fixed close time (no early close), so all three fixed-close variants are tiny and non-sports only.
2. **Reversal (1):** fading 10c+ moves over 1-6h loses 15-28% per trade in every cut: sports and non-sports, volume, spread, time of day, and one-hour-later entry. Large short-horizon moves carry real information.
3. **Momentum (2):** following 24-72h moves loses 5-13%. Following the short-horizon move (F) also loses, 5-12%.
4. **Fade plus follow on the same signal is a mechanics check and the only real signal in the study.** Held to settlement, fade loses about 6.3c per contract and follow about 4.4c. The sum is roughly the entry spread plus fees, which is what it should be if there is no look-ahead or sign bug. The leftover asymmetry is about 1c of continuation, roughly an order of magnitude smaller than taker costs.
5. **Convergence (3) and the longshot effect:** buying the leading side near expiry loses 3.5-4.1% for every window (6, 24, 72h). The 95-99c bucket loses least (-1.7% to -2.0%), but its realised win rate (about 96.4%) is just below the average ask paid (about 0.978). So no favorite premium survives buying at the ask; what's left is spread plus fee. The 70-85c bucket is worst (-5% to -6%).
6. **Volume and open interest (4):** conditioning makes losses smaller but never positive. Low-volume moves fade a little less badly, and a 3c spread cap cuts losses by about a third.
7. **Time of day and week (5):** fade losses are smallest overnight (00-06 ET, -10.5%) and worst in the evening (-28.6%). Convergence is flat across hours and weekday vs weekend. The clock-based strategies (overnight, weekend hold) lose 6-32%.
8. **Order size:** results are stable from 10 to 100 contracts. At 1 contract, the cent rounding takes about 0.7 more points off near-certain buys.

**Suggestion for Oracle's supervisor (not built).** There is nothing to deploy as a standalone strategy. If you want to use these results:
- **Add a guard:** at each 15-minute scan, compute the change in the mid price (or last trade when the spread is wide) over the prior 1h, 3h and 6h. Block or halve any new buy that bets against a 10c+ move unless a forecast newer than the move supports it. Blind fades lose 18-25% at settlement.
- **Don't add a "buy the near-expiry favorite" strategy** without a forecast edge of more than about 2-5c over the ask.
- **Every loss here is the spread plus the taker fee.** The obvious next study is resting orders at the bid as a maker. Most series in the sample are plain quadratic, which charges makers nothing. That needs fill-probability data this study doesn't have.

**Caveats**
- Two months of data and one regime. Market listing is a rotating 3-hour sample per day plus 217 of the 535 non-sports series I found; I stopped that fetch to save rate limit.
- The final-volume ≥200 filter is a mild selection on information from after entry. Sports is still 55% of markets after capping.
- Candles are sparse. I forward-fill bid, ask and last trade, assuming no candle means no change. A bid of 0 or ask of 1.00 is treated as no quote. Signals use the last trade when the spread is over 10c, which is flagged per trade; results without these trades are about the same.
- For markets that can close early, the convergence windows count back from `expected_expiration_time`, which can be revised after listing.
- Entry is at the same hourly snapshot as the signal. Real fills could be worse at size, since order-book depth isn't modelled.
- No maker orders or partial fills are modelled.

**Housekeeping**
- Before your message, I twice ran `pkill -f fetch_markets.py` on a generic script name. If a sibling agent was running a script with that name, it would have been killed. After your message, all my scripts were renamed with a `qts_` prefix, and I only stopped my own `qts_fetch_nonsports` process.
- My requests stayed at or under about 1 per second.
- Nothing in the repo was modified. The code sets `PYTHONDONTWRITEBYTECODE` for the fee import, but I did not check whether any `__pycache__` was written under `src`.
- A fee multiplier of 0 would be read as 1, but no market in the universe has one.

**Files** (all in `scratchpad/quant_ts/`)
- Scripts: `qts_kapi.py`, `qts_fetch_markets.py`, `qts_fetch_nonsports.py`, `qts_select_universe.py`, `qts_fetch_candles.py`, `qts_grid.py`, `qts_backtest.py`, `qts_analyze.py`, `qts_plot.py`. Python environment: `.venv`.
- Data: `data/markets/*.jsonl.gz`, `data/series_markets/`, `data/series.json`, `data/universe.json`, `data/candles.jsonl.gz`, `data/trades_{q10_lag0,q10_lag1,q1_lag0,q100_lag0}.jsonl.gz`, `data/preregistered_grid_v1_84.json`, `data/preregistered_grid.json` (all 102).
- Results: `out/variants_*.csv`, `out/report_*.txt`, `out/equity_*/<variant>.csv`, `out/equity_key_variants.png`.
