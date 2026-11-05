# Strategy Research Index

Findings from the 2026-10-29 sweep and the first live paper races. Each report below is the
original agent's final report. Their scripts and raw data lived in temporary storage and are gone;
the methods are described well enough to rebuild them. Everything is paper or backtest. No real
money has ever been traded.

## Verdicts

| Strategy | Verdict | Key number | Report |
|---|---|---|---|
| Mentions maker (resting NO bids) | Failed first live sample | -5.2c per contract, 30 events; see below | [market-making](market-making.md), [llm-edge](llm-edge.md) |
| Blind LLM probability, traded directly | No evidence for it | Markout drift flat at n=23 to 26 | [llm-edge](llm-edge.md) |
| LLM + market blend (1/3, 2/3) | Unproven | Only open positions so far | [llm-stacking-design](llm-stacking-design.md) |
| LLM rule-risk filter (loss avoidance) | Live as triage | Value not yet measured | [llm-edge](llm-edge.md) |
| Favorite baseline (buy 85 to 95c) | Benchmark, not a profit source | About -1% net of fees in backtest | [longshot-backtest](longshot-backtest.md) |
| Taker longshots under 10c | Dead | -42% to -87% | [longshot-backtest](longshot-backtest.md) |
| Arbitrage (exclusive legs, ladders) | Dead after fees | 0 of 612 gross edges survived | [arbitrage](arbitrage.md) |
| Momentum, reversal, convergence | Dead | 0 of 102 variants survive | [price-path-signals](price-path-signals.md) |
| Generic market making | Dead | About 0 at small size, negative at size | [market-making](market-making.md) |
| Weather and crypto fair-value models | Dead | Weather -10.3%; crypto zero | [external-data-models](external-data-models.md) |
| Polymarket price as a signal | Dead | -8.5% per trade | [polymarket-signal](polymarket-signal.md) |
| News latency | Dead | Markets close before releases | [llm-edge](llm-edge.md) |

Rules that came out of this and are now defaults: no taker buys outside 30 to 95c, a two-sided
book with spread at most 10c (unfiltered, the baseline's -1.2% becomes -14.5%), no LLM buys
against a fresh 10c move, Sports off the LLM path.

## The mentions maker result

The research case was a 4c YES overpricing in pre-event mid prices plus zero maker fees. Live paper
fills did not earn it. Across both races, as of 2026-11-05: 1,292 settled contracts in 30 events,
YES sold at 54.9c and resolved at 60.1c. That is -5.2c per contract (event-bootstrap 90% interval
-15.5c to +5.1c), and 10 of 30 events were positive. The strategy hit its 10% drawdown halt on
2026-11-04. These fills are an upper bound; real orders would fill less favorably.

The likely cause is adverse selection: the bias was measured on quotes, while fills only happen
when someone chooses to take that quote.

Sold YES under 40c was positive (+11 to +15c) and 40 to 60c lost about 22c. That split was found
after seeing the results, on correlated events, so it is a hypothesis to test on fresh events with
rules fixed in advance, not a finding. Reproduce with `scripts/maker_event_analysis.py` on the VM.
