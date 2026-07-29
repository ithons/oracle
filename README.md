# Oracle

A forecasting pipeline for Kalshi prediction markets, built around one problem: the market already publishes the answer, and if any of it reaches the model then you are not forecasting, you are paraphrasing the crowd. Six LLM agents each forecast a question stripped of every price-bearing field, critique each other, revise, and get pooled in log-odds space. Only then is the price revealed, for a single movement-capped revision and a fee-aware BUY YES / BUY NO / NO EDGE call.

The interesting part is not the forecasting, it is the paranoia around it. Price leakage is blocked at four independent layers, and the engine treats the model as an unreliable narrator about its own certainty: self-reported confidence, calibration, and effective sample size are all capped before any of them can move a weight.

## Setup

```bash
uv sync --all-groups
uv run oracle doctor
```

Forecasts run on Vertex AI Gemini through Application Default Credentials. There is no Google SDK dependency; the client shells out to `gcloud auth application-default print-access-token` and speaks REST.

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
export GOOGLE_VERTEX_QUOTA_PROJECT=your-project-id   # only if your ADC credential needs one
```

The committed `config/default.toml` is already set for live mode, so there is nothing to edit before a first run. Local state lives under `data/`, in `data/oracle.sqlite3`. No Docker.

## Running it

```bash
uv run oracle parse KXEXAMPLE-26JUN30-YES
uv run oracle compile-question path/to/kalshi_market.json
uv run oracle forecast KXEXAMPLE-26JUN30-YES --persist
uv run oracle record-outcome KXEXAMPLE-26JUN30-YES yes
uv run oracle evaluate-run <run-id>
uv run oracle watch-outcomes
uv run oracle policy-report --limit 50
uv run oracle backtest path/to/records.jsonl --summary-json data/backtests/summary.json
```

Oracle refuses to emit a normal forecast if it would fall back to deterministic or bootstrap components, so a run either used the real pipeline or it failed. `--smoke-test` bypasses that for plumbing checks only, and `--market-json` takes a local fixture instead of hitting Kalshi.

`uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --persist` runs the whole pipeline across a fixed basket of 15 markets in 10 domains, leaves the production recommendation untouched, and records shadow policies alongside it. `--limit 3` for a short trial.

A read-only inspection UI (server-rendered, no JavaScript) covers persisted runs, evaluations, and outcomes:

```bash
uv run uvicorn oracle.api.app:app --reload   # http://127.0.0.1:8000/
```

## The quarantine

`config/tools.toml` declares 14 tools, exactly one of which (`kalshi_market_prices`) is `price_bearing = true` and `blind_allowed = false`. The blind stage checks tool declarations, scans payloads against 17 price-key fragments, re-checks at the MCP adapter boundary for external research tools, and checks the assembled context again. Four layers for one invariant is deliberate. A research tool that helpfully returns "current odds: 63%" defeats the entire experiment, and it does it silently, so one check being correct is not good enough.

Every domain model is a frozen Pydantic model with `extra="forbid"`. An untyped dict crossing a stage boundary is exactly how a price ends up somewhere it should not be.

## Aggregation

Pooling is a trimmed log-odds mean (trim 0.15) over per-agent prior weights and calibration weights derived from historical Brier and log-loss, shrunk toward 1.0 with a 20-observation count and clamped to [0.25, 4.0]. Consensus is penalized when agents share sources, when they cite no evidence, and when they have already seen the market. The market-aware revision is capped at 0.30 influence without evidence depth and 0.50 with it, so a price can inform a forecast but cannot overwrite it.

Recommendations need a post-fee edge above `min_edge` (0.02) plus a 0.01 uncertainty buffer. Rejected-but-close trades are recorded as paper candidates so the gate itself can be evaluated without money behind it.

## What it has not shown yet

There is no accuracy or ROI number here, and I am not going to invent one. Across every live edge-audit record so far the recommendation was NO EDGE, 40 out of 40. The conservative gate has never once cleared on a real market. The machinery is built and tested; the evidence that it beats the market is not in.

`oracle backtest` is also not yet what its name suggests. `_run_case` hardcodes the deterministic research and forecasting engines, so replay never invokes the LLM, and the per-agent Brier and log-loss scores it produces describe that stub rather than the real pipeline. The replay, leakage validation, and calibration weighting all work. They are just not currently scoring the thing you would want scored. Wiring the live engines into replay is the next piece of work.

## Checks

```bash
uv run pytest        # 134 tests
uv run ruff check
uv run mypy src tests
```

## License

MIT
