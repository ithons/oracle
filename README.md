# Oracle

*A research-grade forecasting pipeline for Kalshi prediction markets.*
*Python · FastAPI · Pydantic · SQLAlchemy — [github](https://github.com/ithons/oracle)*

The hard part of forecasting with language models isn't the model. It's not fooling yourself.

Every prediction market publishes a live price, and that price is the crowd's answer to the exact question you're asking. If any of it reaches the model — through the prompt, a retrieved article, a tool call that quietly returns the current odds — the model isn't forecasting anymore, it's paraphrasing the market. The result looks brilliant in a backtest and means nothing.

Oracle is built so that can't happen. It enforces a blind-forecasting quarantine at two layers: the model layer and the tool layer. The forecasting stage never sees a market's current price before it commits a probability, and the research tools the model calls are wrapped so they can't leak it either. The commitment is logged before any resolution data exists, so a backtest replays exactly what the model knew at decision time and nothing more.

Around that core it's a real pipeline, not a notebook. Typed Pydantic schemas end to end, log-odds aggregation across independent agents and runs, calibration-weighted combination (Brier and log-loss), fee-aware recommendation math so a "good" forecast that loses money after Kalshi's fees is correctly called a pass, and a deterministic backtest replay persisted through SQLAlchemy. A FastAPI service and a local UI let me inspect any run end to end.

It grew out of a research result worth stating plainly: on 822 resolved markets, the best single-model forecaster earned +4.0% ROI against the human crowd's −0.5%, at statistically indistinguishable accuracy (77.9% vs. 79.9%, p = 0.004) — and filtering to markets with medium crowd disagreement doubled that to +9.1%. Oracle is the engineering that makes a claim like that reproducible instead of lucky.

## Simple Use

1. Install the local environment:

```bash
uv sync --all-groups
```

2. Check the app can load its config:

```bash
uv run oracle doctor
```

3. Configure real forecast mode.

Authenticate with Vertex AI through Application Default Credentials:

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
```

If your ADC user credential requires a quota project, set this too:

```bash
export GOOGLE_VERTEX_QUOTA_PROJECT=your-project-id
```

If these variables are exported from your shell profile, `uv run oracle ...` reads
them directly. You do not need to re-authenticate per project after ADC is set up,
as long as `gcloud auth application-default print-access-token` works.

Then edit `config/default.toml` so bootstrap fallback is off, the provider is
Vertex, and at least one live research tool class is on:

```toml
[llm]
provider = "vertex"
vertex_project_env = "GOOGLE_VERTEX_PROJECT"
vertex_location = "global"
vertex_location_env = "GOOGLE_VERTEX_LOCATION"

[tools]
bootstrap_enabled = false
live_api_enabled = true
live_web_enabled = true
```

4. Run a real forecast from a Kalshi ticker or URL:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES
```

Oracle refuses to emit a normal forecast if it would use deterministic or bootstrap
components. For a plumbing smoke test only:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --smoke-test
```

For a local Kalshi market JSON fixture:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
```

5. Save a forecast run to the local SQLite database:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --persist
```

6. Run the edge-audit experiment:

```bash
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --persist
```

This runs the normal forecast pipeline on a basket of markets, keeps the
production recommendation unchanged, records shadow policies, and writes JSONL
results under `data/experiments/edge_audit_v1/`. Use `--limit 3` for a shorter
trial run.

7. Inspect saved runs in the local API:

```bash
uv run uvicorn oracle.api.app:app --reload
```

Then open `http://127.0.0.1:8000/`.

By default, Oracle stores local state under `data/` and uses `data/oracle.sqlite3`.
No Docker service is required.

## Current implementation

This repo now contains the v1 architecture foundation:

- typed Pydantic domain schemas
- Kalshi identifier parsing and market-question compilation
- price quarantine checks for blind forecasting stages
- structured evidence and forecasting output models
- structured LLM research planner and evidence extractor, opt-in behind the CLI research switch
- domain-aware deterministic research planning for specialized tool routing
- versioned prompt templates and provider-neutral structured LLM forecasting engine
- Vertex AI Gemini structured-output adapter using gcloud ADC access tokens
- CLI-wired registry-based tool policy, blind-stage enforcement, local tool-result caching, and durable tool-call traces
- MCP research tool adapter with JSON-RPC stdio transport and blind-stage price-leak checks
- opt-in local MCP server profiles in `config/mcp.toml`
- opt-in HTTP-backed web fetch and JSON search tools with mocked test coverage
- opt-in price-redacted Kalshi metadata research tool for blind stages
- opt-in Wikipedia, Open-Meteo, Federal Register, arXiv, SEC, and ESPN domain research tools
- robust log-odds forecast aggregation
- fee-aware recommendation math
- edge-audit diagnostics and shadow recommendation policies
- fixed edge-audit experiment basket with runtime market replacement
- deterministic backtest replay from JSONL files, manifests, or shard directories
- replay dataset metadata in backtest summaries for calibration provenance
- backtest dataset validation for duplicates, scoreability, and temporal leakage
- SQLAlchemy persistence schema
- sanitized immutable config snapshots for persisted runs
- content-addressed blob store
- optional workflow stage telemetry for timing and failure diagnostics
- read-only FastAPI inspection endpoints for runs, evaluations, and outcomes
- structured markdown reports with evidence, source, uncertainty, and edge diagnostics
- calibration-weighted aggregation hooks for future historical agent scoring
- backtest summaries with per-agent, per-phase Brier and log-loss scoring
- learned calibration weights generated from backtest agent scores
- outcome watcher command for resolved-market evaluation
- configurable TOML agent rosters with aggregation prior weights
- local read-only HTML inspection UI for persisted runs
- CLI scaffolding
- unit tests for the critical invariants

## Setup

```bash
uv sync --all-groups
```

The default database is `data/oracle.sqlite3`; no Docker service is required.

## Checks

Inside this sandbox, use the workspace cache:

```bash
UV_CACHE_DIR=.uv-cache uv run --no-sync pytest
UV_CACHE_DIR=.uv-cache uv run --no-sync ruff check
UV_CACHE_DIR=.uv-cache uv run --no-sync mypy src tests
```

## CLI

```bash
uv run oracle doctor
uv run oracle parse KXEXAMPLE-26JUN30-YES
uv run oracle compile-question path/to/kalshi_market.json
uv run oracle ingest-market KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
uv run oracle forecast KXEXAMPLE-26JUN30-YES
uv run oracle forecast KXEXAMPLE-26JUN30-YES --smoke-test
uv run oracle forecast KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
uv run oracle forecast KXEXAMPLE-26JUN30-YES --engine llm --research-engine llm
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --persist
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --limit 3
uv run oracle record-outcome KXEXAMPLE-26JUN30-YES yes
uv run oracle evaluate-run <run-id>
uv run oracle watch-outcomes
uv run oracle make-backtest-record path/to/kalshi_market.json --case-id example --as-of 2026-01-01T00:00:00Z --outcome yes --resolved-at 2026-01-02T00:00:00Z
uv run oracle validate-backtest path/to/replay_manifest.toml
uv run oracle validate-backtest examples/backtests/synthetic/manifest.toml
uv run oracle backtest path/to/backtest_records.jsonl
uv run oracle backtest path/to/replay_manifest.toml --summary-json data/backtests/summary.json
```

## API

```bash
uv run uvicorn oracle.api.app:app --reload
```

```text
GET /health
GET /
GET /markets/parse?value=KXEXAMPLE-26JUN30-YES
GET /runs
GET /runs/{run_id}
GET /ui/runs/{run_id}
GET /runs/{run_id}/evaluations
GET /markets/{market_ticker}/outcome
```
