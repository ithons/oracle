# Oracle

Oracle is a research pipeline for forecasting Kalshi markets without quietly copying the market. It compiles a price-blind question, gathers time-stamped evidence, runs six forecasters through critique and revision, and aggregates their locked beliefs. Only then does it reveal the market. A fresh quote is fetched after the final aggregation for the recommendation gate.

The system preserves three distinct facts:

- what the agents believed before seeing price;
- how that belief changed after price exposure;
- whether the final belief cleared executable price, fee, freshness, quantity, and uncertainty gates.

Oracle does not place orders or observe fills. Policy results are counterfactual one-contract quote returns, not portfolio ROI.

## Current status

This is research software, not a validated trading strategy. No persisted result currently establishes that Oracle beats the market.

`oracle replay` is deliberately labeled deterministic pipeline replay. It validates temporal provenance, rejects resolution leakage, and scores each case against its contemporaneous market probability. Its default runner does not recreate historical LLM calls or historical web research, so it is not presented as a live-model backtest.

## Setup

Use the project virtual environment for every command:

```bash
uv sync --all-groups
```

Live forecasts use Vertex AI through Google Application Default Credentials:

Oracle supports one model configuration: Gemini 3.6 Flash with maximum (`high`) thinking.
Sampling parameters are intentionally left to the model.

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
```

A real forecast also requires Firecrawl search. Keep the API key outside the repository and expose it through the configured environment variable:

```bash
export FIRECRAWL_API_KEY=your-firecrawl-api-key
```

Then check the whole environment:

```bash
uv run oracle doctor
```

`doctor` fails when Firecrawl search, prompts, the agent roster, project configuration, or storage access is not ready. It detects configured credentials but does not spend Firecrawl credits or retrieve an ADC token.

Live research treats search text as discovery only. For the standard four-task plan, Oracle can spend up to 8 search credits, then selects no more than six unique-host pages for basic-proxy scrapes at an estimated 1 credit each. That is a 14-credit pre-cache ceiling under Firecrawl's current pricing. Each page is capped at 20,000 characters and the admitted scraped corpus at 80,000 characters. Actual search credits, scrape estimates, cache hits, selection ranks, and truncation are retained with the run.

Initialize local state explicitly:

```bash
uv run oracle init-db
```

This creates or migrates `data/oracle.sqlite3`. The inspection server never creates or migrates the database.

## Core commands

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --persist
uv run oracle record-outcome KXEXAMPLE-26JUN30-YES yes
uv run oracle evaluate-run <run-id>
uv run oracle watch-outcomes
uv run oracle policy-report --limit 50
```

Normal forecasts refuse deterministic engines, bootstrap research, or missing general search. Use `--smoke-test` only to exercise plumbing. `--market-json` accepts a local market fixture.

Outcome watching records only finalized markets with a settlement timestamp. Historical market lookup is used when the active endpoint no longer contains the ticker.

For curated replay datasets:

```bash
uv run oracle validate-replay examples/backtests/synthetic/manifest.toml
uv run oracle replay examples/backtests/synthetic/manifest.toml
uv run oracle make-replay-record --help
```

Every replay record needs a unique `case_id`, an offset-aware `as_of`, and `snapshot_at` provenance. Scored records also need an outcome resolved after `as_of`.

## Browser workbench

Launch the local workbench after initializing the database:

```bash
uv run oracle gui
```

The launcher builds the React client, binds one worker to `127.0.0.1`, and opens the browser.
Use `--no-open` when browser launch is undesirable. The workbench starts persisted live
forecasts only after readiness passes and the user confirms provider cost. It exposes active
stages, durable failures, the blind-to-reveal seam, recommendation math, evidence provenance,
configuration hashes, and outcomes. A missing or stale schema produces a setup error instead
of mutating state.

## Integrity model

Price-bearing tools are forbidden during blind phases. Oracle checks declared tool capabilities, nested payload keys, semantic price language, cached documents, assembled research context, and forecast text. Evidence claims must resolve to real source fetches, and forecast citations must resolve to claims in the run graph.

Runs are append-only. Repeated forecasts retain independent traces, failures retain terminal stage and LLM metadata, and SQLite foreign keys are enabled on every connection. Raw source and market payloads live in the ignored `data/` tree.

## Verification

```bash
uv run pytest
uv run ruff check
uv run mypy src tests
cd web && npm test && npm run typecheck && npm run build
```

## License

MIT
