# Oracle Architecture

Oracle is a local-first forecasting research system for Kalshi markets. The core invariant is that blind forecasting stages receive a `ForecastQuestion`, never price-bearing market data. Market prices, orderbooks, volume, liquidity, and trade history are revealed only after locked blind forecasts have been aggregated.

## Components

- `market`: parses Kalshi identifiers, fetches market metadata, compiles price-blind questions, and enforces quarantine.
- `research`: creates domain-aware research tasks, gathers cached source documents, and can use structured LLM planning and extraction.
- `tools`: exposes registry-gated blind-safe research tools, including configured MCP JSON-RPC adapters, web retrieval, Kalshi metadata, Wikipedia summaries, Open-Meteo weather forecasts, Federal Register search, arXiv search, SEC company facts, and ESPN scoreboard snapshots.
- `evidence`: stores normalized sources, fetches, claims, and claim graph edges.
- `forecasting`: defines configurable agent rosters, critiques, revisions, locked forecast outputs, and provider-neutral structured LLM engines.
- `aggregation`: pools forecasts on log-odds with robust trimming, roster prior weights, calibration weighting, source-overlap penalties, and disagreement widening.
- `recommendation`: converts final beliefs plus executable prices into BUY YES, BUY NO, or NO EDGE.
- `persistence`: stores immutable run state, source artifacts, tool traces, sanitized config snapshots, outcomes, and evaluations.
- `evaluation`: validates replay datasets, scores resolved forecasts with Brier score, log loss, calibration buckets, replay dataset provenance, backtest summaries, and per-agent metrics.
- `reporting`: renders structured markdown reports with source, evidence, uncertainty, disagreement, and edge diagnostics.
- `api`: exposes a loopback-only inspection and operation API with Host, origin, CSRF, and
  content-security boundaries. Forecast requests run through one durable local worker.
- `web`: provides the React control room, truth ledger, market cohorts, run inspection, and
  readiness views without duplicating forecasting logic.
- `orchestration`: wires the typed workflow without coupling the core to any one agent framework, and emits optional stage telemetry.

## Price Quarantine

The quarantine layer recursively scans blind-stage payload keys for price-bearing fields. A run should be invalidated if any blind input contains bid, ask, price, volume, liquidity, orderbook, trade, spread, or equivalent market microstructure fields.

## Implemented Roadmap

1. Keep the core schemas and invariants small and heavily tested.
2. Add real Kalshi ingestion and content-addressed raw artifact storage.
3. Add Gemini structured output adapters and registry-gated tool execution.
4. Add SQLAlchemy run persistence, config snapshots, and inspection endpoints.
5. Add deterministic backtesting with replay datasets, automatic post-resolution evaluation, and per-agent scoring.

## External Data Requirement

The replay infrastructure is implemented: manifests, validation, provenance, summary output, and JSONL record creation from market snapshots. Calibration quality now depends on adding real historical Kalshi snapshots and outcomes rather than synthetic data.
