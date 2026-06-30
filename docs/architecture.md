# Oracle Architecture

Oracle is a local-first forecasting research system for Kalshi markets. The core invariant is that blind forecasting stages receive a `ForecastQuestion`, never price-bearing market data. Market prices, orderbooks, volume, liquidity, and trade history are revealed only after locked blind forecasts have been aggregated.

## Components

- `market`: parses Kalshi identifiers, fetches market metadata, compiles price-blind questions, and enforces quarantine.
- `research`: creates research tasks and eventually coordinates MCP and API tools.
- `evidence`: stores normalized sources, fetches, claims, and claim graph edges.
- `forecasting`: defines agent roles, critiques, revisions, and locked forecast outputs.
- `aggregation`: pools forecasts on log-odds with robust trimming, calibration weighting, source-overlap penalties, and disagreement widening.
- `recommendation`: converts final beliefs plus executable prices into BUY YES, BUY NO, or NO EDGE.
- `persistence`: stores immutable run state, artifacts, and future evaluation data.
- `orchestration`: wires the typed workflow without coupling the core to any one agent framework.

## Price Quarantine

The quarantine layer recursively scans blind-stage payload keys for price-bearing fields. A run should be invalidated if any blind input contains bid, ask, price, volume, liquidity, orderbook, trade, spread, or equivalent market microstructure fields.

## Initial Roadmap

1. Keep the core schemas and invariants small and heavily tested.
2. Add real Kalshi ingestion and content-addressed raw artifact storage.
3. Add Gemini structured output adapters and MCP tool execution.
4. Add Postgres migrations and run persistence.
5. Add backtesting and automatic post-resolution evaluation.
