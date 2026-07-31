# Oracle Architecture

Oracle is a local-first forecasting research system for Kalshi markets. Its central invariant is
that blind forecasting stages receive a compiled `ForecastQuestion`, never price-bearing market
data. Market prices, orderbooks, volume, liquidity, and trade history become available only after
the blind aggregate is locked.

## System Shape

- `market` parses identifiers, fetches exact Kalshi records, compiles price-blind questions, and
  enforces quarantine.
- `research` plans evidence needs, gathers Firecrawl documents, verifies excerpts, and records
  source coverage and quality. Firecrawl is the only external research provider; Kalshi supplies
  exact market metadata through the market boundary.
- `forecasting` runs the configured six-agent roster through blind forecast, critique, blind
  revision, and market-aware revision using Vertex Gemini 3.6 Flash with high thinking.
- `aggregation` pools locked forecasts on log odds with trimming, roster priors, source-overlap
  penalties, and disagreement widening.
- `recommendation` compares the final belief with a newly fetched executable quote and applies
  fees, freshness, quantity, uncertainty, and conservative-edge gates.
- `persistence` stores immutable run graphs, provider traces, content-addressed artifacts, durable
  operations, accepted outcomes, observations, and evaluation records in SQLite.
- `evaluation` derives manifested targets from accepted outcomes, records scored or excluded v2
  evaluations, summarizes provenance-separated cohorts, and runs deterministic dataset replay.
- `services` owns forecast, outcome, replay, experiment, readiness, and execution boundaries.
- `api` exposes a loopback-only operation and inspection surface with Host, origin, CSRF, and
  content-security enforcement.
- `web` is the primary operating interface for forecasts, operations, outcomes, replay,
  experiments, evaluation, and system readiness.

## Runtime Boundaries

Oracle resolves one canonical workspace at process start. Relative SQLite, blob, cache,
experiment, replay, and lease paths remain inside that workspace. Explicit absolute state paths
remain supported and are labeled as such in System. Runtime inputs prefer workspace configuration
when present, then packaged defaults, while explicit configuration files take precedence over
both. Packaged assets and owner-maintained workspace state are carried as separate frozen path
types so changing the process directory cannot redirect a running workbench.

## Durable Operation Boundary

Forecasts, outcome synchronization, replays, and experiments enter one persisted queue. Each
operation records a canonical request hash, hash-chained append-only status and stage events,
cancellation, lineage, and a compact result receipt. One file lease prevents concurrent workers.
Startup marks abandoned work interrupted instead of pretending it completed.

Paid operations require an explicit fresh confirmation. Forecast requests bind the exact market
contract, prompt and tool configuration, agent roster, model, retry count, Gemini call and HTTP
attempt ceilings, Firecrawl request and credit ceilings, authorization fingerprint, and full
preflight hash. Experiment requests additionally bind the exact market set. Execution rechecks these
facts before the first paid call. Gemini ceilings do not claim a token or dollar limit. Exact
idempotent replays return the original operation even if readiness later changes; new work remains
blocked.

## Outcomes and Evaluation

An accepted outcome must point to the immutable Kalshi observation that established it. Provider
payloads are stored by SHA-256, and conflicting outcomes cannot overwrite an accepted record. Outcome
repair revalidates stored artifacts before deriving any missing evaluation.

Evaluation schema v2 emits every manifested target: each agent at blind, blind revision, and
market-aware phases, the blind aggregate, the final price-exposed aggregate, and the market
baseline. Missing or invalid provenance becomes an explicit exclusion. Cohorts never mix different
manifests, configs, observed models, research quality, execution modes, or domains. Paired Brier
deltas are defined as target minus contemporaneous market baseline, so a negative value is better.

## Replay and Experiments

Replay accepts only catalog entries below the packaged `examples/backtests` root or the explicit
workspace `data/replays` root. Preflight validates temporal provenance, record and byte limits,
and an exact content hash. Execution performs no live Gemini, Firecrawl, or network calls and
verifies the summary artifact before display.

Experiments accept TOML configs only from packaged or explicit workspace `config/experiments`
roots and reject cross-root catalog ID collisions. Preflight checks every exact configured ticker
and computes worst-case Gemini calls, HTTP attempts, and Firecrawl credits. Any unavailable
market, stale config, changed roster, or changed authorization blocks execution. Each market is
persisted immediately. Before success, Oracle rebuilds every record and observed provider usage
from the forecast traces, checks the exact market-set partition and ceilings, and registers only a
content-addressed summary. Partial failures remain explicit.

## Remaining Scientific Requirement

The machinery can preserve and evaluate evidence, but calibration claims still require a large,
representative set of real historical Kalshi snapshots and outcomes. Synthetic replay fixtures
exercise correctness only and must not be presented as performance evidence.
