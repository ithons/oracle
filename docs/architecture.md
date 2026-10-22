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
  revision, and market-aware revision using Vertex Gemini 3.8 Flash with high thinking.
- `aggregation` pools locked forecasts on log odds with trimming, roster priors, source-overlap
  penalties, and disagreement widening.
- `recommendation` compares the final belief with a newly fetched executable quote and applies
  fees, freshness, quantity, uncertainty, and conservative-edge gates.
- `persistence` stores immutable run graphs, provider traces, content-addressed artifacts, durable
  operations, provider-attempt starts and receipts, accepted outcomes, observations, and evaluation
  records in SQLite.
- `evaluation` derives manifested targets from accepted outcomes, records scored or excluded v2
  evaluations, reports concrete evaluation debt, summarizes provenance-separated cohorts, and runs
  deterministic dataset replay.
- `services` owns forecast, outcome, replay, experiment, readiness, and execution boundaries.
- `api` exposes a loopback-only operation and inspection surface with Host, origin, CSRF, and
  content-security enforcement.
- `trading` holds the exact paper-trading primitives: contract versions, universe eligibility,
  Kalshi fee policy and rounding, ladder allocation, risk limits, the paper broker, double-entry
  accounting, valuation, and the Kalshi demo broker (not used by paper campaigns).
- `services/campaign_*` run approved mandates: the supervisor scans, dispatches budgeted forecast
  jobs, materializes signals, decides, fills on paper, values, settles, finalizes provider usage,
  and reports PnL.
- `web` is the primary operating interface for forecasts, operations, outcomes, replay,
  experiments, evaluation, provider accounting, custody, and system readiness.

## Runtime Boundaries

Oracle resolves one canonical workspace at process start. Relative SQLite, blob, cache,
experiment, replay, and lease paths remain inside that workspace. Explicit absolute state paths
remain supported and are labeled as such in System. Runtime inputs prefer workspace configuration
when present, then packaged defaults, while explicit configuration files take precedence over
both. Packaged assets and owner-maintained workspace state are carried as separate frozen path
types so changing the process directory cannot redirect a running workbench.

## Paper Campaign Boundary

A campaign mandate is created only through `oracle campaign start` with an approval token that
binds its size, bankroll, research-quality floor, universe rules, provider envelope, rate cards,
and a configuration pin (code, config, prompts, roster, project, principal; volatile credential
artifacts excluded). The supervisor ticks on a fixed cadence. Each step, job, signal, position,
and contract is isolated: a failure raises an alert and counts an attempt instead of wedging the
queue. Scanning, dispatch, and trading require an active mandate and no emergency stop. A
drawdown halt is per strategy portfolio: it rejects that portfolio's allocations while its sibling
keeps trading and forecasts keep dispatching. Dispatch stops for the UTC day once the daily
forecast cap has been dispatched; a job a restart interrupts before any provider call is
re-dispatched under a new operation key, and one that finishes after its trade cutoff is priced
but never traded. Usage above a reservation finalizes at its observed
amount with an alert and counts against later capacity. Reconciliation,
valuation, settlement, usage finalization, and outcome sync run every tick regardless, so open
positions settle after a campaign ends.

The universe scan pages a light event index from the live API, expands only events that pass the
rules within a budget, and enriches each market with its event and series metadata. Contract hashes
are built from that enriched payload at scan and again at paper dispatch, so a changed contract is
rejected. Paper fills walk the live order book with exact series fee policy and are capped by the
decision-time reservation. Positions are marked to executable bids, peak equity is an append-only
high-water mark, and settlement books only `finalized` results from `settlement_value_dollars`.
Provider cost is priced from the mandate's persisted rate cards, reported gross and net of credit,
and split evenly across strategies.

## Durable Operation Boundary

Forecasts, outcome synchronization, replays, and experiments enter one persisted queue. Each
operation records a canonical request hash, hash-chained append-only status and stage events,
cancellation, lineage, and a compact result receipt. One file lease prevents concurrent workers.
Startup marks abandoned work interrupted instead of pretending it completed. Activity queries can
filter kind and status without changing their stable pagination snapshot.

Paid operations require an explicit fresh confirmation. Forecast requests bind the exact market
contract, prompt and tool configuration, agent roster, model, retry count, Gemini call and HTTP
attempt ceilings, Firecrawl request and credit ceilings, authorization fingerprint, and full
preflight hash. Experiment requests additionally bind the exact market set. Execution rechecks these
facts before the first paid call. Gemini ceilings do not claim a token or dollar limit. Exact
idempotent replays return the original operation even if readiness later changes; new work remains
blocked.

## Provider Accounting and Custody

Every Gemini or Firecrawl request reserves an immutable start before credentials are resolved or a
network dispatch is attempted. The reservation binds its owner operation, run, authorization scope,
provider operation, and request or credit ceiling. Only the transaction that creates a reservation
may dispatch it. A terminal receipt records exact, estimated, or incomplete usage and correlates to
exactly one compatible redacted LLM or tool trace. Trace status, request counts, retries, and Gemini
token counts must agree with the receipt. Successful Vertex receipts must identify the authorized
stable model. Conflicting or substituted facts fail closed. Startup seals abandoned starts with crash
receipts whose ranges preserve what cannot be known.

Custody treats SQLite and its content-addressed blobs as one store. Audits verify schema version,
foreign keys, required triggers, row hashes, operation event chains, provider receipts, artifact
references, and physical blob closure. A browser backup action is allowed only after a clean audit;
it creates an online SQLite snapshot, packages referenced blobs, validates the archive independently,
and publishes without replacement. Restore is intentionally absent from the browser boundary.

## Outcomes and Evaluation

An accepted outcome must point to the immutable Kalshi observation that established it. Provider
payloads are stored by SHA-256, and conflicting outcomes cannot overwrite an accepted record. Outcome
repair revalidates stored artifacts before deriving any missing evaluation.

Evaluation schema v2 emits every manifested target: each agent at blind, blind revision, and
market-aware phases, the blind aggregate, the final price-exposed aggregate, and the market
baseline. Missing or invalid provenance becomes an explicit exclusion. Cohorts never mix different
manifests, configs, observed models, research quality, execution modes, or domains. Paired Brier
deltas are defined as target minus contemporaneous market baseline, so a negative value is better.

The evaluation-debt read model does not call a provider or rewrite history. A completed run without
accepted truth is awaiting an outcome, not evaluation debt. Once truth is accepted, every manifested
forecast target and policy decision must be scored or durably excluded. Missing or partial coverage
is debt; failed and interrupted scoring attempts remain linked; invalid source graphs are blocked
rather than presented as retryable work. The browser requests one consistent, bounded debt view.
Views above 500 matching runs fail closed and ask for narrower status, market, or retryability
filters instead of silently truncating or paging across mutable state.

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
