# Oracle Architecture

Oracle is a local-first paper-trading system for Kalshi markets whose main signal is a price-blind
LLM forecast. Its central invariant is that blind forecasting stages receive a compiled `ForecastQuestion`, never price-bearing market
data. Market prices, orderbooks, volume, liquidity, and trade history become available only after
the blind aggregate is locked.

## System Shape

- `venue/kalshi` is the Kalshi boundary: the public REST client and its parsers, market schemas,
  exact orderbook and URL parsing, liveness and exchange-status checks, fee policy and rounding,
  request signing, and the signed demo trading client (not used by paper campaigns).
- `market` compiles price-blind questions, enforces quarantine, and builds the live market reveal.
- `research` plans evidence needs, gathers Firecrawl documents, verifies excerpts, and records
  source coverage and quality. Firecrawl is the only external research provider; Kalshi supplies
  exact market metadata through the market boundary.
- `forecasting` triages each question with one blind call, then runs the profile's agents (the
  first N of the roster, three by default) through blind forecast and, unless the lean profile
  skips them, critique, blind revision and market-aware revision, using Vertex Gemini 3.8 Flash
  with high thinking. Skipped stages carry the previous phase forward deterministically.
- `aggregation` pools locked forecasts on log odds with trimming, roster priors, source-overlap
  penalties, and disagreement widening.
- `recommendation` records a per-run quote check against a newly fetched executable quote. Trading
  does not read it; campaign signals are materialized separately.
- `persistence` stores immutable run graphs, provider traces, content-addressed artifacts, durable
  operations, provider-attempt starts and receipts, campaign mandates, the ledger, orders, fills,
  valuations, and settlements in SQLite.
- `services` owns the forecast, preflight, readiness, execution-lease, and campaign boundaries.
- `reporting` holds the event-clustered bootstrap for ROI intervals and the normal interval of a
  mean used for markout drift.
- `api` exposes a loopback-only trading, inspection, and custody surface with Host, origin, CSRF,
  and content-security enforcement.
- `trading` holds the exact paper-trading primitives: contract versions, universe eligibility,
  ladder allocation, risk limits, the paper broker, double-entry accounting, and valuation. Integer
  money, price and quantity units live in `core/units`.
- `services/campaign_*` run approved mandates: the supervisor scans, dispatches budgeted forecast
  jobs, materializes signals, decides, fills on paper, values, settles, finalizes provider usage,
  and reports PnL.
- `web` is the operating cockpit for campaign status, markets, portfolios, performance, forecast
  runs, provider accounting, custody, and system readiness.

## Runtime Boundaries

Oracle resolves one canonical workspace at process start. Relative SQLite, blob, cache,
and lease paths remain inside that workspace. Explicit absolute state paths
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
valuation, settlement, and usage finalization run every tick regardless, so open positions settle
after a campaign ends. Settlement fetches each market's finalized result itself.

The universe scan pages a light event index from the live API, expands only events that pass the
rules within a budget, and enriches each market with its event and series metadata. Contract hashes
are built from that enriched payload at scan and again at paper dispatch, so a changed contract is
rejected. Paper fills walk the live order book with exact series fee policy, are capped by the
decision-time reservation, and skip any level outside the mandate's entry price band, so a book
that moves after the decision cannot fill below the floor or above the ceiling. A one-sided book or
a YES spread over the mandate's cap fills nothing. Ranking is expected PnL per forecast dollar
from scan-time quotes and top-of-book depth, with a seeded exploration share drawn uniformly. Every
completed forecast gets append-only markouts from public candlesticks, and LLM buys that fade a
large recent move the forecast never saw are refused. Positions are marked to executable bids, peak equity is an append-only
high-water mark, and settlement books only `finalized` results from `settlement_value_dollars`.
Provider cost is priced from the mandate's persisted rate cards, reported gross and net of credit,
and split evenly across strategies.

## Durable Operation Boundary

Campaign forecasts enter one persisted operation queue. Each operation records a canonical request
hash, hash-chained append-only status and stage events, cancellation, lineage, and a compact result
receipt. One file lease prevents concurrent workers. Startup marks abandoned work interrupted
instead of pretending it completed. Queued work of a kind the worker has no handler for fails
closed instead of running.

Forecast requests bind the exact market contract, prompt and tool configuration, agent roster,
model, retry count, Gemini call and HTTP attempt ceilings, Firecrawl request and credit ceilings,
authorization fingerprint, and full preflight hash. Execution rechecks these facts before the
first paid call. Gemini ceilings do not claim a token or dollar limit. Exact idempotent
resubmissions return the original operation even if readiness later changes; new work remains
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
