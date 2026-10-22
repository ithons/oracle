# Oracle

Oracle is a local-first research system for forecasting Kalshi markets without quietly copying
the market. Six Gemini forecasters answer a price-blind question, critique and revise their
beliefs, and lock a blind aggregate before Oracle reveals a fresh executable quote. The final
recommendation then applies fee, freshness, quantity, uncertainty, and edge gates.

Oracle also runs approved paper campaigns: a persistent supervisor scans live Kalshi markets,
dispatches forecasts within a daily budget, sizes simulated orders against the live order book,
marks positions to executable bids, and settles them from finalized exchange results. Two
isolated portfolios compare the blind aggregate with the price-aware aggregate. Oracle places no
demo or production orders in a paper campaign. No persisted result currently establishes that
Oracle beats the market.

## Setup

Provision the repository environment (Python 3.12) and initialize the schema explicitly:

```bash
uv sync --all-groups
uv run oracle init-db
```

Live work uses Vertex AI with Gemini 3.8 Flash (`gemini-3.8-flash`, global endpoint) at `high`
thinking. It uses Firecrawl for web research. Gemini 3.6 Flash retires on Vertex on 2026-11-19;
provider journal rows recorded under it stay readable, but new paid work must use 3.8.

Before the first paid pilot on 3.8, run one journaled smoke forecast call once ADC is configured
and confirm the receipt's served `modelVersion` is exactly `gemini-3.8-flash` and its
`usageMetadata` reconciles. The client rejects any other served model as an invalid response.

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
export FIRECRAWL_API_KEY=your-firecrawl-api-key
uv run oracle doctor
```

`doctor` fails when the ADC file is missing, checks custody health and any active mandate's
configuration pin, and never retrieves a token or spends Firecrawl credits.
Keep all credentials outside the repository.

## Paper Campaigns

```bash
uv run oracle campaign scan --dry-run          # live universe funnel; no database, no providers
uv run oracle campaign report                  # mandate, expected cost, hard ceiling, approval token
uv run oracle campaign start --approve <token> # the exact command the report prints
uv run oracle supervisor                       # persistent supervisor and browser cockpit
uv run oracle campaign report-pnl              # per-strategy PnL with fees and gross/net provider cost
uv run oracle campaign end                     # stop new work; open positions keep settling
```

`report` defaults to 10 forecasts per day for 14 days with $1,000 per strategy. Flags set the
size, bankroll, research-quality floor (`--min-research-quality pass|degraded`), close window, and
category or series filters; the approval token binds every flag, the configuration pin and the
latest mandate, so it starts one campaign only. The
pin covers code, configuration, prompts, roster, project, and principal, so any code or config
change during a campaign blocks dispatch until the campaign is ended and a new one is approved.
Signals trade only when the run's research quality meets the mandate floor. Settlement and
valuation keep running after a campaign ends, halts, or expires until every position settles.
The universe scan is checked by an opt-in live contract test:
`ORACLE_LIVE_KALSHI=1 uv run pytest tests/test_kalshi_live_contract.py`.

## Browser Workbench

`oracle supervisor` (alias `oracle gui`) starts the primary interface:

The launcher validates and serves the precompiled React client, binds a single durable worker to
`127.0.0.1`, and opens the browser. Use `--no-open` when needed. The server refuses a missing or
stale database instead of creating or migrating state implicitly.

Use an explicit workspace to make configuration and state independent of the launch directory:

```bash
uv run oracle init-db --workspace /path/to/oracle-workspace
uv run oracle doctor --workspace /path/to/oracle-workspace
uv run oracle supervisor --workspace /path/to/oracle-workspace
```

Relative database, blob, cache, experiment, and replay paths are bound to the canonical workspace.
The System page shows every effective state path and whether each configuration source came from
the workspace, packaged defaults, or an explicit absolute path. Only `init-db` creates a missing
explicit workspace.

Installed wheels include the default configuration, prompts, replay catalog, and verified compiled
frontend assets. `oracle supervisor` never installs Node packages or builds code at runtime. In a source
checkout, run `cd web && npm ci && npm run build` after cloning or changing the client.
Packaged replay examples remain available under `examples:*`; the workbench also discovers local
datasets in `<workspace>/data/replays` as `replays:*` and local experiment configs in
`<workspace>/config/experiments`. A local experiment cannot shadow a packaged catalog ID.

The workbench provides:

- a forecast desk with a hash-bound market contract, exact Gemini request counts, Firecrawl
  request and credit ceilings, and explicit fresh confirmation;
- a lifecycle interface organized around Forecasts, Activity, Outcomes, Lab, and System, with a
  compact bottom navigator on narrow or magnified screens;
- a filterable durable operation view with progress, cancellation, sanitized failures, and restart
  recovery;
- a provenance ledger that preserves blind, revealed, research, model, and configuration inputs;
- an outcome register backed only by immutable Kalshi observations and content-addressed payloads;
- an evaluation-debt queue that separates missing accepted truth, legitimate exclusions, retryable
  scoring gaps, and blocked provenance;
- deterministic replay with exact dataset fingerprints and zero Gemini, Firecrawl, or network use;
- request-bounded experiments that refuse stale configs, substituted tickers, or changed
  authorization;
- evaluation cohorts separated by manifest, configuration, observed model, research quality, mode,
  and domain, with honest exclusions and paired market comparisons;
- a provider journal that distinguishes exact, estimated, and unresolved usage, plus possible or
  confirmed usage-ceiling overruns; and
- a custody audit with verified local backups of SQLite state and referenced blobs. Browser restore
  is deliberately unavailable.

Only a confirmed live forecast or experiment can spend provider resources. Forecast preflight
computes Gemini generation calls and maximum HTTP attempts from the current roster and retry
configuration. A standard forecast can use up to four Firecrawl searches and six selected-page
scrapes, with a hard 14-credit pre-cache ceiling. PDF parsing is disabled and binary or PDF
content is refused so one scrape cannot expand into per-page charges. The Gemini call ceiling is
2 + 7 per agent: four calls per agent plus one re-ask for each of its three forecast outputs. Experiment
preflight computes a separate exact campaign envelope before confirmation. Gemini ceilings bound
calls and attempts, not input/output tokens or dollar spend.

Every paid dispatch first reserves an immutable provider-attempt start. A terminal receipt records
the request range, Gemini token evidence or Firecrawl credit evidence, served model metadata, and
sanitized failure status. Startup closes abandoned reservations as crashed with an explicitly open
usage range. Successful Gemini responses are accepted only when Vertex reports the authorized
`gemini-3.8-flash` model. The provider workbench shows requested and served models separately.
Reusing an idempotency key returns the prior reservation and cannot dispatch twice.

Deterministic replay validates temporal provenance and rejects resolution leakage, but it does not
recreate historical Gemini calls or web research. Synthetic examples must not be used as evidence
of calibration quality.

## Integrity and Storage

Price-bearing tools and payloads are forbidden during blind phases. Oracle checks declared tool
capabilities, nested keys, semantic price language, cached sources, assembled context, and model
output. Evidence citations must resolve through the persisted run graph.

Terminal run graphs, accepted outcomes, outcome observations, and v2 evaluations are immutable.
Raw provider payloads and generated SQLite state live under the ignored `data/` tree. The loopback
API enforces Host, origin, CSRF, and content-security boundaries.

System custody checks SQLite integrity, schema and trigger definitions, immutable hash chains,
artifact closure, physical blob layout, and provider receipts together. It also reconciles each
receipt with exactly one compatible LLM or tool trace, including terminal status and observed usage.
Backup publication uses an online SQLite snapshot and an independent archive validation pass. Keep
a separate copy of the resulting `data/backups/*.oracle-backup` files if the workspace itself is at
risk.

## Verification

```bash
UV_CACHE_DIR=.uv-cache uv run pytest
UV_CACHE_DIR=.uv-cache uv run ruff check
UV_CACHE_DIR=.uv-cache uv run mypy src tests
cd web && npm test && npm run typecheck && npm run build && npm run e2e
```

## License

MIT
