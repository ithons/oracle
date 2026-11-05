# Oracle

Oracle trades Kalshi markets on paper from price-blind LLM forecasts. One cheap blind triage call
decides whether a market earns a full forecast; then Gemini forecasters (three by default) answer
a compiled question that carries no price, optionally critique and revise their beliefs, and lock
a blind aggregate before Oracle reveals a fresh executable quote.

An approved paper campaign runs under a persistent supervisor: it scans live Kalshi markets,
dispatches forecasts within a daily provider budget, sizes simulated orders against the live order
book, marks positions to executable bids, and settles them from finalized exchange results. Each
forecast feeds four isolated portfolios: the blind aggregate, the price-aware aggregate, a 1/3
blind + 2/3 market log-odds blend, and a favorite baseline that uses no LLM signal. Oracle places
no demo or production orders in a paper campaign. No persisted result currently establishes that
Oracle beats the market.

Current state and next steps: [docs/HANDOFF.md](docs/HANDOFF.md). Strategy results:
[docs/research/README.md](docs/research/README.md).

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
Every trading path checks the same pin: an edited build buys nothing, posts no maker quote and
cancels resting ones, while settlement and valuation keep running. Only LLM strategies pay for
forecasts; a favorite-only or maker-only campaign reserves no provider budget and needs no ADC.
Signals trade only when the run's research quality meets the mandate floor. Settlement and
valuation keep running after a campaign ends, halts, or expires until every position settles.
`report-pnl` prints markout drift with 95% Student t intervals ("insufficient data" below 10
runs) for campaigns with an LLM strategy. All Kalshi requests of one process share
`kalshi.requests_per_second` (default 2), and a 429 pauses every loop.
The universe scan is checked by an opt-in live contract test:
`ORACLE_LIVE_KALSHI=1 uv run pytest tests/test_kalshi_live_contract.py`.

## Browser Cockpit

`oracle supervisor` starts the cockpit: it validates and serves the precompiled React client,
binds a single durable worker to `127.0.0.1`, and opens the browser. Use `--no-open` when needed.
The server refuses a missing or stale database instead of creating or migrating state implicitly.

Use an explicit workspace to make configuration and state independent of the launch directory:

```bash
uv run oracle init-db --workspace /path/to/oracle-workspace
uv run oracle doctor --workspace /path/to/oracle-workspace
uv run oracle supervisor --workspace /path/to/oracle-workspace
```

Relative database, blob, and cache paths are bound to the canonical workspace. The System page
shows every effective state path and whether each configuration source came from the workspace,
packaged defaults, or an explicit absolute path. Only `init-db` creates a missing explicit
workspace.

Installed wheels include the default configuration, prompts, and verified compiled frontend
assets. `oracle supervisor` never installs Node packages or builds code at runtime. In a source
checkout, run `cd web && npm ci && npm run build` after cloning or changing the client.
`npm run build` stamps `web/dist/.oracle-build.json` with a hash of the client sources, and the
supervisor will not start on a build older than its sources.

The cockpit provides:

- campaign status, per-strategy equity, PnL with fees and provider cost, and the emergency stop;
- the universe funnel, open positions, orders, and fills for each strategy portfolio;
- forecast runs with blind and revealed beliefs, research sources, and cost;
- a provider journal that distinguishes exact, estimated, and unresolved usage, plus possible or
  confirmed usage-ceiling overruns; and
- a custody audit with verified local backups of SQLite state and referenced blobs. Browser restore
  is deliberately unavailable.

Only a campaign forecast can spend provider resources. Forecast preflight computes Gemini
generation calls and maximum HTTP attempts from the current roster and retry configuration. A
forecast can use up to four Firecrawl searches and six selected-page scrapes, with a hard 14-credit
pre-cache ceiling. PDF parsing is disabled and binary or PDF content is refused so one scrape
cannot expand into per-page charges. The Gemini call ceiling follows the forecast profile: 2 research calls, triage
and one re-ask, then per agent one call and one re-ask per forecast output plus the critique, or
2 + 2 + 7 per agent for the full profile and 2 + 2 + 2 per agent for the lean one. Gemini ceilings bound calls and
attempts, not input/output tokens or dollar spend; the campaign's daily and total budget
reservations bound spend.

Every paid dispatch first reserves an immutable provider-attempt start. A terminal receipt records
the request range, Gemini token evidence or Firecrawl credit evidence, served model metadata, and
sanitized failure status. Startup closes abandoned reservations as crashed with an explicitly open
usage range. Successful Gemini responses are accepted only when Vertex reports the authorized
`gemini-3.8-flash` model. The provider workbench shows requested and served models separately.
Reusing an idempotency key returns the prior reservation and cannot dispatch twice.

## Integrity and Storage

Price-bearing tools and payloads are forbidden during blind phases. Oracle checks declared tool
capabilities, nested keys, semantic price language, cached sources, assembled context, and model
output. Evidence citations must resolve through the persisted run graph.

Terminal run graphs, provider receipts, the ledger, order events, valuations, and settlements are
immutable. Raw provider payloads and generated SQLite state live under the ignored `data/` tree. The loopback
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
UV_CACHE_DIR=.uv-cache uv run ruff format --check .
cd web && npm test && npm run typecheck && npm run build
cd web && npx playwright test --project=chromium --project=webkit
```

## License

MIT
