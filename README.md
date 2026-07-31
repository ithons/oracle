# Oracle

Oracle is a local-first research system for forecasting Kalshi markets without quietly copying
the market. Six Gemini forecasters answer a price-blind question, critique and revise their
beliefs, and lock a blind aggregate before Oracle reveals a fresh executable quote. The final
recommendation then applies fee, freshness, quantity, uncertainty, and edge gates.

Oracle does not place orders or observe fills. Policy results are counterfactual one-contract
quote returns, not portfolio ROI. No persisted result currently establishes that Oracle beats
the market.

## Setup

Provision the repository environment and initialize schema 13 explicitly:

```bash
uv sync --all-groups
uv run oracle init-db
```

Live work uses Vertex AI with Gemini 3.6 Flash at `high`, the maximum supported thinking level
for this configuration. It uses Firecrawl for web research.

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
export FIRECRAWL_API_KEY=your-firecrawl-api-key
uv run oracle doctor
```

`doctor` checks configuration without retrieving an ADC token or spending Firecrawl credits.
Keep all credentials outside the repository.

## Browser Workbench

Start the primary interface:

```bash
uv run oracle gui
```

The launcher builds the React client, binds a single durable worker to `127.0.0.1`, and opens the
browser. Use `--no-open` when needed. The server refuses a missing or stale database instead of
creating or migrating state implicitly.

Use an explicit workspace to make configuration and state independent of the launch directory:

```bash
uv run oracle init-db --workspace /path/to/oracle-workspace
uv run oracle doctor --workspace /path/to/oracle-workspace
uv run oracle gui --workspace /path/to/oracle-workspace
```

Relative database, blob, cache, experiment, and replay paths are bound to the canonical workspace.
The System page shows every effective state path and whether each configuration source came from
the workspace, packaged defaults, or an explicit absolute path. Only `init-db` creates a missing
explicit workspace.

Installed wheels include the default configuration, prompts, replay catalog, and
frontend sources. `oracle gui` copies the frontend into a fingerprinted directory under the user
cache before running `npm ci` and building it, so the installed package remains read-only.
Packaged replay examples remain available under `examples:*`; the workbench also discovers local
datasets in `<workspace>/data/replays` as `replays:*` and local experiment configs in
`<workspace>/config/experiments`. A local experiment cannot shadow a packaged catalog ID.

The workbench provides:

- a forecast desk with a hash-bound market contract, exact Gemini request counts, Firecrawl
  request and credit ceilings, and explicit fresh confirmation;
- a durable operation view with progress, cancellation, sanitized failures, and restart recovery;
- a provenance ledger that preserves blind, revealed, research, model, and configuration inputs;
- an outcome register backed only by immutable Kalshi observations and content-addressed payloads;
- deterministic replay with exact dataset fingerprints and zero Gemini, Firecrawl, or network use;
- request-bounded experiments that refuse stale configs, substituted tickers, or changed
  authorization;
- evaluation cohorts separated by manifest, configuration, observed model, research quality, mode,
  and domain, with honest exclusions and paired market comparisons.

Only a confirmed live forecast or experiment can spend provider resources. Forecast preflight
computes Gemini generation calls and maximum HTTP attempts from the current roster and retry
configuration. A standard forecast can use up to four Firecrawl searches and six selected-page
scrapes, with a hard 14-credit pre-cache ceiling. PDF parsing is disabled and the basic proxy is
required so one scrape cannot expand into per-page or enhanced-proxy charges. Experiment
preflight computes a separate exact campaign envelope before confirmation. Gemini ceilings bound
calls and attempts, not input/output tokens or dollar spend.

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

## Verification

```bash
UV_CACHE_DIR=.uv-cache uv run pytest
UV_CACHE_DIR=.uv-cache uv run ruff check
UV_CACHE_DIR=.uv-cache uv run mypy src tests
cd web && npm test && npm run typecheck && npm run build && npm run e2e
```

## License

MIT
