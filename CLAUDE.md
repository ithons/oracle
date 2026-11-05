# CLAUDE.md

Oracle forecasts Kalshi markets with Gemini forecasters (three by default) that never see the price, then runs
approved paper campaigns that trade four isolated portfolios from each forecast against live order
books: the blind aggregate, the price-aware aggregate, a 1/3 blind + 2/3 market log-odds blend, and
a no-LLM favorite baseline. An opt-in fifth portfolio, `mentions_maker`
(`--strategy mentions_maker`), rests paper NO bids on Kalshi mention markets on its own
60-second loop and never reads a forecast.
Python 3.12 (uv), SQLite, FastAPI loopback API, React/Vite cockpit in `web/`.

Current state, running services, the profit mandate and next steps are in `docs/HANDOFF.md`; read
it first. Strategy research and verdicts are in `docs/research/README.md`.

## Commands

```bash
uv sync --all-groups --python 3.12
uv run pytest                                   # full suite, ~1 min
uv run pytest tests/test_campaign_supervisor.py -k displaced   # single test
uv run ruff format . && uv run ruff check && uv run mypy src tests
cd web && npm test && npm run typecheck && npm run build        # build: supervisor serves web/dist
cd web && npx playwright test --project=chromium --project=webkit
ORACLE_LIVE_KALSHI=1 uv run pytest tests/test_kalshi_live_contract.py   # opt-in live API contract

uv run oracle init-db            # creates or migrates the DB; the supervisor refuses a stale one
uv run oracle doctor             # FAILs without ADC; never spends money
uv run oracle campaign scan --dry-run          # live universe funnel, no DB, no providers
uv run oracle campaign report [flags]          # prints mandate, cost, ceiling, approval token
uv run oracle campaign start --approve TOKEN [same flags]
uv run oracle supervisor --no-open             # cockpit on 127.0.0.1:8765, runs the campaign
uv run oracle campaign report-pnl | end
```

## Architecture as constraints

- **Blind boundary.** Blind phases get a compiled `ForecastQuestion`, never prices. Every tool
  payload, cached source, prompt and model output passes `market/quarantine.assert_price_blind`.
  Price fields become visible only after the blind aggregate is locked.
- **Provider journal.** Every Gemini or Firecrawl call reserves an immutable start row before
  credentials are touched, then writes a terminal receipt that must correlate with exactly one
  LLM or tool trace. Custody audits fail on a receipt without its trace.
- **Campaign pipeline** (`services/campaign_*`): scan -> job reservation -> dispatch through the
  operation queue -> reconcile -> usage finalization -> signals -> decide (allocation, risk) ->
  paper fill -> valuation -> settlement. Scan/dispatch/trade need an active unhalted mandate;
  reconcile, valuation and settlement run every tick regardless. The operation queue runs only
  forecasts; a queued legacy kind fails closed as `UnsupportedOperationKind`.
- **Units.** Money is integer microdollars, prices are 1e-4 USD units, quantities are 1e-2
  contracts. Price x quantity units = microdollars. Never use floats for money.
- **Immutability.** Run graphs, receipts, ledger, order events, valuations, settlements, rate
  cards, mandates and halts are append-only, enforced by SQLite triggers that custody verifies.

## Invariants and the bugs behind them

- Test Kalshi parsing against recorded payloads in `tests/fixtures/kalshi/`, never hand-written
  shapes. The original trading layer passed every test on fabricated fixtures while admitting 0
  live markets and reading orderbook keys Kalshi no longer sends.
- The quarantine must never strip text before matching. A "boilerplate" strip once let
  "Kalshi traders give 62% chance" reach the blind forecasters. Disclaimers are removed only from
  a market's own rules via `market/compiler.strip_rules_boilerplate`. It matches the raw text and
  an NFKC-folded copy (format characters dropped, spaced single letters joined); a hit in either
  is a leak, so folding only adds catches (fullwidth digits, "K a l s h i", "62 pct", "62/100",
  ".62").
- The Gemini call ceiling is `preflight.forecast_gemini_call_ceiling(profile)`: 2 research calls,
  triage plus one re-ask, then per agent 1 call and 1 re-ask per enabled forecast output (blind,
  blind revision, market-aware) plus 1 critique (no re-ask). Full is 2 + 2 + 7 per agent; lean is
  2 + 2 + 2 per agent. A 26-call ceiling once made the re-ask fail the run's last call.
- The forecast profile (agent count, debate, market-aware, triage) comes from `[profile]` in
  `config/agents.toml` or the mandate's `forecast_policy`; it is in the preflight authorization,
  the run manifest, the mandate hash and the approval token. Agents run in file order. A skipped
  stage is carried forward as deterministic copies so every phase still exists downstream; a
  profile without market-aware cannot fund the price-aware strategy.
- Triage is one blind call (`prompts/triage.md`, `forecasting/triage_engine.py`) run before
  research. A reject fails the run with `TriageRejectedError`; the supervisor cancels the job with
  a labeled `last_error`, no retry. A reject is charged only its triage call, frees its daily
  forecast slot, and counts against `max_daily_triage_calls` (default 3x the forecast cap) so
  triage cannot spin. Usage charges every dispatched HTTP request of a call, so the printed
  per-reject bound is triage plus re-ask times `max_retries + 1` requests, and dispatch stops for
  the UTC day (critical `campaign_triage_spend_ceiling` alert) before one more worst-case reject
  could pass the printed daily figure (`per-reject bound x triage cap`). Rule-risk flags scale the market cap by
  `forecast_policy.rule_risk_cap_multiplier_bps` (5% to 1%) and are recorded per job and position.
- Markouts (`services/campaign_markouts.py`) record the mid at -7d, -24h, +1h, +6h, +24h and the
  trade cutoff of every completed campaign run from public candlesticks, 0.5s apart. A failed
  fetch is an append-only `forecast_markout_attempts` row plus a `markout_fetch_failed` alert and
  never stalls the other targets; after 5 failures the horizon is abandoned (critical
  `markout_abandoned`). The reveal mid uses `candles.candle_mid` like every horizon, so a reveal
  that is one-sided or wider than 10c is excluded from drift and counted, and zero disagreement
  is compared in integer price units. `report-pnl` prints the drift toward the blind forecast with
  95% Student t intervals, or "insufficient data (n=K)" below 10 runs, and only for campaigns
  with an LLM strategy. That drift is the go/kill signal.
- Settlement books only `finalized` results, paid from `settlement_value_dollars`.
- Drawdown halts are per strategy portfolio. A global latch once froze both strategies forever.
- Usage finalization never raises on overrun; it records, alerts, and closes the reservation.
  Raising wedged the supervisor on every later tick.
- A mandate pins a fingerprint of all `src/oracle/**/*.py`, config, prompts and roster. Any code
  edit, reformat or `git pull` during a running campaign blocks all dispatch until the campaign
  is ended and a new one approved. Land changes before `campaign start`. Every trading path
  (forecast trades, favorite scan buys, the maker tick) compares the build with
  `mandate.trading_config_pin` (credentials excluded; legacy paid mandates compare like dispatch)
  and on a mismatch buys and posts nothing, cancels every resting maker quote and raises a
  critical `mandate_pin_mismatch`; settlement and valuation keep running.
- Only LLM strategies pay for forecasts (`calls_providers` follows `uses_llm`). A favorite-only or
  maker-only campaign gets a zero provider envelope, needs no ADC, schedules and dispatches no
  forecast; a favorite-only campaign still scans and needs `favorite_markets_per_day`.
- Every Kalshi REST request a process makes draws from one `venue/kalshi/budget`
  (`kalshi.requests_per_second`, default 2) shared by all loops, including pagination; a 429
  pauses every loop for its Retry-After. Recorded-payload tests build clients without a budget.
- Strategy rules (blend weight, favorite band 0.85 to 0.95, entry band 0.30 to 0.95, entry spread
  cap 10c, recent-move threshold 10c) live in `mandate.strategy_rules` and bind the hash and
  approval token. Nested models list new None-default fields in their own
  `HASH_OMITTED_WHEN_NONE`; `hash_model` drops them at every depth. The favorite baseline claims no edge and passes allocation
  and risk only through the explicit `rule_based` path; never fake an edge for it. It also buys
  its own scan candidates (`services/favorite_scan.py`, up to `favorite_markets_per_day`, one per
  event) at zero provider cost without using forecast slots; picks live in `favorite_scan_signals`
  because `alpha_signals.run_id` must reference a forecast run. It holds one bet per event
  across both paths: a picked market or event is never scheduled for a forecast, and a forecast
  on a held market or event materializes no baseline signal. Fields added to
  a stored hashed model must be listed in `HASH_OMITTED_WHEN_NONE` or legacy rows stop loading.
- The entry band is enforced twice: at decision (`_banded_ladder`, `_intent_limit`) and again at
  paper fill (`PaperBroker.execute(entry_band=...)`). The intent limit only caps the top; without the
  fill-time check a book that fell between decision and dispatch fills under the floor. The
  favorite baseline's fills use its narrower favorite band in place of the entry band.
- The spread cap is enforced the same way for every taker strategy, including the baseline: a
  one-sided book or a YES spread over `max_entry_spread_units` rejects as `spread_too_wide` at
  decision and fills nothing at paper fill (`EntryBand.max_spread_units`). The universe applies it
  too. The mentions maker strategy is exempt.
- LLM buys that fade a 1, 3 or 6 hour move of at least `recent_move_threshold_units` that began
  after the forecast's reveal reject as `against_recent_move`; every check is recorded in
  `decision_recent_moves`. The favorite baseline is never checked.
- Universe rank for a mandate with `forecast_policy` is expected PnL per forecast dollar
  (`trading/selection.py`); `exploration_share_bps` of each scan's slots are drawn uniformly with a
  seed from the mandate and scan and recorded in `forecast_job_selections`.
  New selectors exclude the Sports category from the LLM path (`SelectorRules.current()`): in
  the first race most sports runs failed the research gate. The favorite baseline still sees sports.
- Mentions maker (`services/mentions_maker.py`, `oms/`, `execution/paper_maker.py`): a mention
  event's start comes only from its `/milestones` start date; `occurrence_datetime` and
  `close_time` are a backstop weeks after the speech, so an event without a milestone is never
  quoted. Paper maker fills are an upper bound: only prints strictly through the quote, after
  post time plus one poll, before the pre-event cutoff. `maker_rules` binds the mandate hash and
  token, and is in `HASH_OMITTED_WHEN_NONE`. The OMS self-trade guard also runs in the taker path.
- Equity marks append only on a new peak, a fallback-count change, or after 15 minutes of
  drift; risk always uses the true running peak, so a quiet portfolio's latest mark can be old.
  Every cockpit surface shows the live drawdown; the trading system page dates the stored mark.
- Migrations: append a new numbered `Migration` in `persistence/migrations.py` and never edit an
  applied one. History validation rejects gaps below the newest applied version; 29 holds the
  forecast validation tables. Migrations run in one explicit transaction. Add new tables rather
  than ALTER columns (29 forecast validation, 30 paper maker tape and quotes, 31 favorite scan
  signals, 32 markout attempts): custody compares each table's DDL with a fresh build, and SQLite appends
  altered columns where a fresh build does not.
- The authorized model is `gemini-3.8-flash`; `gemini-3.6-flash` stays only as historical rows.
  A served `modelVersion` other than the authorized model fails the call.

## Footguns

- `.venv` must be Python 3.12. An interrupted `uv sync` once left an empty 3.14 venv.
- The supervisor needs the machine awake. A sleeping laptop pauses ticks (restart recovery is
  safe) but misses valuations and trading windows. Long campaigns belong on an always-on host.
- `data/` is gitignored and holds the DB, blobs and caches. `data/archive/` keeps retired DBs.
- `AGENTS.md` is gitignored local Codex metadata; this file is the tracked guidance.
- SQLAlchemy 2.1 and mypy 2.4 are held back in uv.lock only, not pyproject (Row typing and `.tuples()` breakage);
  `@axe-core/playwright` is held at 4.12 (nav link names fail WCAG 2.5.3 on 4.14).
- Firefox Playwright cannot start inside the Claude sandbox; run e2e on chromium and webkit there.
- The supervisor refuses a `web/dist` whose `.oracle-build.json` stamp does not match the current
  `web/src` plus `package-lock.json` (`runtime_assets.frontend_source_hash`, mirrored in
  `web/scripts/stamp-build.mjs`); run `cd web && npm run build` after any client edit. A stale
  dist once served a cockpit older than its client. Wheels have no `web/src` and rely on the
  asset manifest.
- No em dashes in code or text.
