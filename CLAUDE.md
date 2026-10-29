# CLAUDE.md

Oracle forecasts Kalshi markets with six Gemini forecasters that never see the price, then runs
approved paper campaigns that trade four isolated portfolios from each forecast against live order
books: the blind aggregate, the price-aware aggregate, a 1/3 blind + 2/3 market log-odds blend, and
a no-LLM favorite baseline.
Python 3.12 (uv), SQLite, FastAPI loopback API, React/Vite cockpit in `web/`.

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
  a market's own rules via `market/compiler.strip_rules_boilerplate`.
- The Gemini call ceiling is `preflight.forecast_gemini_call_ceiling` (2 + 7 per agent): each
  forecast output may be re-asked once. A 26-call ceiling made the re-ask fail the run's last call.
- Settlement books only `finalized` results, paid from `settlement_value_dollars`.
- Drawdown halts are per strategy portfolio. A global latch once froze both strategies forever.
- Usage finalization never raises on overrun; it records, alerts, and closes the reservation.
  Raising wedged the supervisor on every later tick.
- A mandate pins a fingerprint of all `src/oracle/**/*.py`, config, prompts and roster. Any code
  edit, reformat or `git pull` during a running campaign blocks all dispatch until the campaign
  is ended and a new one approved. Land changes before `campaign start`.
- Strategy rules (blend weight, favorite band, entry band) live in `mandate.strategy_rules` and
  bind the hash and approval token. The favorite baseline claims no edge and passes allocation
  and risk only through the explicit `rule_based` path; never fake an edge for it. Fields added to
  a stored hashed model must be listed in `HASH_OMITTED_WHEN_NONE` or legacy rows stop loading.
- The entry band is enforced twice: at decision (`_banded_ladder`, `_intent_limit`) and again at
  paper fill (`PaperBroker.execute(entry_band=...)`). The intent limit only caps the top; without the
  fill-time check a book that fell between decision and dispatch fills under the floor. The
  favorite baseline's fills use its narrower favorite band in place of the entry band.
- Migrations: append a new numbered `Migration` in `persistence/migrations.py` and never edit an
  applied one. History validation rejects gaps. Migrations run in one explicit transaction.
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
- No em dashes in code or text.
