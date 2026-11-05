> **Status, 2026-11-05.** Approved plan, partly executed. PRs A1, A2 and A3 are merged; the B, C and
> D series have not started. Research since then killed the arbitrage, Polymarket and fair-value
> plugins, so reassess scope before building (see `docs/research/README.md`). Section 1, the
> file-by-file inventory, and the generated cut tables did not survive; they described the pre-cut
> tree. Line numbers and file paths below predate A1 to A3.

# Oracle Platform: Rewrite Design

Status: proposal, read-only survey of `main` at `3a70194` (schema 28) on 2026-10-29. Nothing was modified, committed or paid for.

Mandate: pure PnL maximization on Kalshi. LLM forecasting is one signal source among many: rule-based, quant-model, external-data fair value, cross-venue and arbitrage strategies. Guardrails carried from the owner: no real-money order without the owner's explicit go per step, risk limits always on, nothing illegal or against Kalshi rules (no wash trading, spoofing, manipulation or non-public information).

The test for every module: **does it help make or protect money?** Research machinery that only measures (replay labs, edge audits, evaluation debt, cohorts, promotion certificates, outcome registers, operation hash chains, run-graph freezing, receipt-to-trace correlation) is cut. Machinery that protects money stays even though it looks like research overhead: the blind price quarantine (it is what makes the LLM signal independent of the price it trades against), the provider spend ceiling, the double-entry ledger, exact fees and units, idempotent order submission, crash recovery, custody and backups, and risk.

## 0. What the survey found

Facts that decide the shape, all verified in code:

- **The trading core is good and small.** `trading/` (3,431 lines) plus `services/campaign_*` (3,610) hold exact fee math (`trading/fees.py`, 6dp trade fee, whole-quantum rebates, maker multipliers already modeled), integer units (`trading/types.py`), a hash-chained double-entry ledger with SQLite balance triggers, an IOC book-crossing paper broker, a demo broker with `client_order_id` plus `SUBMISSION_UNKNOWN` plus reconcile-by-client-id, settlement from finalized `settlement_value_dollars`, executable-bid valuation with append-only high-water marks, and per-portfolio drawdown halts.
- **Research machinery dominates the line count.** `persistence/repositories.py` is about 98% research (operations queue ~970 lines, run graph ~810, outcomes ~670, evaluations and cohorts ~1,150, projection hash chains ~640). `custody.py` spends ~235 lines auditing research tables and ~460 on provider audit, much of it trace correlation. 35 of 83 test files (19,206 lines) are research-only.
- **The platform shape is the bottleneck, not the math.**
  - `StrategyId` is a closed `StrEnum`. Every strategy consumes one paid forecast job (`forecast_jobs` -> operations queue -> `OracleWorkflow`). A quant strategy cannot exist without a Gemini run.
  - The supervisor runs one active mandate. Orders are buy-only and held to settlement: no sell, exit, resting limit, amend or cancel path in paper. There is no websocket, trade tape, external feed or multi-leg concept.
  - The mandate pins a fingerprint of all `src/oracle/**/*.py`, so any code change blocks dispatch. That is incompatible with iterating strategies weekly.
- **`recommendation/engine.py` (723) runs in every workflow but trading never reads it.** `signal_materialization.py` borrows only its config thresholds. **`evaluation/outcome_sync.py` is not needed for settlement**: `CampaignSettlementService.poll` fetches the market itself. Outcome sync also occupies the single operation slot that forecasts need.
- **`evaluation/trading_promotion.py` has no producer.** Only tests import it.
- **The parallel worktree** (`.claude/worktrees/agent-a69a94c4e26a61665`, 25 files, +1,163/-156) adds `MARKET_BLEND`, `FAVORITE_BASELINE`, `StrategyRules` (blend weight, favorite band, entry-price guard 1,000 to 9,900 units) and `uses_llm`. It touches `trading/schemas.py`, `signals.py`, `signal_materialization.py`, `campaign_decisions.py`, `campaign_mandates.py`, `campaign_supervisor.py`, `universe.py`, `risk.py`, `allocation.py`, the CLI and the Performance page. The rewrite must land after it and port it, not race it.
- **The open VM campaign is not in the local DB.** The local `data/oracle.sqlite3` (schema 28) holds only two expired one-day shakedown mandates: `paper-campaign-20261022T211725Z` and `...212224Z`, both expired 2026-10-23. The open campaign's data lives only on the VM. The VM must stay on its exact commit, because the mandate pin blocks dispatch on any code change. **Owner question:** which commit the VM runs, and when its mandate expires.

## 0.1 Verdict summary

| Area | KEEP | REBUILD | CUT | Lines KEEP / REBUILD / CUT |
|---|---:|---:|---:|---|
| `src/oracle` (147 files, 54,719 lines) | 73 | 52 | 22 | 10,000 / 35,397 / 9,322 |
| `web/src` (72 files, 22,714 lines) | 22 | 29 | 21 | 1,969 / 11,975 / 8,770 |
| `tests` (83 files, 39,686 lines) | 14 | 47 | 22 | 1,791 / 24,743 / 13,152 |

REBUILD line counts overstate what survives. Four persistence files account for 14,410 REBUILD lines, and most of each is research:

| File | Lines | Expected to survive |
|---|---:|---|
| `repositories.py` | 6,382 | ~300 lines (artifact and config snapshot plus a slim LLM run summary) |
| `custody.py` | 3,715 | ~1,450 (backup, validate, schema/trigger audit, ledger and order chains, receipt and blob checks) |
| `migrations.py` | 2,634 | replaced by a ~700-line v1 schema |
| `models.py` | 1,679 | ~900 |

Projected backend after the rewrite: ~34k lines today's code carried forward, plus ~9k of new platform code (market data, OMS, risk, allocator, execution adapters, feeds, strategies). That is down from 54.7k, with far more capability.

## 2. Target architecture

### 2.1 Package layout

```
src/oracle/
  core/          hashing, time, json types, units (from trading/types.py), probability
  config/        Settings, workspace, assets; [strategies.*] [risk] [allocator] [live] sections
  venue/kalshi/  rest.py (public REST), ws.py (websocket), trading.py (signed portfolio API,
                 demo and prod), auth.py, fees.py, parse.py (market, orderbook, liveness, urls)
  feeds/         base.py + crypto.py, weather.py, macro.py, polymarket.py (read-only)
  marketdata/    book.py (L2 cache), tape.py (trades), status.py, universe.py (scan), recorder.py
  strategies/    base.py (interfaces), registry.py, sizing.py,
                 llm/ (pipeline, research, forecasting, aggregation, tools, quarantine, jobs),
                 rules/ (favorite_baseline, market_blend), quant/, arb/, fv/
  engine/        decide.py: proposals -> sizing -> risk -> intents
  risk/          limits.py, checks.py, scenarios.py (per-event outcome PnL), kill.py
  oms/           intents, order groups, state machine, reconciliation, positions, exits
  execution/     base.py, paper_taker.py, paper_maker.py, kalshi.py, router.py, live_gate.py
  ledger/        accounting (double entry), books (one per strategy), transfers
  allocator/     capital allocation between strategy books
  valuation/     executable-bid marks, equity high-water marks (from campaign_valuation)
  settlement/    finalized-only settlement (from campaign_settlement)
  spend/         provider journal, rate cards, preflight ceilings, budget reservations, usage
  reporting/     PnL attribution, stats (clustered bootstrap, Brier for LLM readouts)
  backtest/      replays recorded books/trades and Kalshi history through strategies + fill models
  runtime/       supervisor (loops), scheduler, startup recovery, readiness, file lease
  store/         v1 schema, models, repositories, custody, blob store, session
  api/  cli/     loopback API (security.py unchanged) and Typer CLI
web/             cockpit
```

Import rules, enforced by a test that walks the AST of each package:

- `strategies/llm/pipeline`, `research`, `forecasting` and `tools` may not import `marketdata`, `venue.kalshi.rest` order-book functions, `oms` or `execution`.
- Only `execution/kalshi.py` may import `venue/kalshi/trading.py`.
- Only `runtime` wires adapters.

### 2.2 Units and money (unchanged)

These constraints carry over unchanged:

- Money is integer microdollars, prices are 1e-4 USD units and quantities are 1e-2 contracts, so price x quantity = microdollars.
- No floats on money paths.
- `FairValue` probabilities are integer basis points. The LLM pipeline keeps floats internally until it emits a `FairValue`.

### 2.3 Market data

```python
class MarketData(Protocol):
    def book(self, ticker: str) -> BookSnapshot | None        # None while resyncing or gapped
    def trades(self, ticker: str, since: datetime) -> Sequence[TradePrint]
    def market(self, ticker: str) -> KalshiMarket              # enriched with event + series
    def event(self, event_ticker: str) -> EventView            # sibling markets, mutual exclusivity
    def exchange_open(self, exchange_index: int) -> bool
    def fee_policy(self, event_ticker: str) -> FeePolicy

@dataclass(frozen=True, slots=True)
class BookSnapshot:
    ticker: str
    yes_bids: tuple[tuple[int, int], ...]   # (price_units, quantity_units), best first
    no_bids: tuple[tuple[int, int], ...]
    sequence: int
    observed_at: datetime
    source: Literal["ws", "rest"]
    def yes_ask_ladder(self) -> tuple[tuple[int, int], ...]   # derived from no_bids
```

- **Book cache.** Built from the Kalshi websocket (`orderbook_snapshot` / `orderbook_delta` with sequence numbers), plus a REST resync on any gap. A gapped book returns `None`, so no strategy can trade a stale book. Books older than `max_book_age` also return `None`.
- **REST fallback.** Covers the subscribed universe while the websocket is down. It reuses today's `get_orderbook_payload` and `parse_exact_orderbook`.
- **Tape.** The websocket `trade` channel, plus REST `/markets/trades` for backfill. The paper maker fill model needs it.
- **Exchange status.** `/exchange/status` and per-shard `exchange_index` (today's `exchange_trading_active`). A paused exchange blocks new orders and does not mark positions to zero.
- **Universe.** Today's bounded event scan (`services/universe.py`, the per-event limit, the KXMVE exclusion) becomes shared market data. Each strategy declares its own filter on top of it. The scan no longer reserves provider budget; that moves to the LLM strategy.
- **External feeds.** Each feed implements this protocol:
  ```python
  class ExternalFeed(Protocol):
      id: ClassVar[str]
      async def poll(self, now: datetime) -> Sequence[FeedObservation]   # raw payload -> blob store
      def latest(self, key: str) -> FeedObservation | None
  ```
  Feeds are read-only and unauthenticated, or use a key from env. Each observation stores its raw payload hash, so a fair value can be traced to the bytes it used.
- **Recorder.** Appends every book delta, trade and feed observation to daily compressed JSONL under `data/recordings/`. This is the backtest input and the source of recorded test fixtures.
- **Fixture rule (repo invariant).** Every new market-data surface is untrusted until a recorded payload exists in `tests/fixtures/`: websocket snapshot and delta, trades, candlesticks, portfolio orders and fills, the positions API, and each external feed. Today there is no trades or websocket fixture. Capture them with the opt-in `ORACLE_LIVE_KALSHI=1` contract test before the parser ships.

### 2.4 Strategy plugin interface

```python
@dataclass(frozen=True, slots=True)
class FairValue:
    ticker: str
    probability_bps: int              # P(YES settles 1)
    lower_bps: int                    # credible interval; sizing trades the conservative side
    upper_bps: int
    as_of: datetime
    valid_until: datetime             # stale fair values never trade
    price_independent: bool           # True only if no Kalshi price reached the model
    evidence: str                     # run id, feed observation hash, or model version

@dataclass(frozen=True, slots=True)
class Leg:
    ticker: str
    side: OutcomeSide                 # YES | NO
    action: Action                    # BUY | SELL
    quantity_units: int
    limit_price_units: int

@dataclass(frozen=True, slots=True)
class OrderProposal:
    legs: tuple[Leg, ...]             # 1 for single orders; >1 is an OrderGroup
    time_in_force: TimeInForce        # IOC | GTC | GTD
    post_only: bool
    expires_at: datetime | None
    group_policy: GroupPolicy         # INDEPENDENT | COMPLETE_OR_UNWIND
    max_unhedged_loss_microdollars: int   # risk budget while a group is incomplete
    rationale: str

@dataclass(frozen=True, slots=True)
class StrategyOutput:
    fair_values: tuple[FairValue, ...] = ()       # engine sizes these through sizing.py
    proposals: tuple[OrderProposal, ...] = ()     # direct orders (MM quotes, arb groups)
    cancels: tuple[str, ...] = ()                 # client_order_ids of own resting orders

class Strategy(Protocol):
    id: ClassVar[str]                             # registry key, e.g. "llm_blind", "arb_sum"
    version: ClassVar[str]                        # bump on any logic change; part of the pin
    config_model: ClassVar[type[OracleModel]]     # e.g. StrategyRules from the worktree
    def subscriptions(self, config: OracleModel) -> Subscriptions   # tickers/series/feeds, cadence
    async def evaluate(self, ctx: StrategyContext) -> StrategyOutput

class StrategyContext(Protocol):
    now: datetime
    market: MarketData                            # read-only
    feeds: FeedView
    book: StrategyBookView                        # own positions, open orders, free cash
    spend: SpendHandle | None                     # only strategies that declare paid deps
```

**Two output modes.** A strategy can emit fair values, direct orders, or both.

- Fair values go through the shared sizer (`strategies/sizing.py`, built from `trading/allocation.py` and `risk.take_ladder`). The sizer works through these steps:
  1. Choose a conservative probability: `lower` for YES, `upper` for NO.
  2. Walk the executable ladder with exact taker fees.
  3. Keep only marginal blocks with positive conservative profit.
  4. Apply the entry-price guard from the worktree's `StrategyRules`.
  5. Cap at fractional Kelly from the strategy config.
  6. Emit IOC proposals.
- Direct proposals are for market making, arbitrage and anything else whose edge is not a single-contract fair value.

**Registry.** Strategies register by `id`. `StrategyId` stops being a closed enum and becomes a validated string key, checked against the registry. Existing rows keep their values (`blind_aggregate`, `price_aware_aggregate`, `market_blend`, `favorite_baseline`).

**Version pin.** A strategy's pin is `sha256(id, version, config, source hash of its own package)`. The pin replaces the whole-tree mandate fingerprint:
- Editing `strategies/quant/momentum.py` re-pins only momentum.
- Momentum's book halts until the owner re-approves it, and the other books keep trading.
- Edits to shared money paths (`ledger`, `oms`, `execution`, `risk`, `venue/kalshi/fees.py`) re-pin every live-environment book. They do not re-pin paper books.

**Planned plugins and how each maps:**

| Plugin | Output | Data | Notes |
|---|---|---|---|
| `llm_blind`, `llm_price_aware` | FairValue (`price_independent` true only for blind) | LLM jobs | Port of the current two strategies |
| `market_blend` | FairValue | Locked blind aggregate + book mid | Blend runs after the lock; it never feeds price back to the LLM |
| `favorite_baseline` | Direct IOC | Book | Port of the worktree rule |
| `quant.momentum`, `quant.reversal` | FairValue or direct | Tape, book, candlesticks | Backtest first |
| `mm.quoter` | Direct GTC post_only quotes + cancels | Book, tape, own inventory | Maker fees via `FeePolicy.maker_multiplier`; needs the paper maker model |
| `arb.event_sum` | Direct `COMPLETE_OR_UNWIND` group | Event siblings | Mutually exclusive outcomes priced under 1 after fees |
| `arb.polymarket` | FairValue (`price_independent` false) | Polymarket feed | Read-only on Polymarket; trades only Kalshi |
| `fv.crypto`, `fv.weather`, `fv.macro` | FairValue | External feeds | Interval from model error, not a fixed buffer |
| `llm.niche` | FairValue | LLM jobs with a niche universe filter | Same pipeline, different universe and roster |

### 2.5 LLM strategy and the blind boundary (protects signal value)

- **Pipeline.** `strategies/llm/pipeline.py` is today's `OracleWorkflow` minus `recommend()` and checkpoint provenance. Its blind entry point is `BlindForecaster.forecast(question: ForecastQuestion) -> LockedBlindAggregate`. The input type contains no price field. `MarketCompiler` builds it from `KalshiMarket` after `strip_rules_boilerplate` and runs `assert_price_blind` on the compiled question.
- **Where `assert_price_blind` runs**, which is unchanged in substance from today:
  - on the compiled `ForecastQuestion`;
  - in `tools/executor.py` on every tool payload and cached source;
  - on the assembled prompt context;
  - on every model output in blind phases.
  The quarantine guards the LLM input contract. It does not gate the process: quant strategies read books freely in the same process, and the AST import rule keeps them out of the pipeline's imports.
- **Price-aware revision** runs only after `LockedBlindAggregate` is persisted. It receives a `BookSnapshot` taken after the lock, which is today's reveal ordering.
- **Jobs.** `strategies/llm/jobs.py` replaces the hash-chained operations queue with an `llm_jobs` table: one row per scheduled forecast, a dispatch generation, status, run id, a reservation id and a trade cutoff. A small async worker runs them one or two at a time. Requeue-before-paid-work and fail-after-paid-work stay exactly as today (`_requeue_interrupted`, `_fail_interrupted`).
- **Results.** The LLM strategy's `evaluate` never calls Gemini. It reads finished runs and emits fair values: blind, price-aware, or both, via config.
- **Sharing.** One paid run can feed several strategies (`llm_blind`, `llm_price_aware`, `market_blend`). Each strategy's provider cost is attributed by its share of runs consumed, which generalizes today's even split.
- **Research quality floor.** It stays as a sizing input: DEGRADED research gets a wider interval or no trade, per config.

### 2.6 Spend governor (protects money)

The layers are kept from today:

1. **Per run, hard.** `preflight.forecast_gemini_call_ceiling` (2 + 7 per agent) and the Firecrawl 14-credit ceiling.
2. **Per call, hard.** `ProviderExecutionContext.reserve_vertex` / `reserve_firecrawl` write an immutable start row before credentials are touched. `validate_provider_operation_ceiling` refuses the call over the ceiling.
3. **Per budget, hard at scheduling.** `CampaignProviderBudgetRepository.reserve_forecast` against total and daily caps, now keyed by the budget owner (the LLM strategy book) instead of the mandate.
4. **After the run, soft.** `CampaignUsageFinalizer` prices receipts from immutable rate cards. It records overruns with an alert and never raises.
5. **Startup.** Open starts are sealed with crash receipts (`build_crash_recovery_receipt`).

Changes:

- Add a **global monthly spend ceiling** in config, which no strategy config can raise.
- Add a **cost-per-edge readout**: provider dollars per dollar of realized PnL, per LLM strategy, fed to the allocator as a cost.
- Cut receipt-to-trace correlation from custody, along with the run-graph freeze. The served-model check (`modelVersion == gemini-3.8-flash`) stays in `gemini.py`.

### 2.7 Execution adapters

```python
class ExecutionAdapter(Protocol):
    environment: ClassVar[Environment]                  # PAPER | DEMO | LIVE
    async def submit(self, order: VenueOrder) -> SubmitAck        # idempotent on client_order_id
    async def cancel(self, client_order_id: str, ticker: str) -> CancelAck
    async def lookup(self, client_order_id: str, ticker: str) -> OrderLookup
    async def open_orders(self) -> Sequence[VenueOrderState]
    async def fills_since(self, cursor: str | None) -> tuple[Sequence[VenueFill], str]
    async def positions(self) -> Sequence[VenuePosition]
```

| Adapter | Behavior |
|---|---|
| `PaperTaker` | Today's `PaperBroker.execute`: dispatch delay, contract-hash and exchange-status revalidation, cross the live book IOC, trim to the reservation (`fit_order_cost`), exact taker fees. Adds SELL: crossing the bid side to exit. |
| `PaperMaker` | Resting GTC/GTD orders, conservative fill rule (below) |
| `KalshiDemo` | `venue/kalshi/trading.py` on the demo endpoint. Today's `KalshiDemoBroker` plus resting limits, sell, amend, cancel and batch cancel. |
| `KalshiLive` | The same client on the production endpoint. It is constructible only with a `LiveArm` (2.8). |

**PaperMaker fill rule.** It is deliberately pessimistic, so paper maker PnL is a lower bound:

1. At placement, record `queue_ahead`: the displayed quantity at our price and better on our side. Assume we are last in the queue.
2. A fill happens only on a public trade print at a price that crosses ours, or at our price. Each print first reduces `queue_ahead`. Only the remainder fills us, up to the print size.
3. Book changes without a print never fill us. Cancels ahead of us do not advance us, which is conservative.
4. A cancel takes effect after `cancel_latency_seconds` (default 2). Prints inside that window can still fill us, which models adverse selection.
5. The maker fee comes from `FeePolicy.maker_multiplier`. The `quadratic` series charge none.
6. With no trade feed (websocket down), resting paper orders do not fill and are cancelled at the next reconcile.

The rule's inputs need the recorded trades fixture before they can be trusted.

**OMS.** Shared by all adapters.

- **Intent creation.** Intents are persisted before any network call. `client_order_id = "oracle-" + sha256(book, strategy, proposal hash, leg index, generation)[:32]`.
- **State machine:** `CREATED -> SUBMITTED -> ACKNOWLEDGED -> PARTIALLY_FILLED -> FILLED | CANCELLED | REJECTED | EXPIRED`, plus `SUBMISSION_UNKNOWN`.
- **Unknown submissions.** A timeout or transport error records `SUBMISSION_UNKNOWN`. Reconcile then calls `lookup` by `client_order_id` (today's `reconcile_unknown`). An unknown order is never resubmitted, and its worst-case cost stays reserved until it resolves.
- **Order events** are append-only and hash-chained, as today.
- **Fills** come from `fills_since`, deduplicated by venue fill id. The ledger posts per fill.
- **Order groups (multi-leg).** Kalshi has no atomic multi-leg order, so an `OrderGroup` is a first-class OMS object with its own state: `PENDING`, `LEG_WORKING`, `COMPLETE`, `INCOMPLETE_HEDGING`, `UNWINDING`, `BROKEN`.
  - **Submission order.** Legs submit least-liquid first, IOC.
  - **Completion.** Remaining legs then submit IOC within their limit prices. If a later leg fails, `COMPLETE_OR_UNWIND` sends IOC exits on the filled legs. The unwind is bounded by `max_unhedged_loss_microdollars`.
  - **Failure.** If the unwind also fails, the group becomes `BROKEN`: a critical alert, plus a risk hold on the event.
  - **Risk.** It reserves the group's worst case across all event outcomes, not the sum of legs.

### 2.8 Live trading switch (hard, layered, default off)

`KalshiLive` can be built only from a `LiveArm`. `live_gate.arm()` returns one only when **all** of these agree. Each gate is independent and off by default:

1. **Env.** `ORACLE_LIVE_TRADING=armed`, plus the production key id env and a key file at `production_credentials_path`.
2. **Config.** `[live] enabled = true` with `max_order_notional`, `max_daily_notional` and `max_open_exposure`.
3. **Owner approval.** An approval token per book per arming step. It reuses the `campaign report` -> `start --approve TOKEN` pattern. The token binds book, strategy pin, notional caps and an expiry of at most 7 days, and it is single use. This is the owner's per-step go.
4. **Runtime latch.** `trading_runtime_state` is in live mode, not killed and not halted. The live book's strategy pin matches the approval.
5. **Endpoint.** The client accepts only `https://external-api.kalshi.com/trade-api/v2` for live and the demo URL for demo. A test transport is the only exception, which follows the `KalshiDemoBroker` precedent.

Both values are checked at arm time and again before every submit:
- Live balance from `/portfolio/balance` must be at least the book's allocated cash. A mismatch freezes the book.
- `positions()` must reconcile with the ledger. A difference freezes all live books.

### 2.9 Risk

`risk/checks.py` evaluates a proposal in layers. Every layer can reject or reduce.

| Layer | Checks |
|---|---|
| Order | Price inside `[min_entry, max_entry]` (worktree guard); max contracts and notional per order; limit within N ticks of the touch (fat-finger guard); book age under `max_book_age`; exchange shard open; market active and before trade cutoff (`trading/universe.trade_cutoff`) |
| Strategy book | Free cash including reservations; market, event, category and total open exposure (today's `RiskCaps`, ordered); daily realized+marked loss limit; drawdown from peak (today's per-book halt); max open orders; max fallback-marked positions |
| Event (all books) | Scenario PnL: for each event, the worst-case loss across its possible outcomes, summed over every book's positions and resting orders. Mutually exclusive siblings net correctly, so an arb basket is not double-counted. |
| Global | Gross exposure cap; global drawdown and daily loss limits, which halt all books (separate from per-book halts, per the existing invariant); max provider spend per day |
| Operational | Order rate under Kalshi's write budget; a reconciliation break freezes the affected book; a websocket gap blocks the ticker; a `BROKEN` group puts a hold on its event |
| Kill switch | `oracle kill [--cancel-resting] [--flatten]`, API `POST /kill`, the UI kill bar (today's `TradingStatusBar`), or a sentinel file `data/KILL` checked every loop. Kill blocks new orders and, by default, cancels every resting order. Flattening is a separate explicit flag, because exiting into a thin book can cost more than holding. Kill events are append-only. Clearing a kill needs the CLI and a reason. |

Pre-trade risk reads one consistent state version, as today's `risk_state_version` does. The OMS re-checks the kill state and the latch immediately before `submit`, as today's `risk_is_approved` callback does.

### 2.10 Ledger and accounting

- **Kept.** Today's hash-chained, balanced, append-only `ledger_transactions` and `ledger_postings`, with the trigger-enforced sequence and balance.
- **Books.** One book per strategy per environment, e.g. `paper:favorite_baseline` or `live:arb_event_sum`. The pool book `allocator:<env>` holds unallocated capital.
- **New transaction kinds:**
  - `transfer` (pool to book, CASH against CASH, both sides referenced to the allocation decision);
  - `sell_fill` (POSITION_COST released, SETTLEMENT-like realized PnL);
  - `maker_fill`;
  - `fee_rebate`;
  - `provider_cost` (charged to the consuming book, so books are measured all-in).
- **Positions.** They become signed per side, with average cost and realized PnL on exits. `rebuild_position` stays the only writer.
- **Settlement** stays as is: only `finalized`, paid from `settlement_value_dollars`, scalar supported.
- **Valuation** stays as is: executable bid, a fallback mark flagged, append-only equity marks.

### 2.11 Capital allocator

The allocator runs daily at 00:00 UTC, and on demand. It moves only free cash.

1. **Score.** For each book, compute daily all-in PnL: realized, plus change in conservative mark, minus fees, minus provider cost. Express it as a return on allocated capital.
2. **Estimate.** Use the event-clustered bootstrap lower bound (`evaluation/clustered_bootstrap.py`, moved to `reporting/stats.py`) of mean daily return, plus a shrunk posterior mean toward zero with prior strength `k` days.
3. **Weights.**
   - Each eligible book gets `w_i ~ max(0, posterior_mean_i) / variance_i` (fractional Kelly).
   - Weights are clipped to `[floor_i, max_weight]`. Each move is limited to `max_step` (default 20% of the book) per rebalance.
   - Books whose lower bound is below zero for `n` consecutive rebalances shrink to their floor.
4. **Exploration floor.** New strategies receive an incubation allocation (config, e.g. $100 paper) until they have `min_events` settled events.
5. **Environments.** Paper, demo and live are separate pools.
   - A strategy becomes **eligible** for live capital when it has `min_events` settled events and a positive lower bound on paper, or on demo for maker strategies. This replaces promotion certificates.
   - Moving capital into live still requires the owner's approval token (2.8). The allocator only proposes.
6. **Output.** Each run produces an `allocation_decisions` row and `transfer` ledger transactions. The allocator never moves reserved cash or position value.

### 2.12 Reporting

`reporting/pnl.py` generalizes `campaign_reporting.py` to cover each book, environment and global totals:

- realized and marked PnL;
- conservative all-in PnL;
- fees, rebates and provider cost;
- drawdown and high-water mark;
- turnover;
- fill rate for maker books;
- LLM Brier and log loss against the market at decision time, as a readout only.

`oracle report-pnl` and the Performance page read it.

### 2.13 Supervisor and scheduler

One process with one file lease (`services/execution.FileExecutionLease`). `runtime/supervisor.py` runs independent asyncio loops. Each loop step keeps today's `_step` isolation: a failure is caught, alerted and counted, and never wedges the other loops.

| Loop | Cadence | Gated by trading authority |
|---|---|---|
| marketdata ws consumer + REST resync | continuous | no |
| universe scan | 15 min | no |
| feeds pollers | per feed | no |
| strategy evaluate | per strategy (event-driven on book change, debounced) | yes |
| llm job worker | continuous, concurrency 1-2 | yes (spend governor) |
| oms reconcile | 5 s live/demo, 30 s paper | no |
| valuation | 5 min | no |
| settlement | 5 min | no |
| spend finalization + open-reservation sweep | each tick | no |
| allocator | daily | proposes only; live transfers need approval |
| custody backup | daily | no |

Startup recovery runs before any loop. Its order matters:

1. Seal open provider starts.
2. Reconcile every intent in `CREATED`, `SUBMITTED` or `SUBMISSION_UNKNOWN` by `client_order_id`. Paper intents in CREATED older than 10 minutes are rejected and released (today's `reject_interrupted_intent`).
3. Rebuild positions from the ledger.
4. Live and demo only: check the venue's open orders and positions against the OMS. Any mismatch freezes the book.
5. Requeue LLM jobs interrupted before paid work.
6. Resync books from REST, then open the websocket.

Trading loops start only after steps 1 to 4 succeed.

### 2.14 Persistence: fresh v1 schema

New DB `data/platform.sqlite3`, with WAL and atomic migrations (`persistence/session.py` kept). The new chain starts at version 1 in `store/schema.py`. The legacy chain (28 migrations) stays frozen in git history and with the legacy DB.

Tables, about 32. `*` marks append-only tables enforced by triggers, which custody verifies.

- **Config and control:**
  - `strategy_registry`;
  - `strategy_pins*`;
  - `books`;
  - `approvals*` (approval tokens);
  - `live_arms*`;
  - `runtime_state`;
  - `kill_events*`;
  - `book_halts*`;
  - `alerts*`;
  - `browser_action_receipts*`.
- **Market data:** `markets`, `contract_versions*`, `universe_scans`, `feed_observations*` (hash + blob ref). Raw recordings live in files, not SQLite.
- **Decisions:** `fair_values*`, `proposals*`, `risk_decisions*`, `allocation_decisions*`.
- **Orders:** `order_groups`, `order_intents*`, `order_events*` (hash chain), `fills*`.
- **Money:**
  - `ledger_transactions*` and `ledger_postings*` (balance and chain triggers);
  - `positions` (mutable projection);
  - `valuations*`;
  - `equity_marks*`;
  - `settlement_versions*`;
  - `reconciliation_runs*`.
- **Spend:**
  - `provider_attempts*` and `provider_attempt_receipts*`;
  - `provider_budget_reservations*` and `provider_budget_finalizations*`;
  - `provider_rate_cards*`.
- **LLM:**
  - `llm_jobs`;
  - `llm_runs` (one summary row per run: blind and revealed probabilities, interval, research quality, cost, blob ref of the full trace);
  - `llm_calls` and `tool_calls` (redacted, for the quarantine audit of billed results).

Cut tables (not recreated):
- operations queue: `operations`, `operation_events`;
- run-graph child tables beyond `llm_runs`;
- `outcome_observations`, `outcomes`;
- `evaluations`, `evaluation_records`;
- `policy_decisions`, `policy_evaluations`;
- `trading_cohorts`, `campaign_evaluation_snapshots`, `promotion_reports`, `promotion_certificates`;
- `recommendations`.

Custody v1 audits:
- integrity;
- schema, DDL and triggers;
- ledger balance and chains;
- order-event chains;
- provider journal (start has receipt; ceilings);
- blob closure for referenced payloads.

Backup keeps today's online-snapshot, audit, zip, independent-validate and no-overwrite flow. Browser restore stays absent.

**Why fresh v1 and not migration 29+:**
- About 60% of today's tables are research.
- The paper data is disposable.
- Continuing the chain would carry 28 migrations and their custody checks forever, for tables nothing writes.
- The one valuable dataset, the open VM campaign, finishes on legacy code anyway (section 3.1).

## 2.15 Cockpit UI

Navigation: **Cockpit** (global equity, per-book PnL, allocator weights, kill state, alerts), **Strategies** (league table, per-strategy page with config pin, fair values vs book, LLM runs for LLM strategies), **Book** (positions, resting orders, order groups, exits), **Markets** (scan funnel, market detail with book, tape, every strategy's fair value), **Risk** (limit utilization, halts, event scenario PnL, live gate status), **Spend** (provider spend vs ceilings, cost per realized dollar), **System** (readiness, custody, backups).

The kill bar is present on every page. Keep the loopback security model unchanged (`api/security.py`). It matters more once the API can arm live trading, so arming stays CLI-only and the API can only kill.



## 3. Migration plan

Every PR must be green on the full gate before merge:

```bash
uv run pytest
uv run ruff format --check .
uv run ruff check
uv run mypy src tests
cd web && npm test && npm run typecheck && npm run build
```

Plus Playwright on chromium and webkit when `web/` changes.

Each PR rewrites the parts of `CLAUDE.md`, `README.md`, `docs/architecture.md` and `migrations/README.md` that it invalidates. Dependency changes land as their own commit.

### 3.0 Preconditions (outside this rewrite)

- **P1.** The parallel worktree (`market_blend`, `favorite_baseline`, `StrategyRules`, entry-price guard) merges to `main` on the current shape. Until it does, nothing else may touch `trading/schemas.py`, `trading/signals.py`, `trading/allocation.py`, `trading/risk.py`, `trading/universe.py`, `services/signal_materialization.py`, `services/campaign_decisions.py`, `services/campaign_mandates.py`, `services/campaign_supervisor.py`, `services/universe.py`, `cli/main.py` or `web/src/pages/PerformancePage.tsx`.
- **P2.** Tag the exact commit the VM runs as `legacy-vm-campaign`. The VM never pulls again until its campaign ends (3.1).

### 3.1 The open VM campaign

- **Before cutover.** The mandate pin covers all of `src/oracle/**/*.py`, so the VM keeps running `legacy-vm-campaign` untouched. Settlement, valuation and usage finalization keep running after `campaign end` until every position settles. Nothing in this plan requires touching the VM before then.
- **After the last settlement:**
  1. Run `oracle campaign report-pnl` on the VM (legacy code).
  2. Run a custody backup on the VM (`/system/backups`, verified archive).
  3. Copy the `.oracle-backup` to `data/archive/<mandate-id>/` locally, alongside the existing `data/archive/2026-07-legacy/`.
- **Results.** The campaign's per-strategy results enter the new platform as allocator priors: one `allocation_priors` config entry per strategy, carrying the settled events, PnL and bootstrap interval, typed by hand from the report. **No row importer.** It would have to translate 28 migrations of semantics for one dataset, and a hand-entered prior is auditable against the archived report.
- **Legacy data.** If the archived run-level data is ever needed (for example, LLM blind vs price-aware calibration), read it from the archive with the tagged legacy code: `git worktree add ../oracle-legacy legacy-vm-campaign`.

### 3.2 Schema strategy

- **New chain.** A fresh v1 schema in `src/oracle/store/schema.py`, written to a new file `data/platform.sqlite3`. The new chain starts at 1, with the same rules: append-only, never edit an applied migration, one transaction, foreign-key check before and after.
- **Legacy chain.** It stays readable only through the tag. In Phase A the legacy schema is left untouched, so the local legacy DB and the tag keep working; research tables simply stop being written. PR C1 deletes `persistence/migrations.py` and moves the local legacy DB to `data/archive/legacy-schema-28/`.
- **Init.** `oracle init-db` creates only the v1 store. The supervisor refuses a legacy-version DB with a message naming the archive path.

### 3.3 PR sequence

| PR | Title | Depends on | Owns (exclusive) | Parallel with |
|---|---|---|---|---|
| A1 | Cut research backend with no persistence importer | P1 | `src/oracle/experiments/`, `services/experiments.py`, `services/replay.py`, `api/{evaluation_cohorts,evaluation_debt,experiment_operations,experiment_routes}.py`, `evaluation/{backtest,trading_promotion,trading_schemas,outcome_sync}.py`, `persistence/trading_evaluation_repository.py`, route and job-kind removal in `api/{app,jobs,schemas,trading_routes,trading_schemas}.py`, `_schedule_outcome_sync` in `campaign_supervisor.py`, `examples/`, cut tests; moves `clustered_bootstrap.py` to `reporting/stats.py` and decouples it from `trading_schemas` | A2 |
| A2 | Cut research cockpit | P1 | `web/**` (cut pages, routes, contracts, CSS selectors, e2e flows) | A1 |
| A3 | Move venue code (mechanical, no behavior change) | A1 | `market/{kalshi_client,orderbook,liveness,schemas,urls}.py` -> `venue/kalshi/`, `trading/{fees,kalshi_auth,kalshi_demo}.py` -> `venue/kalshi/`, `recommendation/fees.py` merged into `venue/kalshi/fees.py`, `trading/types.py` -> `core/units.py`, `orchestration/local.py` -> `tests/support/fakes.py`; import updates everywhere | none (touches imports repo-wide) |
| B0 | Platform interfaces (types only) | A3 | `strategies/base.py`, `oms/types.py`, `execution/base.py`, `risk/types.py`, `marketdata/types.py`, `feeds/base.py`, API contract stub `web/src/api/platform.ts` | none |
| B1 | Store v1 | B0 | `src/oracle/store/**` (schema, models, repositories, custody v1, backup, blob store and session moved here), its tests; ports `test_trading_foundations`, `test_trading_custody`, `test_sqlite_durability`, `test_blob_store` | B2 to B7 |
| B2 | Strategy registry, sizer, rule plugins | B0 | `strategies/{registry,sizing,pins}.py`, `strategies/rules/**`; ports `trading/allocation.py` + `risk.take_ladder` + the worktree's `StrategyRules` and two rule strategies | B1, B3 to B7 |
| B3 | Layered risk and kill switch | B0 | `risk/**` (ports `trading/risk.py`, adds event scenarios, global limits, kill) | B1, B2, B4 to B7 |
| B4 | OMS and execution adapters | B0 | `oms/**`, `execution/**`, `venue/kalshi/trading.py`; PaperTaker with SELL, KalshiDemo resting/cancel/amend, order groups, `live_gate.py` (built, unwired); recorded demo fixtures for orders, fills, positions | B1 to B3, B5 to B7 |
| B5 | Market data | B0 + recorded WS and trades fixtures | `marketdata/**`, `venue/kalshi/ws.py`, trades and candlestick REST in `venue/kalshi/rest.py`, `recorder.py` | B1 to B4, B6, B7 |
| B6 | Ledger books, transfers, allocator, reporting | B0 | `ledger/**`, `allocator/**`, `reporting/**`; ports `trading/accounting.py`, `trading/portfolio.py`, `campaign_reporting.py` math, `test_campaign_trading_math`, `test_fees` golden values first | B1 to B5, B7 |
| B7 | Backtest harness | B0 (+B5 recordings to be useful) | `backtest/**`: replays recordings and Kalshi historical endpoints through `Strategy.evaluate` and the paper fill models | B1 to B6 |
| C1 | Runtime v2 cutover (paper, no LLM) | B1 to B6 | `runtime/**`, `api/**`, `cli/**`, `settlement/`, `valuation/`, deletes `services/campaign_*`, `services/{paper_execution,universe,readiness}.py`, legacy `persistence/*`, `evaluation/**` remnants, `persistence/integrity.py`; rewrites docs | C2 |
| C2 | Cockpit v2 | B0 contract (+C1 for e2e) | `web/**` | C1 |
| C3 | LLM strategy on v1 | C1 | `strategies/llm/**` (pipeline from `orchestration/workflow.py` minus `recommend()`, research, forecasting, aggregation, tools, compiler, quarantine), `llm/**`, `spend/**` (preflight, provider journal, budget, usage, rate cards), `llm_jobs`; deletes `recommendation/`, the operations queue, `api/jobs.py` remnants | D1 to D8 |
| C4 | Paper race | C3 | config only: every built strategy on paper with incubation allocations; allocator proposes only | none |
| D1 | Paper maker + `mm.quoter` | C1, B5 tape | `execution/paper_maker.py`, `strategies/mm/**` | D2 to D8 |
| D2 | `arb.event_sum` (multi-leg) | C1 | `strategies/arb/event_sum.py` | D1, D3 to D8 |
| D3, D4, D5 | `fv.crypto`, `fv.weather`, `fv.macro` | C1 | `feeds/<x>.py`, `strategies/fv/<x>.py`, recorded feed fixtures | each other and D1, D2, D6 to D8 |
| D6 | Polymarket feed + `arb.polymarket` | C1 | `feeds/polymarket.py`, `strategies/arb/polymarket.py` | D1 to D5, D7, D8 |
| D7 | `quant.momentum`, `quant.reversal` | C1, B7 | `strategies/quant/**` | D1 to D6, D8 |
| D8 | LLM niches | C3 | `strategies/llm/niches/**`, roster and prompt configs | D1 to D7 |
| E1 | Demo soak | D1/D2 as chosen | config; `KalshiDemo` for maker and arb books 1 to 2 weeks | D* |
| E2 | Live arm | E1 + owner go | no code; owner runs `oracle live arm` with caps | none |

Parallelism:

- **Waves.** A1 and A2 run in parallel. B1 to B7 run in parallel after B0. C1 and C2 run in parallel. D1 to D8 run in parallel, each in its own worktree with the file ownership above.
- **Serial points.** A3 (repo-wide imports), B0 (frozen contracts) and C1 (cutover) run alone.

**Rule for B PRs.** They are additive. Each new package ships with unit tests and no runtime wiring, so the legacy supervisor keeps working on `main` until C1. That keeps every PR independently green. It also means C1 is mostly wiring and deletion of already-replaced code.

Rough size, as an estimate:

| PR | Lines |
|---|---|
| A1 | -13.5k |
| A2 | -8.8k |
| A3 | about 0 net |
| B0 | +0.5k |
| B1 to B7 | +1k to +2.5k each |
| C1 | -15k / +2k |
| C2 | -3k / +2k |
| C3 | -5k / +1k |
| D | +0.5k to +1.5k each |

## 4. Risks and what must not regress

### 4.1 Non-regression contract

Each item names the test that guards it. The test is ported before or with the code it guards.

| Invariant | Guard |
|---|---|
| **LLM price-leakage integrity.** Blind phases see only `ForecastQuestion`; every tool payload, cached source, prompt and output passes `assert_price_blind`; the quarantine never strips text before matching; disclaimers are stripped only from compiled rules | Port `test_market`, `test_post_receipt_leak_trace`, `test_tools` quarantine cases and `test_ingestion` unchanged. New tests: `ForecastQuestion` has no price-typed field; AST import rule (2.1); `market_blend` and `llm_price_aware` read only a persisted `LockedBlindAggregate` (ordering test); `FairValue.price_independent` is true only for blind LLM and external-model sources |
| **Exact fees and units.** 6dp trade fee, whole-quantum rebates, maker multipliers, event-override then series then general precedence; integer microdollars, 1e-4 prices, 1e-2 quantities | Port `test_fees` and `test_campaign_trading_math` golden values verbatim in B6 before any refactor. Add hypothesis properties: every ledger transaction balances; position cost equals fill principal plus fees; SELL realized PnL equals proceeds minus average cost minus fees |
| **Idempotent order submission.** Deterministic `client_order_id`; `SUBMISSION_UNKNOWN` never resubmitted; reconcile by client id over live then historical orders; duplicate client ids fail closed | Port `test_kalshi_demo_broker`. New fault-injection tests: crash after SUBMITTED and before ack, then restart reconciles and does not resubmit; transport error then retry produces one venue order; one fill seen twice books once |
| **Crash recovery.** Interrupted paper intents release reserved cash; open provider starts get crash receipts; LLM jobs requeue only before paid work; startup reconcile precedes trading | Port `test_campaign_supervisor` recovery cases and `test_provider_receipts` crash-receipt cases. New test: kill at every OMS step boundary through an injectable `crash_at` seam, then restart; the ledger, positions and venue (mock) agree |
| **Provider spend ceiling.** Reserve before credentials; per-run call ceiling 2 + 7 per agent; Firecrawl 14 credits; total and daily budget reservation; overrun records and alerts but never wedges; served model must equal `gemini-3.8-flash` | Port `test_preflight`, `test_provider_receipts` (minus trace correlation), `test_campaign_usage`, `test_provider_runtime`, `test_gemini_client`, `test_gemini_model_migration`. New: global monthly ceiling cannot be raised by strategy config |
| **Live safety switches.** Five independent gates (2.8); prod endpoint unreachable without `LiveArm`; kill blocks submits even mid-dispatch; balance and position mismatch freeze | New test matrix: each gate alone off means `arm()` fails; `KalshiLive` constructor rejects a missing arm; kill set between risk approval and submit means no venue call; arm expiry and notional cap enforced; a changed strategy pin invalidates its arm |
| **Settlement and valuation.** Only `finalized`, paid from `settlement_value_dollars`; executable-bid marks; fallback marks flagged; drawdown per book (a global latch once froze both strategies) | Port `test_campaign_settlement`, `test_kalshi_recorded`, the valuation cases in `test_campaign_trading_math`. New: global halt and book halts are separate rows with separate clears |
| **Recorded fixtures only** | Every parser test reads `tests/fixtures/kalshi/` or a recorded feed payload. A CI grep fails on hand-written Kalshi payload dicts in new tests |

### 4.2 Risks

1. **Cross-book self-trading on live.** Kalshi sees one account, while the platform runs many books. A maker book's resting bid can be hit by a taker book's IOC on the same account, which is a wash trade.
   - **Mitigation:** the OMS keeps an account-wide resting-order index and rejects or nets any order that would cross the account's own resting order. `self_trade_prevention_type` stays set on every venue order, as today's `taker_at_cross` is.
   - Tested in B4.
2. **Account-level attribution.** Venue positions and fills are per account. Books are attributed only by `client_order_id`.
   - A fill without a known client id freezes all live books.
   - The ledger total must equal the venue balance minus unallocated pool cash every reconcile.
3. **Paper maker optimism.** The fill rule is conservative by construction (last in queue, prints only, cancel latency). Maker books still need demo soak (E1) before live capital, because paper cannot model how the queue reacts to us.
4. **Allocator chasing noise.** A few settled events say little about skill. Mitigations: the event-clustered lower bound, shrinkage, floors, per-step move limits, a minimum event count for live eligibility, and live moves gated by owner approval.
5. **Multi-leg legging risk.** The policy is least-liquid leg first, then unwind on failure, with a reserved worst-case loss across event outcomes. A `BROKEN` group puts a hold on its event. Tested with mock venue partial fills in B4.
6. **Websocket ordering bugs.** A sequence gap makes `book()` return `None` until the REST resync, so a bad book cannot trade. The recorder lets any incident be replayed.
7. **C1 is the riskiest PR.** Mitigations:
   - B packages arrive tested.
   - C1 launches paper-only with rule strategies.
   - The legacy platform stays runnable from its tag against the archived DB.
   - Rollback is `git revert` of C1. No data migration needs undoing, because v1 is a new file.
8. **Loosening the whole-tree pin.** Replacing it with per-strategy pins removes a blunt safety. Edits to shared money paths still re-pin every live book (2.4), so a live book never trades on unapproved money-path code.
9. **Rate limits and write budget.** Kalshi limits order writes per account tier. The operational risk layer enforces a token bucket below the tier limit and routes by `exchange_index` (today's demo client already supports it).
10. **Host availability.** Maker and arbitrage books cannot tolerate a sleeping laptop. The platform runs on the always-on VM after C1. Kill-on-disconnect: Kalshi `cancel_order_on_pause` stays set, and a supervisor heartbeat older than N minutes triggers a cancel-all on restart.
11. **Rules and legality.** No quote may exist only to be cancelled (spoofing). Every `mm.quoter` quote has a minimum rest time, and cancel/replace ratios are reported. No strategy may use non-public information. Feeds are public sources only, and their raw payloads are archived as evidence.
12. **Where I am uncertain:**
    - The VM's commit and mandate expiry. I could not see them; the local DB has only the expired shakedowns.
    - Whether Kalshi's current API offers any atomic multi-order or combo primitive usable for event arbitrage. The design assumes it does not.
    - Exact websocket channel names and sequence semantics. They must come from a recorded capture, not from memory.

## 5. Cut list

### 5.1 Whole files

These are deleted outright, all recoverable from git at `3a70194`. The PR column says when each is deleted.

- A1 and A2 can be approved now.
- C1 and C3 deletions happen only once their replacements exist.

`config/experiments/` is already empty, so there is nothing to delete there.

{CUTLIST}

### 5.2 Inside REBUILD files

These are research sections removed when the file is rebuilt. Line ranges are approximate at `3a70194`.

| File | Range | Lines | What | PR |
|---|---|---:|---|---|
| `src/oracle/persistence/repositories.py` | 419-1386 | ~970 | `OperationRepository` (hash-chained operations queue) | C3 |
| `src/oracle/persistence/repositories.py` | 1387-2199 | ~810 | `ForecastRunRepository` run graph (replaced by `llm_runs` summary) | C3 |
| `src/oracle/persistence/repositories.py` | 2246-2915 | ~670 | `OutcomeRepository`, evaluation-debt lists | C1 |
| `src/oracle/persistence/repositories.py` | 2916-4066 | ~1,150 | `EvaluationRepository`, cohorts | C1 |
| `src/oracle/persistence/repositories.py` | 4067-4439 | ~370 | `InspectionRepository` | C1 |
| `src/oracle/persistence/repositories.py` | 4595-4890 | ~300 | shadow policy decisions and evaluations | C1 |
| `src/oracle/persistence/repositories.py` | 4893-6382 | ~1,490 | operation projection hash chains, outcome and evaluation validation | C1/C3 |
| `src/oracle/persistence/custody.py` | 1623-1858 | ~235 | research audit (config hash, operation event chains, projections) | C1 |
| `src/oracle/persistence/custody.py` | 1938-2398 (part) | ~250 | receipt-to-trace correlation with llm/tool calls | C1 |
| `src/oracle/persistence/custody.py` | 2399-2700 (part) | ~200 | research artifact reference audit | C1 |
| `src/oracle/persistence/custody.py` | 620-746 | ~125 | `restore_backup_bundle` (no caller; restore is deliberately absent from the browser). Keep if the owner wants CLI restore | C1, owner choice |
| `src/oracle/persistence/migrations.py` | all | 2,634 | legacy chain v1 to v28; replaced by `store/schema.py` v1 | C1 |
| `src/oracle/persistence/models.py` | research tables | ~750 | operations, run graph, outcomes, evaluations, policy, cohorts, promotion | C1 |
| `src/oracle/persistence/manifest.py` | all but `mandate_config_fingerprint` | ~195 | run config and implementation manifests | C3 |
| `src/oracle/api/jobs.py` | replay, experiment, outcome-sync job kinds | ~900 | research operation handlers | A1 (kinds) / C3 (rest) |
| `src/oracle/orchestration/workflow.py` | `recommend()` call, checkpoints | ~120 | recommendation and checkpoint provenance | C3 |
| `src/oracle/cli/main.py` | `report-pilot`, `start-pilot`, `end-pilot` | ~20 | hidden pilot aliases | C1 |
| `web/e2e/workbench.e2e.ts` | forecast desk, replay, experiments, outcomes flows | ~450 | research e2e | A2 |
| `web/src/styles.css` | selectors of cut pages | ~2,500 | dead CSS | A2 |
| `web/src/api/contracts.ts` | research contracts | ~850 | dead types | A2 |

### 5.3 Approval summary

| Approve | Removes | Risk |
|---|---|---|
| A1 + A2 now | 50 files, 22,314 lines | None to trading: no trading module imports them (verified by import scan). Outcome sync stops, freeing the forecast slot |
| C1 + C3 later | 19 files (8,958 lines) + ~9,000 lines inside rebuilt persistence files | Lands only with the v1 store and runtime that replace them |

