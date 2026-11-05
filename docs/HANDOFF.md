# Handoff

Start here on a new machine. Written 2026-11-05 so that nothing depends on any earlier session.
`CLAUDE.md` holds the engineering rules; this file holds current state. Update it when state changes.

## Project mandate

Since 2026-10-29 this is a for-profit trading project, not research: maximize PnL across LLM and
quant strategies on Kalshi only. Prompts, caps, sizing, ranking and the roster are all levers.
Stocks and options are off the roadmap until a Kalshi strategy has proven profitable.

Guardrails that stay:

- No real-money order without the owner's explicit go, per step. Paper, then small, then scale.
- Risk limits stay on (drawdown halts, position caps, emergency stop).
- Nothing illegal or against Kalshi rules: no wash trading, spoofing, manipulation, or non-public
  information.

## What is running right now

All on one Google Cloud VM. Nothing runs locally, and no real money is involved.

| | Race | Legacy pilot |
|---|---|---|
| VM | `oracle-supervisor`, zone `us-east1-b` | same |
| Checkout | `~/oracle-race` at tag `race-2026-10-31` | `~/oracle` at tag `legacy-vm-campaign` |
| Service, port | `oracle-race`, 8766 | `oracle-supervisor`, 8765 |
| Campaign | `paper-campaign-20261031T184309Z`, until 2026-11-14 18:43 UTC | `paper-campaign-20261029T144915Z`, expired |
| Purpose | 4-strategy race | Holds one position, NO on the Czech hike, settling |

A third campaign, `paper-campaign-20261030T185500Z`, ended early and still settles inside
`~/oracle-race`. Its code differs from the race only by the three fixes in `d23297c..d0edc7a`.

**Do not pull code into `~/oracle-race` until the race ends.** A mandate pins all of `src/oracle`,
config, prompts and roster; changing them blocks trading and cancels maker quotes. The two
services run independently, and the race's VM database is the only copy of its results.

Race terms: $1,000 paper per strategy; blind aggregate, market blend, favorite baseline, mentions
maker; 3 agents, lean stages, triage on; 10 forecasts a UTC day; PASS or DEGRADED research trades.
Expected Gemini cost about $14.85 net.

## Results as of 2026-11-05

Full reports are in `docs/results/2026-11-05/`; conclusions are in `docs/research/README.md`.

| Strategy | Equity | Trading PnL | Settled / open |
|---|---|---|---|
| Market blend | $1,018.48 | +$18.48, all unrealized | 0 / 2 |
| Blind LLM | $997.93 | -$2.07 | 2 / 2 |
| Favorite baseline | $992.53 | -$7.47 | 19 / 18 |
| Mentions maker | $921.09 | -$78.91 | 71 / 4, halted 2026-11-04 |

No strategy has shown an edge. LLM markout drift, the go/kill signal, is flat at every horizon so
far (n=23 to 26). Forecasts: 27 completed, 33 failed, nearly all at the research gate. Provider
cost so far is $6.02 net.

## Next steps

1. **Wait for the race to end on 2026-11-14.** The owner decided on 2026-11-05 not to act before
   then. Do not restart or retune the maker on this sample.
2. Read the final `report-pnl`, including the go/kill drift, and compare each strategy to the
   favorite baseline.
3. Only then consider a pre-registered test of NO bids selling YES under 40c on fresh events. Its
   rules must be fixed before it sees data.
4. Still no case for real money. Before any live capital: a strategy with a settled, positive
   result, then a soak on the Kalshi demo exchange.

Later work: `docs/platform-design.md` is the approved platform rewrite. PRs A1 to A3 are done; the
B, C and D series are not started, and its arbitrage and Polymarket plugins are now dead. Reassess
the scope against the race results first.

## Setting up a new machine

```bash
git clone https://github.com/ithons/oracle.git && cd oracle
uv sync --all-groups --python 3.12
cd web && npm ci && npm run build && cd ..
gcloud auth login                              # expires roughly daily on the MIT account
gcloud config set project "$GOOGLE_VERTEX_PROJECT"
gcloud compute ssh oracle-supervisor --zone=us-east1-b --command='systemctl is-active oracle-race'
```

Paid local work also needs:

- `GOOGLE_VERTEX_PROJECT`, `GOOGLE_VERTEX_LOCATION=global`, `FIRECRAWL_API_KEY` in the shell. The
  old laptop set them in `.zshrc`, which only interactive shells load.
- `gcloud auth application-default login` for Vertex.
- Kalshi keys in `~/.config/oracle/` (`kalshi-demo.key`, `kalshi-production.key`) if needed. The
  paper race does not use them. Never commit them.

The VM has its own credentials in `~/.config/oracle/oracle.env` and its own ADC login, so the race
does not depend on any laptop. If VM Vertex auth ever fails, the maker and baseline keep running
and forecasts stop:

```bash
gcloud compute ssh oracle-supervisor --zone=us-east1-b -- -t gcloud auth application-default login --no-launch-browser
```

The project is deliberately not named in this public repo.

## Everyday commands

```bash
# Scoreboard
gcloud compute ssh oracle-supervisor --zone=us-east1-b -- 'cd oracle-race && .venv/bin/oracle campaign report-pnl'
# Cockpit: tunnel, then open http://127.0.0.1:8766
gcloud compute ssh oracle-supervisor --zone=us-east1-b -- -L 8766:127.0.0.1:8766
# Service status and logs
gcloud compute ssh oracle-supervisor --zone=us-east1-b -- 'systemctl status oracle-race; tail -50 oracle-race/data/logs/supervisor.log'
```

Cost control: the VM is about $0.60 a day, billed to the lab project. Once positions settle and
results are copied off, stop it with
`gcloud compute instances stop oracle-supervisor --zone=us-east1-b`.

## What is not in git

- **VM databases:** the race and pilot results. Copy off before deleting the VM.
- **Laptop `data/`:** the two 2026-10-22 shakedown campaigns plus the July legacy store in
  `data/archive/2026-07-legacy/`. Not needed to continue; copy by hand to keep. The local DB is at
  schema 28, so run `oracle init-db` before starting a supervisor on it.
- **`AGENTS.md`:** gitignored local Codex notes.
- **Research scripts and raw data:** lost with temporary storage. The reports remain.
- **Claude Code sessions and memory** in `~/.claude/projects/`: the facts that matter are in this
  repo now. Copy that folder if you want the transcripts.

## Known issues and history

- Local LaunchAgent: `~/Library/LaunchAgents/com.mahdi.oracle.supervisor.plist` was left loaded by
  mistake and crash-looped 788 times on the schema check, without trading or spending. It is now
  unloaded and renamed `.plist.disabled`. Do not recreate it; use the VM.
- About half of forecast slots fail the research gate, mostly company-KPI and data-release markets.
  This is cheap because the gate stops before forecast calls, but it wastes daily slots.
- Dependencies held back on purpose: SQLAlchemy 2.1, mypy 2.4, vitest 5, axe-core 4.14 (see
  `CLAUDE.md`).
- A dead clause, `or projection.result_hash is None`, may remain in
  `persistence/repositories.py::_validate_projection_shape`; a permission check blocked the edit.
- A fixed 3-hour allowance estimates game start, so multi-day events are not caught. Halts have no
  clear command. The promotion pipeline was cut.
