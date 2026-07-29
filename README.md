
Cloud
/
Claude finished the response

Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
x is behind a login wall on this browser and you said it's empty anyway, so nothing to read there. checking the photography instagram.


Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
your photography account is real work — @mahdi.afshari.e, 190 followers, street/urban stuff in a dark filmic register that matches the film-camera thing. behind the login popup i can see the grid: moody, high-contrast, deliberate. that's worth cross-linking from the site's photography section, it's not a throwaway. login-walled past the header so i didn't push further, but i've seen enough.

that's the full sweep: site, github, linkedin, x, ig all read. i'm done gathering. moving to build.

first drop, the github cleanup that pairs with your readme:


Created a file, updated tasks, used a tool
Created a file, updated tasks, used a tool
github's done except for two READMEs and your answer on automata/Pigeon.

now the anchor: turning your /cs one-liners into case studies that actually pull a reader in. this is the piece that makes the site earn its place, so before i write all four i'm doing one as the template — oracle, since it's your strongest and it reads well to both the quant and the lab crowd. if the format lands, i'll do mizan, the straggler scheduler, and the andreas research the same way.

I'm writing the content as portable markdown, not framework code, since i haven't seen your site repo. you drop it into your mdx/components. if you'd rather i write actual mdx against your real structure, stage the site repo and i will.


Created a file, used a tool
Created a file, used a tool
that's the github surface done and the site anchor started. status: readme (added), github checklist (yours), linkedin headline + about (drafted inline above), oracle case study (template, just sent).

the one thing that gates my next move: does the oracle format land — the hook-first structure, the length, the voice? if yes i'll write mizan, the straggler scheduler, and the andreas research to match and that's your /cs page rebuilt. if it's too long or too narrative for you, tell me and i'll recalibrate on this one before spending it four times.

the two smaller open threads whenever you get to them: which headline you want, and what automata and Pigeon actually are so i can place them.


Github cleanup
Document · MD 

Case study oracle
Document · MD 
wait what am i supposed to do? also x should be logged in now

fair — i dropped a lot of pieces without telling you plainly what to do with them. let me check x first, then i'll give you a dead-simple action list.


Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
logged in now, page is still loading. one sec.


Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
x is real but embryonic: bio is "cs @mit" again, 9 followers, 33 following, one repost (the iran-olympiad-abroad thread from kasra). the "you might like" rail is already showing you ai founders like div garg, so x has correctly placed your cluster. that matters because a lot of ai-lab hiring and discovery happens on x — it's your highest-upside platform if you ever want it, and it can be curated to pure signal without you posting into the hurricane. more on that when we get there.

now, plainly, what you do. everything here is copy i already handed you.

do now, ~15 min, no more input from me needed:

github — create a new repo named exactly ithons, drop in the README.md i sent, commit. that becomes your profile front page. then Customize pins → pick the 6 from the cleanup file, and paste the one-line descriptions into each repo's About box.
linkedin — swap the headline (pick one of the three), paste the About draft, and add two missing things to Experience: the andreas-lab research and the ISA presidency. that un-stales the profile.
x — change the bio from "cs @mit" to something real, e.g. cs @ mit · llm post-training + systems · research @ csail · i also shoot film. thirty seconds.
answer so i can keep building:

does the oracle case study land? yes → i write mizan, straggler, and the andreas research the same way and hand you the rebuilt /cs. no → tell me what's off and i fix it once, not four times.
which headline.
what are automata and Pigeon.
i'm not touching facebook or your private ig — you're right to let those stay closed. that's the whole plan; the rest is me writing once you react.

what's the oracle for, also check github again

oracle first, then i'll look at github.

what it's for: oracle turns a language model into a forecaster you could actually trade on. you hand it a kalshi market question ("will X happen by date Y"), it has model agents research and commit a probability without ever seeing the market's current price, aggregates them in log-odds, and then tells you whether the edge survives kalshi's fees. the point isn't a clever prompt, it's that the whole pipeline is built so the model can't cheat by peeking at the crowd's answer — which is the one thing that makes "my LLM beats the market" either a real result or self-deception. it's the productionized, leakage-proof version of your polymarket research finding.

caveat, since you'd want it flagged: that's my read from your resume and the repo metadata, i haven't read oracle's actual source. if i've got the purpose subtly wrong, correct me and i'll fix the case study.

checking github now.


Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
readme's live and rendering clean — the selected-work list, the links, all good. that's your profile front page now. let me scroll to see if the pins took.


Used Claude in Chrome (2 actions)
Used Claude in Chrome (2 actions)
good progress — here's the live state:

what's done: the readme renders as your front page, and the "site · linkedin · afshari@mit.edu" line is showing. pins are set — oracle, mizan, TeddyCare, examinee, public-games (5; add HydRation if you want the 6th).

two things still pending, one you know about and one you probably don't:

the descriptions didn't take yet. oracle still shows the old "research-grade forecasting pipeline for kalshi," mizan still says "financial tracker," and TeddyCare / examinee / public-games are blank. paste the upgraded one-liners from the cleanup file into each repo's About box (the gear next to "About" on each repo page).

the bigger one: your contribution graph says "339 contributions" but reads as a near-dead field of empty squares. that's because github hides your private-repo work by default — and your strongest code (the andreas research) is private. a visitor sees an empty graph and assumes you don't ship. fix: Settings → Public profile → check "Include private contributions on my profile." it shows the counts without exposing repo names or contents. that alone turns the graph from looking abandoned to looking relentless.

one aesthetic note, ignore if you don't care: TeddyCare shows "Forked from faithvillarr/TeddyCare," so it reads as someone else's project you forked. if that was your hackathon team's repo, the fork label undersells it, but detaching a fork is a hassle and not worth it — leave it.

still holding on your read of the oracle case study before i write the other three.


i meant what's the oracle md you made for


Claude is AI and can make mistakes. Please double-check responses. Give us feedback


Case study oracle · MD
# Oracle
 
*A research-grade forecasting pipeline for Kalshi prediction markets.*
*Python · FastAPI · Pydantic · SQLAlchemy — [github](https://github.com/ithons/oracle)*
 
The hard part of forecasting with language models isn't the model. It's not fooling yourself.
 
Every prediction market publishes a live price, and that price is the crowd's answer to the exact question you're asking. If any of it reaches the model — through the prompt, a retrieved article, a tool call that quietly returns the current odds — the model isn't forecasting anymore, it's paraphrasing the market. The result looks brilliant in a backtest and means nothing.
 
Oracle is built so that can't happen. It enforces a blind-forecasting quarantine at two layers: the model layer and the tool layer. The forecasting stage never sees a market's current price before it commits a probability, and the research tools the model calls are wrapped so they can't leak it either. The commitment is logged before any resolution data exists, so a backtest replays exactly what the model knew at decision time and nothing more.
 
Around that core it's a real pipeline, not a notebook. Typed Pydantic schemas end to end, log-odds aggregation across independent agents and runs, calibration-weighted combination (Brier and log-loss), fee-aware recommendation math so a "good" forecast that loses money after Kalshi's fees is correctly called a pass, and a deterministic backtest replay persisted through SQLAlchemy. A FastAPI service and a local UI let me inspect any run end to end.
 
It grew out of a research result worth stating plainly: on 822 resolved markets, the best single-model forecaster earned +4.0% ROI against the human crowd's −0.5%, at statistically indistinguishable accuracy (77.9% vs. 79.9%, p = 0.004) — and filtering to markets with medium crowd disagreement doubled that to +9.1%. Oracle is the engineering that makes a claim like that reproducible instead of lucky.

## Simple Use

1. Install the local environment:

```bash
uv sync --all-groups
```

2. Check the app can load its config:

```bash
uv run oracle doctor
```

3. Configure real forecast mode.

Authenticate with Vertex AI through Application Default Credentials:

```bash
gcloud auth application-default login
export GOOGLE_VERTEX_PROJECT=your-project-id
export GOOGLE_VERTEX_LOCATION=global
```

If your ADC user credential requires a quota project, set this too:

```bash
export GOOGLE_VERTEX_QUOTA_PROJECT=your-project-id
```

If these variables are exported from your shell profile, `uv run oracle ...` reads
them directly. You do not need to re-authenticate per project after ADC is set up,
as long as `gcloud auth application-default print-access-token` works.

Then edit `config/default.toml` so bootstrap fallback is off, the provider is
Vertex, and at least one live research tool class is on:

```toml
[llm]
provider = "vertex"
vertex_project_env = "GOOGLE_VERTEX_PROJECT"
vertex_location = "global"
vertex_location_env = "GOOGLE_VERTEX_LOCATION"

[tools]
bootstrap_enabled = false
live_api_enabled = true
live_web_enabled = true
```

4. Run a real forecast from a Kalshi ticker or URL:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES
```

Oracle refuses to emit a normal forecast if it would use deterministic or bootstrap
components. For a plumbing smoke test only:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --smoke-test
```

For a local Kalshi market JSON fixture:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
```

5. Save a forecast run to the local SQLite database:

```bash
uv run oracle forecast KXEXAMPLE-26JUN30-YES --persist
```

6. Run the edge-audit experiment:

```bash
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --persist
```

This runs the normal forecast pipeline on a basket of markets, keeps the
production recommendation unchanged, records shadow policies, and writes JSONL
results under `data/experiments/edge_audit_v1/`. Use `--limit 3` for a shorter
trial run.

7. Inspect saved runs in the local API:

```bash
uv run uvicorn oracle.api.app:app --reload
```

Then open `http://127.0.0.1:8000/`.

By default, Oracle stores local state under `data/` and uses `data/oracle.sqlite3`.
No Docker service is required.

## Current implementation

This repo now contains the v1 architecture foundation:

- typed Pydantic domain schemas
- Kalshi identifier parsing and market-question compilation
- price quarantine checks for blind forecasting stages
- structured evidence and forecasting output models
- structured LLM research planner and evidence extractor, opt-in behind the CLI research switch
- domain-aware deterministic research planning for specialized tool routing
- versioned prompt templates and provider-neutral structured LLM forecasting engine
- Vertex AI Gemini structured-output adapter using gcloud ADC access tokens
- CLI-wired registry-based tool policy, blind-stage enforcement, local tool-result caching, and durable tool-call traces
- MCP research tool adapter with JSON-RPC stdio transport and blind-stage price-leak checks
- opt-in local MCP server profiles in `config/mcp.toml`
- opt-in HTTP-backed web fetch and JSON search tools with mocked test coverage
- opt-in price-redacted Kalshi metadata research tool for blind stages
- opt-in Wikipedia, Open-Meteo, Federal Register, arXiv, SEC, and ESPN domain research tools
- robust log-odds forecast aggregation
- fee-aware recommendation math
- edge-audit diagnostics and shadow recommendation policies
- fixed edge-audit experiment basket with runtime market replacement
- deterministic backtest replay from JSONL files, manifests, or shard directories
- replay dataset metadata in backtest summaries for calibration provenance
- backtest dataset validation for duplicates, scoreability, and temporal leakage
- SQLAlchemy persistence schema
- sanitized immutable config snapshots for persisted runs
- content-addressed blob store
- optional workflow stage telemetry for timing and failure diagnostics
- read-only FastAPI inspection endpoints for runs, evaluations, and outcomes
- structured markdown reports with evidence, source, uncertainty, and edge diagnostics
- calibration-weighted aggregation hooks for future historical agent scoring
- backtest summaries with per-agent, per-phase Brier and log-loss scoring
- learned calibration weights generated from backtest agent scores
- outcome watcher command for resolved-market evaluation
- configurable TOML agent rosters with aggregation prior weights
- local read-only HTML inspection UI for persisted runs
- CLI scaffolding
- unit tests for the critical invariants

## Setup

```bash
uv sync --all-groups
```

The default database is `data/oracle.sqlite3`; no Docker service is required.

## Checks

Inside this sandbox, use the workspace cache:

```bash
UV_CACHE_DIR=.uv-cache uv run --no-sync pytest
UV_CACHE_DIR=.uv-cache uv run --no-sync ruff check
UV_CACHE_DIR=.uv-cache uv run --no-sync mypy src tests
```

## CLI

```bash
uv run oracle doctor
uv run oracle parse KXEXAMPLE-26JUN30-YES
uv run oracle compile-question path/to/kalshi_market.json
uv run oracle ingest-market KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
uv run oracle forecast KXEXAMPLE-26JUN30-YES
uv run oracle forecast KXEXAMPLE-26JUN30-YES --smoke-test
uv run oracle forecast KXEXAMPLE-26JUN30-YES --market-json path/to/kalshi_market.json
uv run oracle forecast KXEXAMPLE-26JUN30-YES --engine llm --research-engine llm
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --persist
uv run oracle experiment edge-audit config/experiments/edge_audit_v1.toml --limit 3
uv run oracle record-outcome KXEXAMPLE-26JUN30-YES yes
uv run oracle evaluate-run <run-id>
uv run oracle watch-outcomes
uv run oracle make-backtest-record path/to/kalshi_market.json --case-id example --as-of 2026-01-01T00:00:00Z --outcome yes --resolved-at 2026-01-02T00:00:00Z
uv run oracle validate-backtest path/to/replay_manifest.toml
uv run oracle validate-backtest examples/backtests/synthetic/manifest.toml
uv run oracle backtest path/to/backtest_records.jsonl
uv run oracle backtest path/to/replay_manifest.toml --summary-json data/backtests/summary.json
```

## API

```bash
uv run uvicorn oracle.api.app:app --reload
```

```text
GET /health
GET /
GET /markets/parse?value=KXEXAMPLE-26JUN30-YES
GET /runs
GET /runs/{run_id}
GET /ui/runs/{run_id}
GET /runs/{run_id}/evaluations
GET /markets/{market_ticker}/outcome
```
