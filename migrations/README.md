# Migrations

Schema changes are tracked by the ordered migration registry in
`src/oracle/persistence/migrations.py`. `create_schema()` applies pending migrations and records
them in the `schema_migrations` table.

Migration 1 adopts only a fresh, empty runtime database. Later migrations upgrade recorded schema
history through the current version, including durable operations, immutable outcome observations,
append-only evaluation records, hash-chained operation events, content-addressed tool-call
payloads, and exact Gemini request-attempt counts. Version 12 rejects unverifiable outcomes
imported by version 7, preserves them as rejected history, and reopens their markets for
provider-backed synchronization. Version 13 replays each existing operation lifecycle, verifies
its event chain and retry links against the mutable row, then appends the canonical projection
snapshot used to detect later drift.
Version 14 adds the append-only provider-attempt journal that accounts for every live Gemini and
Firecrawl request. Version 15 freezes the provenance graph of terminal forecast runs. Version 16
correlates provider attempts with their execution traces so custody checks can reconcile request,
retry, token, and terminal-status evidence.
Version 10 databases containing legacy tool-call rows must be reinitialized because their payload
hashes were not guaranteed durable. Startup rejects an unversioned non-empty database rather than
guessing that its schema matches.
Versions 17 through 21 add the paper-trading foundations: contract versions, the campaign
universe, orders, fills, the double-entry ledger, positions, valuations, settlements, durable
trading browser events, promotion evidence, and immutable provider rate cards.
Version 22 records the universe scan funnel and accepts scalar settlements. Version 23 rebuilds the
provider-attempt journal so its model CHECK allows the historical `gemini-3.6-flash` and the
current `gemini-3.8-flash`. Version 24 adds campaign lifecycle state: job attempts and errors,
research quality on jobs and positions, append-only mandate endings, supervisor state, and stored
provider credit on usage finalizations. Version 25 adds append-only per-portfolio equity marks,
whose running peak is the drawdown high-water mark. Version 26 stores each forecast job's trade
cutoff, the moment its event starts or its result is due, so dispatch and expiry stop at the event
rather than at a post-event close.
Version 27 adds append-only per-portfolio drawdown halts, moving any legacy
runtime-wide drawdown latch onto the portfolio its alert names, and adds a dispatch
generation, dispatch time and trade retry time to forecast jobs. Version 28 rebuilds
forecast_jobs where 24 and 27 wrote integer defaults that differ from a fresh build, which made
custody refuse backups of every upgraded store.
Version 29 adds append-only forecast validation records: triage results, job selections, rule-risk
flags, markouts and recent moves. Version 30 adds the paper maker's append-only tables: public
trade prints keyed by Kalshi trade id, the book and schedule each resting maker quote was posted
against, and the print behind each maker fill.
Migrations run inside one explicit transaction with foreign-key checks compared before and after,
so a failing migration leaves the schema unchanged.

Add every schema change as a new numbered `Migration`. Never edit, rename, or reorder an applied
migration. Verify both a fresh database and an upgrade from the immediately previous version.
