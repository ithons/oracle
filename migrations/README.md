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
Version 25 adds append-only per-portfolio equity marks, whose running peak is the drawdown
high-water mark. Version 24 is reserved for concurrent work: history validation requires every
version defined in the registry up to the newest applied one, so a reserved number that is not
yet defined is not a gap, but a database migrated to 25 must receive 24 before it can start on a
build that defines 24.

Add every schema change as a new numbered `Migration`. Never edit, rename, or reorder an applied
migration. Verify both a fresh database and an upgrade from the immediately previous version.
