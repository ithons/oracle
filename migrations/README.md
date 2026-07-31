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
Version 10 databases containing legacy tool-call rows must be reinitialized because their payload
hashes were not guaranteed durable. Startup rejects an unversioned non-empty database rather than
guessing that its schema matches.

Add every schema change as a new numbered `Migration`. Never edit, rename, or reorder an applied
migration. Verify both a fresh database and an upgrade from the immediately previous version.
