# Migrations

Schema changes are tracked by the ordered migration registry in
`src/oracle/persistence/migrations.py`. `create_schema()` applies pending migrations and records
them in the `schema_migrations` table.

Migration 1 adopts only a fresh, empty runtime database. Later migrations upgrade recorded schema
history through the current version, including durable operations, immutable outcome observations,
and append-only evaluation records. Startup rejects an unversioned non-empty database rather than
guessing that its schema matches.

Add every schema change as a new numbered `Migration`. Never edit, rename, or reorder an applied
migration. Verify both a fresh database and an upgrade from the immediately previous version.
