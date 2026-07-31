# Migrations

Schema changes are tracked by the ordered migration registry in
`src/oracle/persistence/migrations.py`. `create_schema()` applies pending migrations and records
them in the `schema_migrations` table.

The initial migration supports only a fresh, empty runtime database. Startup rejects a non-empty
database without migration history rather than guessing that its schema matches. Add future schema
changes as a new numbered `Migration`; never edit or reorder a migration already applied elsewhere.
