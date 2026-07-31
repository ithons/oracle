# Repository Guidelines

## Project Structure & Module Organization

Python application code lives under `src/oracle/`; keep shared primitives in `core/`, persistence and migrations in `persistence/`, and browser API code in `api/`. The React/Vite client is in `web/src/`. Tests are flat under `tests/`, with inputs in `tests/fixtures/`. Configuration belongs in `config/`, prompts in `prompts/`, design notes in `docs/`, and examples in `examples/`. SQLite state, blobs, caches, and built browser assets are generated locally and must stay uncommitted.

## Build, Test, and Development Commands

- `uv sync --all-groups`: provision the Python virtual environment.
- `uv run oracle init-db`: create or migrate the local SQLite database explicitly.
- `uv run oracle gui`: build and serve the loopback browser workbench.
- `uv run pytest && uv run ruff check && uv run mypy src tests`: run Python tests, linting, and strict typing.
- `cd web && npm ci`: install the pinned frontend toolchain.
- `cd web && npm test && npm run typecheck && npm run build`: verify and bundle the client.

Run Python commands through `uv`; use `uv run oracle --help` for supported workflows.

## Coding Style & Naming Conventions

Use four-space Python indentation, complete annotations, and a 100-character line limit. Use `snake_case` for Python symbols, `PascalCase` for classes and React components, and uppercase constants. TypeScript is strict: do not use `any`, and model API nullability exactly. Prefer short functions and frozen boundary models. Comments explain invariants or past failure modes, never obvious mechanics.

## Testing Guidelines

Name Python tests `test_<area>.py` and behaviors `test_<behavior>`. Frontend tests use Vitest and Testing Library beside the code as `*.test.ts(x)`. Add focused regression coverage for failures, cancellation, persistence, and API security. Changes to blind forecasting or tool payloads must prove price-bearing fields remain quarantined. No numeric coverage threshold is configured.

## Commit & Pull Request Guidelines

Use concise, imperative commit subjects, for example `Tighten policy evaluation checks`. Keep dependency changes isolated. Pull requests should explain motivation and behavior, link issues, list validation, and include desktop/mobile screenshots for UI changes. Call out schema, configuration, or prompt changes explicitly.

## Security & Configuration

Never commit credentials, `.env` files, databases, or generated market data. Use Google Application Default Credentials as documented in `README.md`. Keep the GUI bound to loopback and preserve its Host, origin, CSRF, and content-security checks. Do not weaken price-leakage controls without explicit review and targeted tests.
