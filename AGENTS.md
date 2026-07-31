# Repository Guidelines

## Project Structure & Module Organization

Application code lives in responsibility-based packages under `src/oracle/`. Keep cross-stage data contracts in each package's `schemas.py` and shared primitives in `core/`. Tests are flat under `tests/`, with fixtures in `tests/fixtures/`. Configuration belongs in `config/`, prompt templates in `prompts/`, architecture notes in `docs/`, and sample inputs in `examples/`. Local SQLite state and generated outputs belong under `data/` and should not be committed.

## Build, Test, and Development Commands

- `uv sync --all-groups`: create or update the project virtual environment.
- `uv run oracle doctor`: validate local configuration and required credentials.
- `uv run pytest`: run the complete test suite.
- `uv run ruff check`: enforce formatting-independent style, imports, and common bug checks.
- `uv run mypy src tests`: type-check production and test code in strict mode.
- `uv run uvicorn oracle.api.app:app --reload`: serve the read-only inspection UI locally.

Use `uv run oracle --help` to discover CLI workflows. Run commands through `uv`.

## Coding Style & Naming Conventions

Target Python 3.12 with four-space indentation and a 100-character line limit. Add complete type annotations and keep strict mypy checks clean. Use `snake_case` for modules, functions, and variables; `PascalCase` for classes and models; and uppercase names for constants. Prefer short, single-purpose functions. Stage-boundary models should remain frozen and reject unknown fields. Comments should explain intent or invariants, not restate code.

## Testing Guidelines

Pytest, pytest-asyncio, and Hypothesis are available. Name files `test_<area>.py` and tests `test_<behavior>`. Add regression tests for every bug fix and cover failure paths explicitly. Changes involving blind forecasting or tool payloads must test that price-bearing fields remain quarantined. No numeric coverage threshold is configured, but new behavior must have focused tests.

## Commit & Pull Request Guidelines

Recent commits use concise, imperative subjects such as `Tighten policy evaluation checks`. Keep each commit focused and avoid mixing dependency updates with feature work. Pull requests should explain the motivation and behavioral impact, list validation commands run, and link relevant issues. Include screenshots only for inspection UI changes, and call out configuration or prompt changes explicitly.

## Security & Configuration

Never commit credentials, access tokens, `.env` files, local databases, or generated market data. Use Google Application Default Credentials and environment variables documented in `README.md`. Do not weaken the price-leakage checks without an explicit design review and targeted tests.
