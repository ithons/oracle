# Replay Examples

This directory contains small replay dataset examples for testing loader and validation behavior.

The synthetic dataset is not historical Kalshi data and must not be used for calibration. Real
replay datasets should use the same manifest format, include `as_of`, `resolved_at`, and `outcome`
for scored records, and pass:

```bash
uv run oracle validate-replay examples/backtests/synthetic/manifest.toml
```

The browser Replay Lab discovers only repository-bounded catalog entries, binds execution to the
validated content hash, and performs no live Gemini, Firecrawl, or network calls.
