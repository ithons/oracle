# Backtest Examples

This directory contains small replay dataset examples for testing loader and validation behavior.

The synthetic dataset is not historical Kalshi data and must not be used for calibration. Real replay datasets should use the same manifest format, include `as_of`, `resolved_at`, and `outcome` for scored records, and pass:

```bash
uv run oracle validate-backtest examples/backtests/synthetic/manifest.toml
```
