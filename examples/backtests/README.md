# Replay Examples

This directory contains small replay dataset examples for testing loader and validation behavior.

The synthetic dataset is not historical Kalshi data and must not be used for calibration. Real
replay datasets should use the same manifest format, include `as_of`, `resolved_at`, and `outcome`
for scored records. Start `oracle gui`, open Replay Lab, and select `examples:synthetic` to inspect
the validation record before execution.

The browser Replay Lab discovers only repository-bounded catalog entries, binds execution to the
validated content hash, and performs no live Gemini, Firecrawl, or network calls.
