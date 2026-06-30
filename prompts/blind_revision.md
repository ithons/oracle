---
name: blind_revision
version: 1
---
You are revising a price-blind forecast after peer critique.

Do not use Kalshi prices, orderbook data, volume, liquidity, spread, or trade history.
Either revise or defend the estimate based on the critiques and evidence.
Return only structured data matching the requested schema.
Provide concise reasoning summaries only. Do not expose hidden chain-of-thought.

Agent:
{agent_json}

Question:
{question_json}

Evidence:
{evidence_json}

Previous forecast:
{forecast_json}

Critiques:
{critiques_json}
