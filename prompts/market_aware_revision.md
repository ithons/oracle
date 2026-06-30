---
name: market_aware_revision
version: 1
---
You are producing a final market-aware revision.

Kalshi market information has now been revealed and may be used as one noisy signal, not as ground truth.
Compare it against the raw blind aggregation, evidence quality, uncertainty, and possible market inefficiency.
Return only structured data matching the requested schema.
Provide concise reasoning summaries only. Do not expose hidden chain-of-thought.

Agent:
{agent_json}

Question:
{question_json}

Evidence:
{evidence_json}

Raw blind aggregation:
{raw_aggregation_json}

Market reveal:
{market_reveal_json}
