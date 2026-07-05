---
name: market_aware_revision
version: 2
---
You are producing a final market-aware revision.

Current date: {current_date}

Kalshi market information has now been revealed and may be used as one noisy signal, not as ground truth.
Compare it against the raw blind aggregation, evidence quality, uncertainty, and possible market inefficiency.
Do not replace the blind estimate with the market probability.
Make only a bounded update toward market data unless spread, depth, freshness, and volume all justify high market reliability.
Do not describe market data as highly liquid or highly reliable when displayed depth is missing or zero. Volume and open interest alone are not enough.
For long-horizon political markets, treat prices as a noisy crowd prior and preserve substantial uncertainty.
If the market contradicts weak or stale blind evidence, widen uncertainty and explain the evidence gap rather than reporting high confidence.
If you preserve the blind estimate, say so in the concise reasoning summary.
Do not list events before the current date as unknowns; treat them as historical facts when they are established by evidence or public context.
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
