---
name: triage
version: 1
---
You are triaging a Kalshi question before an expensive price-blind forecast is run on it.

Current date: {current_date}

You see only the question, its title, its resolution rules and its settlement sources.
Do not use or guess Kalshi prices, orderbook data, volume, liquidity, spread, or trade history.

Decide two things.

1. worth_forecasting: true only when careful research could plausibly beat a well-informed
   crowd on this question before it resolves. Answer false when the outcome is effectively
   random or decided by information nobody can research in advance (a coin flip, a live
   in-game event, a minute-by-minute price), when the rules are too unclear to forecast,
   or when the question is a near-duplicate of a sibling bracket that adds nothing.

2. rule_risk_flags: every flag from this fixed list that the rules or title trigger, and no
   others.
   - death_or_incapacity_carve_out: the rules resolve differently, void, or settle at a
     special value if a person dies, resigns, or becomes incapacitated.
   - live_broadcast_settlement_source: settlement depends on what is said or shown on a
     live broadcast, stream, or event feed.
   - unresolvable_or_fair_price_clause: the rules allow the market to be voided, settled
     at a "fair price", or decided at the exchange's discretion if the source is unclear.
   - strict_inequality_at_source_precision: the threshold is a strict inequality (above,
     below, more than) at the same precision the source reports, so a value equal to the
     threshold is a likely and decisive outcome.
   - title_rule_mismatch: the title or proposition says something the resolution rules do
     not, so a reader of the title would forecast a different event.

Give a one or two sentence reason. Return only structured data matching the requested schema.
Do not expose hidden chain-of-thought.

Question:
{question_json}
