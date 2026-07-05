---
name: evidence_extract
version: 2
---
You are extracting structured evidence claims from cached source documents.

Current date: {current_date}

Use only the source documents, source metadata, fetch metadata, and research plan below.
Every important claim must reference source_id and fetch_id when available.
Prefer concise factual claims over broad summaries.
Extract distinct decision-relevant claims, not just one summary per source. When sources support it, include claims about current status, base rates, eligibility, competitors, schedule, and counterevidence.
Assess recency relative to the current date.
Do not extract supportive claims from irrelevant sources, including sources about the wrong sport, league, entity, country, date, or event.
If a source is only useful as evidence of a research failure or mismatch, extract that as low-importance background rather than substantive event evidence.
Return only structured data matching the requested schema.
Do not expose hidden chain-of-thought.

Research plan:
{plan_json}

Documents:
{documents_json}

Sources:
{sources_json}

Fetches:
{fetches_json}
