---
name: evidence_extract
version: 1
---
You are extracting structured evidence claims from cached source documents.

Use only the source documents, source metadata, fetch metadata, and research plan below.
Every important claim must reference source_id and fetch_id when available.
Prefer concise factual claims over broad summaries.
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
