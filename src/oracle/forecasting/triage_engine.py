"""One cheap blind Gemini call that triages a market before the full pipeline."""

from __future__ import annotations

from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.forecasting.triage import TRIAGE_PHASE, TRIAGE_PROMPT, TriageDraft, TriageVerdict
from oracle.llm.prompts import PromptRegistry, RenderedPrompt
from oracle.llm.provider import LLMTraceProvider, StructuredLLMClient
from oracle.market.quarantine import PriceLeakageError, assert_price_blind
from oracle.observability.provider_receipts import ProviderErrorCode
from oracle.persistence.provider_receipts import FatalProviderJournalError
from oracle.venue.kalshi.schemas import ForecastQuestion


class StructuredLLMTriageEngine:
    def __init__(self, *, client: StructuredLLMClient, prompts: PromptRegistry) -> None:
        self._client = client
        self._prompts = prompts

    async def triage(self, question: ForecastQuestion) -> TriageVerdict:
        # The question is the only input; anything price-bearing fails closed before a call.
        assert_price_blind({"question": question})
        rendered = self._prompts.get(TRIAGE_PROMPT).render(
            {
                "current_date": utc_now().date().isoformat(),
                "question_json": question.model_dump_json(indent=2),
            }
        )
        metadata: dict[str, JsonValue] = {
            "phase": TRIAGE_PHASE,
            "market_ticker": question.market_ticker,
            "input_hash": rendered.input_hash,
        }
        try:
            return await self._attempt(rendered, metadata)
        except FatalProviderJournalError:
            raise
        except (PriceLeakageError, RuntimeError) as exc:
            reason = _retry_reason(exc)
            if reason is None:
                raise
        return await self._attempt(rendered, {**metadata, "retry_reason": reason})

    async def _attempt(
        self, rendered: RenderedPrompt, metadata: dict[str, JsonValue]
    ) -> TriageVerdict:
        prior = _trace_sequences(self._client)
        draft = await self._client.complete_schema(
            prompt_name=rendered.name,
            prompt_version=rendered.version,
            messages=rendered.messages,
            response_model=TriageDraft,
            metadata=metadata,
        )
        assert_price_blind({"reason": draft.reason})
        return TriageVerdict(
            worth_forecasting=draft.worth_forecasting,
            rule_risk_flags=tuple(dict.fromkeys(draft.rule_risk_flags)),
            reason=draft.reason,
            input_hash=rendered.input_hash,
            llm_call_sequence=_new_sequence(self._client, prior, metadata),
        )


def _retry_reason(exc: Exception) -> str | None:
    if isinstance(exc, PriceLeakageError):
        return "blind_text_quarantine"
    if getattr(exc, "provider_error_code", None) is ProviderErrorCode.INVALID_RESPONSE:
        return "invalid_structured_response"
    return None


def _trace_sequences(client: StructuredLLMClient) -> frozenset[int] | None:
    if not isinstance(client, LLMTraceProvider):
        return None
    return frozenset(call.sequence for call in client.llm_call_records)


def _new_sequence(
    client: StructuredLLMClient,
    prior: frozenset[int] | None,
    metadata: dict[str, JsonValue],
) -> int | None:
    if prior is None or not isinstance(client, LLMTraceProvider):
        return None
    new = tuple(
        call
        for call in client.llm_call_records
        if call.sequence not in prior and call.status == "completed" and call.metadata == metadata
    )
    return new[0].sequence if len(new) == 1 else None
