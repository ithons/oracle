from __future__ import annotations

import re

from oracle.market.quarantine import assert_price_blind
from oracle.venue.kalshi.schemas import ForecastQuestion, KalshiMarket


class MarketCompiler:
    def compile_question(self, market: KalshiMarket) -> ForecastQuestion:
        resolution_parts = [
            stripped
            for part in (market.rules_primary, market.rules_secondary)
            if part is not None and (stripped := strip_rules_boilerplate(part))
        ]
        resolution = "\n\n".join(resolution_parts) if resolution_parts else market.title
        domain_tags = tuple(sorted(_domain_tags(market.category)))
        ambiguity_notes: tuple[str, ...] = ()
        if not market.settlement_sources:
            ambiguity_notes = ("No explicit settlement source was provided by market metadata.",)

        question = ForecastQuestion(
            market_ticker=market.ticker,
            event_ticker=market.event_ticker,
            title=market.title,
            proposition=_proposition(market),
            resolution_criteria=resolution,
            settlement_sources=market.settlement_sources,
            close_time=market.close_time,
            expected_expiration_time=market.expected_expiration_time,
            category=market.category,
            domain_tags=domain_tags,
            sibling_markets=market.sibling_markets,
            ambiguity_notes=ambiguity_notes,
        )
        assert_price_blind(question)
        return question


# Kalshi's trademark disclaimer names Kalshi beside settlement payouts such as
# "resolve to $0.50", which the blind detector reads as a quote. The span after
# "connected with" excludes digits, periods, newlines and pipes, so this can
# never remove a number or reach past the one sentence.
_TRADEMARK_DISCLAIMER = re.compile(
    r"Kalshi is not affiliated, associated, authorized, endorsed by, or in any way "
    r"officially connected with [^.\n|0-9]{1,120}\."
)


def strip_rules_boilerplate(rules: str) -> str:
    """Remove the trademark disclaimer from a market's own rules text."""
    return _TRADEMARK_DISCLAIMER.sub("", rules).strip()


def _proposition(market: KalshiMarket) -> str:
    """Name the Yes outcome when the title alone does not identify the leg."""
    if market.subtitle:
        return market.subtitle
    outcome = market.yes_sub_title
    if outcome is None or market.title.casefold().startswith(outcome.casefold()):
        return market.title
    return f"{market.title}: {outcome}"


def _domain_tags(category: str | None) -> set[str]:
    return {tag for tag in (category or "").lower().replace("/", " ").split() if tag}
