from __future__ import annotations

from datetime import UTC, datetime

import pytest
from sqlalchemy import create_engine
from sqlalchemy.exc import DatabaseError
from sqlalchemy.orm import Session

from oracle.persistence.rate_cards import ProviderRateCardRepository
from oracle.persistence.session import create_schema
from oracle.providers.rate_cards import (
    ProviderRate,
    ProviderRateCard,
    ProviderRateUnit,
    build_rate_card,
)


def _card() -> ProviderRateCard:
    observed = datetime(2026, 8, 1, tzinfo=UTC)
    return build_rate_card(
        id="vertex-gemini-3.6-flash-standard-2026-08-01",
        provider="vertex",
        service="gemini-3.6-flash-standard",
        effective_at=observed,
        captured_at=observed,
        source_url="https://cloud.google.com/gemini-enterprise-agent-platform/generative-ai/pricing",
        rates=(
            ProviderRate(
                unit=ProviderRateUnit.INPUT_TOKEN,
                microdollars_per_million_units=1_500_000,
            ),
            ProviderRate(
                unit=ProviderRateUnit.OUTPUT_TOKEN,
                microdollars_per_million_units=7_500_000,
            ),
        ),
    )


def test_rate_cost_rounds_up_to_one_microdollar() -> None:
    rate = ProviderRate(
        unit=ProviderRateUnit.INPUT_TOKEN,
        microdollars_per_million_units=1_500_000,
    )
    assert rate.cost_microdollars(0) == 0
    assert rate.cost_microdollars(1) == 2
    assert rate.cost_microdollars(1_000_000) == 1_500_000


def test_rate_card_round_trips_and_is_append_only() -> None:
    engine = create_engine("sqlite+pysqlite:///:memory:")
    create_schema(engine)
    card = _card()
    with Session(engine) as session:
        repository = ProviderRateCardRepository(session)
        repository.add(card)
        session.commit()
        assert repository.get(card.id) == card

    for statement in (
        "UPDATE provider_rate_cards SET service = 'changed'",
        "DELETE FROM provider_rate_cards",
    ):
        with pytest.raises(DatabaseError, match="append-only"), engine.begin() as connection:
            connection.exec_driver_sql(statement)
