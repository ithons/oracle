from __future__ import annotations

from sqlalchemy.orm import Session

from oracle.persistence.models import ProviderRateCardRow
from oracle.providers.rate_cards import ProviderRateCard


class ProviderRateCardRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def add(self, card: ProviderRateCard) -> None:
        if self._session.get(ProviderRateCardRow, card.id) is not None:
            raise ValueError(f"provider rate card {card.id!r} already exists")
        self._session.add(
            ProviderRateCardRow(
                id=card.id,
                provider=card.provider,
                service=card.service,
                effective_at=card.effective_at,
                captured_at=card.captured_at,
                rate_card_hash=card.rate_card_hash,
                payload=card.model_dump(mode="json"),
            )
        )

    def get(self, card_id: str) -> ProviderRateCard | None:
        row = self._session.get(ProviderRateCardRow, card_id)
        return None if row is None else ProviderRateCard.model_validate(row.payload)
