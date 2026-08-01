from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import Field, model_validator

from oracle.core.hashing import sha256_json
from oracle.core.types import OracleModel

GEMINI_36_FLASH_STANDARD_INPUT_MICRODOLLARS_PER_MILLION = 1_500_000
GEMINI_36_FLASH_STANDARD_OUTPUT_MICRODOLLARS_PER_MILLION = 7_500_000


class ProviderRateUnit(StrEnum):
    INPUT_TOKEN = "input_token"
    OUTPUT_TOKEN = "output_token"
    CREDIT = "credit"


class ProviderRate(OracleModel):
    unit: ProviderRateUnit
    microdollars_per_million_units: int = Field(ge=0)

    def cost_microdollars(self, units: int) -> int:
        if units < 0:
            raise ValueError("provider usage cannot be negative")
        numerator = units * self.microdollars_per_million_units
        return (numerator + 999_999) // 1_000_000


class ProviderRateCard(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    provider: str = Field(min_length=1, max_length=64)
    service: str = Field(min_length=1, max_length=128)
    effective_at: datetime
    captured_at: datetime
    source_url: str = Field(pattern=r"^https://")
    rates: tuple[ProviderRate, ...]
    rate_card_hash: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def valid_card(self) -> ProviderRateCard:
        if self.effective_at.tzinfo is None or self.captured_at.tzinfo is None:
            raise ValueError("rate-card timestamps must be timezone-aware")
        if not self.rates or len({rate.unit for rate in self.rates}) != len(self.rates):
            raise ValueError("rate-card units must be nonempty and unique")
        if self.rate_card_hash != self.computed_hash():
            raise ValueError("rate-card hash does not match its immutable content")
        return self

    def computed_hash(self) -> str:
        return sha256_json(self.model_dump(mode="json", exclude={"rate_card_hash"}))

    def rate(self, unit: ProviderRateUnit) -> ProviderRate:
        for rate in self.rates:
            if rate.unit is unit:
                return rate
        raise ValueError(f"rate card has no {unit.value} rate")


def build_rate_card(
    *,
    id: str,
    provider: str,
    service: str,
    effective_at: datetime,
    captured_at: datetime,
    source_url: str,
    rates: tuple[ProviderRate, ...],
) -> ProviderRateCard:
    candidate = ProviderRateCard.model_construct(
        id=id,
        provider=provider,
        service=service,
        effective_at=effective_at,
        captured_at=captured_at,
        source_url=source_url,
        rates=rates,
        rate_card_hash="0" * 64,
    )
    payload = candidate.model_dump(mode="json")
    payload["rate_card_hash"] = candidate.computed_hash()
    return ProviderRateCard.model_validate(payload)


def gemini_36_flash_standard_cost_microdollars(
    *, input_tokens: int, output_tokens: int
) -> int:
    input_rate = ProviderRate(
        unit=ProviderRateUnit.INPUT_TOKEN,
        microdollars_per_million_units=(
            GEMINI_36_FLASH_STANDARD_INPUT_MICRODOLLARS_PER_MILLION
        ),
    )
    output_rate = ProviderRate(
        unit=ProviderRateUnit.OUTPUT_TOKEN,
        microdollars_per_million_units=(
            GEMINI_36_FLASH_STANDARD_OUTPUT_MICRODOLLARS_PER_MILLION
        ),
    )
    return input_rate.cost_microdollars(input_tokens) + output_rate.cost_microdollars(
        output_tokens
    )
