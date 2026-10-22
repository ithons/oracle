from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Final

from pydantic import Field, model_validator

from oracle.core.hashing import sha256_json
from oracle.core.types import OracleModel

GEMINI_PRICING_SOURCE_URL: Final = (
    "https://cloud.google.com/vertex-ai/generative-ai/pricing"
)
# Global-endpoint list prices for Gemini 3.6, 3.7 and 3.8 Flash. These are what
# Vertex bills; the introductory price is delivered as a credit back on net spend.
GEMINI_FLASH_LIST_INPUT_MICRODOLLARS_PER_MILLION: Final = 1_500_000
GEMINI_FLASH_LIST_OUTPUT_MICRODOLLARS_PER_MILLION: Final = 7_500_000
GEMINI_FLASH_INTRO_CREDIT_BASIS_POINTS: Final = 5_000
# "Through December 31, 2026": Google Cloud billing months close in US Pacific time.
GEMINI_FLASH_INTRO_CREDIT_ENDS_AT: Final = datetime(2027, 1, 1, 8, 0, tzinfo=UTC)

# Kept for callers that predate the 3.8 migration; the prices are unchanged.
GEMINI_36_FLASH_STANDARD_INPUT_MICRODOLLARS_PER_MILLION: Final = (
    GEMINI_FLASH_LIST_INPUT_MICRODOLLARS_PER_MILLION
)
GEMINI_36_FLASH_STANDARD_OUTPUT_MICRODOLLARS_PER_MILLION: Final = (
    GEMINI_FLASH_LIST_OUTPUT_MICRODOLLARS_PER_MILLION
)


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


class ProviderCreditWindow(OracleModel):
    """A promotional credit on billed spend, valid on [starts_at, ends_at)."""

    starts_at: datetime | None = None
    ends_at: datetime
    credit_basis_points: int = Field(ge=0, le=10_000)

    @model_validator(mode="after")
    def valid_window(self) -> ProviderCreditWindow:
        for moment in (self.starts_at, self.ends_at):
            if moment is not None and moment.utcoffset() is None:
                raise ValueError("credit window timestamps must be timezone-aware")
        if self.starts_at is not None and self.starts_at >= self.ends_at:
            raise ValueError("credit window must end after it starts")
        return self

    def covers(self, moment: datetime) -> bool:
        return (self.starts_at is None or self.starts_at <= moment) and moment < self.ends_at


class ProviderRateCard(OracleModel):
    id: str = Field(min_length=1, max_length=128)
    provider: str = Field(min_length=1, max_length=64)
    service: str = Field(min_length=1, max_length=128)
    effective_at: datetime
    captured_at: datetime
    source_url: str = Field(pattern=r"^https://")
    rates: tuple[ProviderRate, ...]
    credit_windows: tuple[ProviderCreditWindow, ...] = ()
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
        # Cards sealed before credit windows existed must keep their original hash.
        excluded = (
            {"rate_card_hash"} if self.credit_windows else {"rate_card_hash", "credit_windows"}
        )
        return sha256_json(self.model_dump(mode="json", exclude=excluded))

    def rate(self, unit: ProviderRateUnit) -> ProviderRate:
        for rate in self.rates:
            if rate.unit is unit:
                return rate
        raise ValueError(f"rate card has no {unit.value} rate")

    def credit_basis_points_at(self, moment: datetime) -> int:
        if moment.utcoffset() is None:
            raise ValueError("pricing time must be timezone-aware")
        return max(
            (
                window.credit_basis_points
                for window in self.credit_windows
                if window.covers(moment)
            ),
            default=0,
        )

    def cost_microdollars(self, usage: tuple[tuple[ProviderRateUnit, int], ...]) -> int:
        """Billed (gross) cost before any promotional credit."""

        return sum(self.rate(unit).cost_microdollars(units) for unit, units in usage)


def build_rate_card(
    *,
    id: str,
    provider: str,
    service: str,
    effective_at: datetime,
    captured_at: datetime,
    source_url: str,
    rates: tuple[ProviderRate, ...],
    credit_windows: tuple[ProviderCreditWindow, ...] = (),
) -> ProviderRateCard:
    candidate = ProviderRateCard.model_construct(
        id=id,
        provider=provider,
        service=service,
        effective_at=effective_at,
        captured_at=captured_at,
        source_url=source_url,
        rates=rates,
        credit_windows=credit_windows,
        rate_card_hash="0" * 64,
    )
    payload = candidate.model_dump(mode="json")
    payload["rate_card_hash"] = candidate.computed_hash()
    return ProviderRateCard.model_validate(payload)


def gemini_flash_rate_card(*, model: str, captured_at: datetime) -> ProviderRateCard:
    """The billed list rates plus the published introductory credit window."""

    return build_rate_card(
        id=f"vertex-{model}-list-{captured_at.strftime('%Y%m%dT%H%M%SZ')}",
        provider="vertex",
        service=f"{model}-global",
        effective_at=captured_at,
        captured_at=captured_at,
        source_url=GEMINI_PRICING_SOURCE_URL,
        rates=_gemini_flash_list_rates(),
        credit_windows=(
            ProviderCreditWindow(
                ends_at=GEMINI_FLASH_INTRO_CREDIT_ENDS_AT,
                credit_basis_points=GEMINI_FLASH_INTRO_CREDIT_BASIS_POINTS,
            ),
        ),
    )


def gemini_flash_list_cost_microdollars(*, input_tokens: int, output_tokens: int) -> int:
    """Billed (gross) Gemini cost, which reservations and ceilings must bound."""

    input_rate, output_rate = _gemini_flash_list_rates()
    return input_rate.cost_microdollars(input_tokens) + output_rate.cost_microdollars(
        output_tokens
    )


gemini_36_flash_standard_cost_microdollars = gemini_flash_list_cost_microdollars


def _gemini_flash_list_rates() -> tuple[ProviderRate, ProviderRate]:
    return (
        ProviderRate(
            unit=ProviderRateUnit.INPUT_TOKEN,
            microdollars_per_million_units=GEMINI_FLASH_LIST_INPUT_MICRODOLLARS_PER_MILLION,
        ),
        ProviderRate(
            unit=ProviderRateUnit.OUTPUT_TOKEN,
            microdollars_per_million_units=GEMINI_FLASH_LIST_OUTPUT_MICRODOLLARS_PER_MILLION,
        ),
    )
