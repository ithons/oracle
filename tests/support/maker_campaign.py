"""A paper campaign whose only portfolio is the mentions maker, on an in-memory store."""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.session import create_schema, create_session_factory
from oracle.persistence.trading_repositories import TradingRuntimeRepository
from oracle.trading.schemas import (
    AccountEnvironment,
    CampaignMandate,
    ForecastMode,
    MakerRules,
    OperatingModes,
    ProviderLimits,
    RiskCaps,
    StrategyId,
    StrategyRules,
    TradingMode,
    hash_model,
)
from oracle.venue.kalshi.rest import KalshiClient
from tests.support.mention_fixtures import BASE_URL, RecordedMentions

BANKROLL = 1_000_000_000


def store() -> sessionmaker[Session]:
    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    create_schema(engine)
    return create_session_factory(engine)


def maker_mandate(
    now: datetime,
    *,
    rules: MakerRules | None = None,
    bankroll: int = BANKROLL,
    strategies: tuple[StrategyId, ...] = (StrategyId.MENTIONS_MAKER,),
    risk_caps: RiskCaps | None = None,
) -> CampaignMandate:
    zero = ProviderLimits.model_validate(dict.fromkeys(ProviderLimits.model_fields, 0))
    draft = CampaignMandate.model_construct(
        id="maker-campaign-1",
        version=1,
        created_at=now - timedelta(hours=2),
        starts_at=now - timedelta(hours=1),
        expires_at=now + timedelta(days=30),
        bankroll_microdollars=bankroll,
        strategies=strategies,
        provider_limits=zero,
        risk_caps=risk_caps or RiskCaps(),
        strategy_rules=StrategyRules(),
        maker_rules=rules or MakerRules(max_quoted_markets=6),
        forecast_config_hash="a" * 64,
        rate_card_hash="b" * 64,
        mandate_hash="0" * 64,
    )
    return CampaignMandate.model_validate(
        {**draft.model_dump(), "mandate_hash": hash_model(draft, "mandate_hash")}
    )


def start(factory: sessionmaker[Session], mandate: CampaignMandate) -> None:
    with factory.begin() as session:
        CampaignMandateRepository(session).save(mandate)
        repository = TradingRuntimeRepository(session)
        runtime = repository.get_or_create()
        repository.set_modes(
            OperatingModes(
                forecast_mode=ForecastMode.PROVIDER_BACKED,
                trading_mode=TradingMode.PAPER,
                account_environment=AccountEnvironment.NONE,
            ),
            expected_version=runtime.version,
        )


class Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def recorded_client(recorded: RecordedMentions) -> KalshiClient:
    return KalshiClient(BASE_URL, transport=recorded.transport, retry_delay_seconds=0)
