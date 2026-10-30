"""The mentions maker loop over recorded payloads, with request pacing switched off."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from sqlalchemy.orm import Session, sessionmaker

from oracle.marketdata.pacing import RequestPacer
from oracle.services.mentions_maker import MentionsMakerService
from oracle.venue.kalshi.rest import KalshiClient


def maker_service(
    factory: sessionmaker[Session],
    client: KalshiClient,
    clock: Callable[[], datetime],
) -> MentionsMakerService:
    return MentionsMakerService(
        session_factory=factory,
        market_client=client,
        clock=clock,
        pacer=RequestPacer(min_interval_seconds=0),
    )
