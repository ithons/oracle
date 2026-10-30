"""The favorite baseline's own candidates: buys straight from each scan, with no forecast.

The forecast selector ranks markets by the edge a forecast can find and drops YES mids
above 0.85, so the favorite band almost never reaches a forecast. These buys use no
forecast slot, no provider reservation and no provider call, only public market data.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol

from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
from oracle.persistence.models import FavoriteScanSignalRow
from oracle.persistence.universe_repositories import UniverseRepository
from oracle.services.campaign_decisions import (
    CampaignDecision,
    FeeMetadataClient,
    resolve_fee_policy,
)
from oracle.services.universe import UniverseScanResult, scan_favorite_rules
from oracle.trading.schemas import AlphaSignal, CampaignMandate, StrategyRules
from oracle.trading.signals import materialize_favorite_signal
from oracle.trading.universe import RankedCandidate, ask_units, select_diverse_candidates
from oracle.venue.kalshi.fees import UnsupportedFeePolicyError, taker_trade_fee_microdollars

logger = logging.getLogger(__name__)


class SignalDecider(Protocol):
    async def decide_signal(
        self, *, mandate: CampaignMandate, signal: AlphaSignal
    ) -> CampaignDecision | None: ...


class DecisionExecutor(Protocol):
    async def execute(self, decision: CampaignDecision) -> object: ...


class FavoriteScanTrader:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: FeeMetadataClient,
        decision_service: SignalDecider,
        paper_executor: DecisionExecutor,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._decisions = decision_service
        self._paper = paper_executor
        self._clock = clock

    async def trade(self, mandate: CampaignMandate, scan: UniverseScanResult) -> tuple[str, ...]:
        """Buy up to the day's remaining favorite picks from one scan; returns their signals.

        A pick is stored once it is decided, so a decision that fails leaves the market free
        for a later scan, and a stored pick is never bought again by this path.
        """
        rules = scan_favorite_rules(mandate)
        if rules is None or scan.funnel is None:
            return ()
        now = self._clock()
        failures: list[Exception] = []
        traded: list[str] = []
        chosen = self._choose(mandate, rules, scan.funnel.favorite_candidates, now)
        for ordinal, candidate in enumerate(chosen):
            # Plan and risk ids hash the signal time, not the signal: two picks of one tick
            # whose books both emptied would otherwise share one plan and one risk decision.
            at = now + timedelta(microseconds=ordinal)
            try:
                signal = await self._signal(mandate, rules, scan.scan_id, candidate, at)
                if signal is None:
                    continue
                self._save_contract(candidate)
                decision = await self._decisions.decide_signal(mandate=mandate, signal=signal)
                self._record(signal, scan.scan_id, candidate)
                traded.append(signal.id)
                if decision is not None and decision.intent is not None:
                    await self._paper.execute(decision)
            except Exception as exc:
                logger.exception("favorite scan buy of %s failed", candidate.market.ticker)
                failures.append(exc)
        if failures:
            raise failures[0]
        return tuple(traded)

    def _choose(
        self,
        mandate: CampaignMandate,
        rules: StrategyRules,
        candidates: tuple[RankedCandidate, ...],
        now: datetime,
    ) -> tuple[RankedCandidate, ...]:
        if rules.favorite_markets_per_day is None:
            return ()
        day = now.astimezone(UTC)
        day_start = datetime(day.year, day.month, day.day, tzinfo=UTC)
        with self._session_factory() as session:
            _, job_tickers, job_events = UniverseRepository(session).scheduled_keys(mandate.id)
            picks = session.execute(
                select(FavoriteScanSignalRow.ticker, FavoriteScanSignalRow.event_ticker).where(
                    FavoriteScanSignalRow.mandate_id == mandate.id
                )
            ).all()
            picked_today = session.scalar(
                select(func.count())
                .select_from(FavoriteScanSignalRow)
                .where(
                    FavoriteScanSignalRow.mandate_id == mandate.id,
                    FavoriteScanSignalRow.created_at >= day_start,
                )
            )
        remaining = rules.favorite_markets_per_day - int(picked_today or 0)
        if remaining <= 0:
            return ()
        # A forecast market already gets the baseline's per-forecast buy, and markets of one
        # event are near-duplicate bets, so neither is picked again.
        taken_tickers = job_tickers | {str(ticker) for ticker, _ in picks}
        taken_events = job_events | {str(event) for _, event in picks}
        fresh = tuple(
            candidate for candidate in candidates if candidate.market.ticker not in taken_tickers
        )
        return select_diverse_candidates(fresh, limit=remaining, taken_events=taken_events)

    async def _signal(
        self,
        mandate: CampaignMandate,
        rules: StrategyRules,
        scan_id: str,
        candidate: RankedCandidate,
        now: datetime,
    ) -> AlphaSignal | None:
        market = candidate.market
        yes_ask, no_ask = ask_units(market)
        if yes_ask is None or no_ask is None or market.event_ticker is None:
            return None
        try:
            policy = await resolve_fee_policy(self._market_client, market.event_ticker)
            multiplier = policy.taker_multiplier
        except UnsupportedFeePolicyError as exc:
            logger.warning("favorite scan skips %s: %s", market.ticker, exc)
            return None
        quote: dict[str, JsonValue] = {
            "ticker": market.ticker,
            "scan": scan_id,
            "observed_at": now.isoformat(),
            "yes_ask_units": yes_ask,
            "no_ask_units": no_ask,
        }
        # A scan signal names its scan where a forecast signal names its run.
        return materialize_favorite_signal(
            mandate_id=mandate.id,
            run_id=scan_id,
            contract_version_id=candidate.contract.id,
            quote_reference=sha256_json(quote),
            yes_price_units=yes_ask,
            no_price_units=no_ask,
            yes_fee_microdollars=taker_trade_fee_microdollars(yes_ask, 100, multiplier),
            no_fee_microdollars=taker_trade_fee_microdollars(no_ask, 100, multiplier),
            created_at=now,
            rules=rules,
        )

    def _save_contract(self, candidate: RankedCandidate) -> None:
        with self._session_factory.begin() as session:
            UniverseRepository(session).save_contract(candidate.contract)

    def _record(self, signal: AlphaSignal, scan_id: str, candidate: RankedCandidate) -> None:
        with self._session_factory.begin() as session:
            if session.get(FavoriteScanSignalRow, signal.id) is not None:
                return
            session.add(
                FavoriteScanSignalRow(
                    id=signal.id,
                    mandate_id=signal.mandate_id,
                    scan_id=scan_id,
                    contract_version_id=signal.contract_version_id,
                    ticker=candidate.market.ticker,
                    event_ticker=str(candidate.market.event_ticker),
                    side=signal.side.value,
                    limit_price_units=signal.limit_price_units,
                    fee_microdollars=signal.fee_microdollars,
                    created_at=signal.created_at,
                    signal_hash=signal.signal_hash,
                    payload=signal.model_dump(mode="json"),
                )
            )
