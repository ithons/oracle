from __future__ import annotations

import asyncio
import random
import re
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol, TypeVar, cast

from sqlalchemy.orm import Session, sessionmaker

from oracle.core.hashing import sha256_json
from oracle.core.types import JsonValue
from oracle.persistence.campaign_repositories import (
    CampaignBudgetExceededError,
    CampaignProviderBudgetRepository,
    ProviderBudgetEnvelope,
    mandate_forecast_envelope,
)
from oracle.persistence.models import ForecastJobSelectionRow
from oracle.persistence.universe_repositories import (
    PersistedUniverseDecision,
    UniverseRepository,
)
from oracle.services.preflight import expected_cost_per_forecast_microdollars
from oracle.trading.schemas import CampaignMandate, StrategyId, StrategyRules, UniverseRules
from oracle.trading.selection import SelectionContext
from oracle.trading.universe import (
    RankedCandidate,
    UniverseAssessment,
    UniverseReason,
    assess_market,
    build_contract_version,
    favorite_assessment,
    horizon_time,
    rule_exclusion,
    select_diverse_candidates,
    trade_cutoff,
)
from oracle.venue.kalshi.rest import (
    MAX_EVENT_PAGE,
    KalshiClientError,
    KalshiPageLimitError,
    enrich_market_payload,
    parse_kalshi_market,
)
from oracle.venue.kalshi.schemas import KalshiMarket, MarketStatus

T = TypeVar("T")
BlockingRunner = Callable[[Callable[[], T]], Awaitable[T]]

EXPANSION_BATCH_SIZE = 100
_INDEX_MAX_PAGES = 200
_EXPANSION_PAUSE_SECONDS = 0.05
_TICKER_DATE = re.compile(r"-(\d{2})([A-Z]{3})(\d{2})")
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")


class UniverseEventSource(Protocol):
    def iter_events(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        is_cancelled: Callable[[], bool] | None = None,
        max_pages: int = 200,
    ) -> AsyncIterator[dict[str, JsonValue]]: ...

    async def get_events_payload(
        self,
        *,
        status: str | None = None,
        series_ticker: str | None = None,
        tickers: tuple[str, ...] = (),
        min_close_ts: datetime | None = None,
        with_nested_markets: bool = False,
        limit: int | None = None,
        cursor: str | None = None,
    ) -> dict[str, JsonValue]: ...

    def remember_event(self, event: dict[str, JsonValue]) -> dict[str, JsonValue]: ...

    async def series_for_event(
        self,
        event: dict[str, JsonValue],
    ) -> dict[str, JsonValue] | None: ...


class EventHorizonCache:
    """Remembers when each expanded event next has a market inside a window.

    Lets repeated scans skip events whose markets all resolve after the
    mandate window without refetching their nested markets every time. Bounded,
    because the supervisor lives for the whole campaign and events keep listing.
    """

    def __init__(
        self,
        ttl: timedelta = timedelta(hours=6),
        max_entries: int = 20_000,
    ) -> None:
        if max_entries < 1:
            raise ValueError("event horizon cache must hold at least one entry")
        self._ttl = ttl
        self._max_entries = max_entries
        self._entries: dict[str, tuple[datetime, datetime | None]] = {}

    @property
    def size(self) -> int:
        # Not __len__: an empty cache would be falsy and `cache or default()` would drop it.
        return len(self._entries)

    def record(self, event_ticker: str, earliest: datetime | None, *, now: datetime) -> None:
        self._entries.pop(event_ticker, None)
        if len(self._entries) >= self._max_entries:
            self._entries = {
                ticker: entry for ticker, entry in self._entries.items() if entry[0] > now
            }
        while len(self._entries) >= self._max_entries:
            del self._entries[next(iter(self._entries))]
        self._entries[event_ticker] = (now + self._ttl, earliest)

    def lookup(self, event_ticker: str, *, now: datetime) -> tuple[bool, datetime | None]:
        entry = self._entries.get(event_ticker)
        if entry is None:
            return False, None
        if entry[0] <= now:
            del self._entries[event_ticker]
            return False, None
        return True, entry[1]


# The scan row keeps a bounded sample, never per-market rows: a full scan assesses thousands.
FUNNEL_SAMPLE_PER_REASON = 5
FUNNEL_SAMPLE_LIMIT = 40
FUNNEL_ELIGIBLE_SAMPLE = 25


@dataclass(frozen=True, slots=True)
class FunnelOutcome:
    """What scheduling did with the ranked candidates of one scan."""

    scheduled: tuple[RankedCandidate, ...] = ()
    already_scheduled: int = 0
    budget_exhausted: bool = False


@dataclass(frozen=True, slots=True)
class UniverseFunnel:
    event_counts: dict[str, int]
    market_counts: dict[str, int]
    candidates: tuple[RankedCandidate, ...]
    index_pages: int
    expansion_requests: int
    excluded_sample: tuple[dict[str, JsonValue], ...] = ()
    # Markets the favorite baseline may buy without a forecast; scheduling never reads them.
    favorite_candidates: tuple[RankedCandidate, ...] = ()

    def as_json(self, outcome: FunnelOutcome | None = None) -> dict[str, JsonValue]:
        outcome = outcome or FunnelOutcome()
        scheduled = {candidate.market.ticker for candidate in outcome.scheduled}
        eligible_sample = [
            _sample_entry(candidate, scheduled=candidate.market.ticker in scheduled)
            for candidate in self.candidates[:FUNNEL_ELIGIBLE_SAMPLE]
        ]
        eligible_sample.extend(
            _sample_entry(candidate, scheduled=True)
            for candidate in outcome.scheduled
            if candidate not in self.candidates[:FUNNEL_ELIGIBLE_SAMPLE]
        )
        return {
            "events": cast(JsonValue, dict(sorted(self.event_counts.items()))),
            "markets": cast(JsonValue, dict(sorted(self.market_counts.items()))),
            "observed": sum(self.market_counts.values()),
            "eligible": len(self.candidates),
            "favorite_eligible": len(self.favorite_candidates),
            "selected": [candidate.market.ticker for candidate in outcome.scheduled],
            "already_scheduled": outcome.already_scheduled,
            "budget_exhausted": outcome.budget_exhausted,
            "index_pages": self.index_pages,
            "expansion_requests": self.expansion_requests,
            "sample": cast(JsonValue, [*eligible_sample, *self.excluded_sample]),
        }


def _sample_entry(candidate: RankedCandidate, *, scheduled: bool) -> dict[str, JsonValue]:
    return {
        **_market_entry(candidate.market, candidate.assessment),
        "scheduled": scheduled,
    }


def _market_entry(market: KalshiMarket, assessment: UniverseAssessment) -> dict[str, JsonValue]:
    horizon = horizon_time(market)
    return {
        "ticker": market.ticker,
        "event_ticker": market.event_ticker,
        "category": market.category,
        "included": assessment.included,
        "reason_code": assessment.reason.value,
        "reason_detail": assessment.detail,
        "score_bps": assessment.score_bps,
        "horizon_time": horizon.isoformat() if horizon is not None else None,
        "scheduled": False,
    }


@dataclass(slots=True)
class _FunnelBuilder:
    events: Counter[str] = field(default_factory=Counter)
    markets: Counter[str] = field(default_factory=Counter)
    candidates: list[RankedCandidate] = field(default_factory=list)
    favorite_candidates: list[RankedCandidate] = field(default_factory=list)
    excluded_sample: list[dict[str, JsonValue]] = field(default_factory=list)
    index_events: int = 0
    expansion_requests: int = 0

    def sample_exclusion(self, market: KalshiMarket, assessment: UniverseAssessment) -> None:
        reason = assessment.reason.value
        if (
            len(self.excluded_sample) < FUNNEL_SAMPLE_LIMIT
            and self.markets[reason] <= FUNNEL_SAMPLE_PER_REASON
        ):
            self.excluded_sample.append(_market_entry(market, assessment))


async def collect_universe(
    source: UniverseEventSource,
    rules: UniverseRules,
    *,
    now: datetime,
    horizon_cache: EventHorizonCache | None = None,
    is_cancelled: Callable[[], bool] | None = None,
    entry_rules: StrategyRules | None = None,
    selection: SelectionContext | None = None,
    favorite_rules: StrategyRules | None = None,
) -> UniverseFunnel:
    """Rank eligible open markets without touching the database or providers.

    With ``favorite_rules`` it also collects the markets the favorite baseline may buy.
    """
    _require_aware(now)
    cache = horizon_cache or EventHorizonCache()
    builder = _FunnelBuilder()
    window = (
        now + timedelta(seconds=rules.min_close_seconds),
        now + timedelta(seconds=rules.max_close_seconds),
    )
    pending = await _indexed_events(source, rules, builder, window, cache, now, is_cancelled)
    expand = pending[: rules.max_expanded_events]
    builder.events["not_expanded"] += len(pending) - len(expand)
    for start in range(0, len(expand), EXPANSION_BATCH_SIZE):
        if is_cancelled is not None and is_cancelled():
            builder.events["not_expanded"] += len(expand) - start
            break
        batch = expand[start : start + EXPANSION_BATCH_SIZE]
        await _expand_batch(
            source,
            rules,
            builder,
            batch,
            cache,
            now,
            _Assessors(entry_rules, selection, favorite_rules),
        )
        await asyncio.sleep(_EXPANSION_PAUSE_SECONDS)
    ranked = sorted(
        builder.candidates,
        key=lambda candidate: (-(candidate.assessment.score_bps or 0), candidate.market.ticker),
    )
    return UniverseFunnel(
        event_counts=dict(builder.events),
        market_counts=dict(builder.markets),
        candidates=tuple(ranked),
        index_pages=max(1, -(-builder.index_events // MAX_EVENT_PAGE)),
        expansion_requests=builder.expansion_requests,
        excluded_sample=tuple(builder.excluded_sample),
        favorite_candidates=tuple(builder.favorite_candidates),
    )


async def _indexed_events(
    source: UniverseEventSource,
    rules: UniverseRules,
    builder: _FunnelBuilder,
    window: tuple[datetime, datetime],
    cache: EventHorizonCache,
    now: datetime,
    is_cancelled: Callable[[], bool] | None,
) -> list[str]:
    prioritized: list[tuple[int, int, str]] = []
    events = source.iter_events(
        status="open",
        min_close_ts=window[0],
        is_cancelled=is_cancelled,
        max_pages=_INDEX_MAX_PAGES,
    )
    try:
        async for event in events:
            _index_event(event, rules, builder, window, cache, now, prioritized)
    except KalshiPageLimitError:
        # Everything indexed so far is still ranked; the funnel records the cut.
        builder.events["index_truncated"] += 1
    return [ticker for _, _, ticker in sorted(prioritized)]


def _index_event(
    event: dict[str, JsonValue],
    rules: UniverseRules,
    builder: _FunnelBuilder,
    window: tuple[datetime, datetime],
    cache: EventHorizonCache,
    now: datetime,
    prioritized: list[tuple[int, int, str]],
) -> None:
    builder.index_events += 1
    builder.events["listed"] += 1
    ticker = event.get("event_ticker")
    if not isinstance(ticker, str) or not ticker:
        builder.events[UniverseReason.INVALID_PAYLOAD.value] += 1
        return
    excluded = rule_exclusion(
        category=_text(event.get("category")),
        series_ticker=_text(event.get("series_ticker")),
        rules=rules,
    )
    if excluded is not None:
        builder.events[excluded.reason.value] += 1
        return
    known, earliest = cache.lookup(ticker, now=now)
    if known and (earliest is None or earliest > window[1]):
        builder.events["known_out_of_window"] += 1
        return
    priority = 0 if known else _date_hint_priority(ticker, window)
    prioritized.append((priority, len(prioritized), ticker))


async def _expand_batch(
    source: UniverseEventSource,
    rules: UniverseRules,
    builder: _FunnelBuilder,
    batch: list[str],
    cache: EventHorizonCache,
    now: datetime,
    assessors: _Assessors,
) -> None:
    payload = await source.get_events_payload(
        tickers=tuple(batch),
        with_nested_markets=True,
        limit=len(batch),
    )
    builder.expansion_requests += 1
    events = payload.get("events")
    returned = events if isinstance(events, list) else []
    seen: set[str] = set()
    for event in returned:
        if not isinstance(event, dict):
            builder.events[UniverseReason.INVALID_PAYLOAD.value] += 1
            continue
        ticker = _text(event.get("event_ticker"))
        if ticker is not None:
            seen.add(ticker)
        await _assess_event(source, rules, builder, event, cache, now, assessors)
    builder.events["expanded"] += len(seen)
    builder.events["missing_from_expansion"] += len(set(batch) - seen)


async def _assess_event(
    source: UniverseEventSource,
    rules: UniverseRules,
    builder: _FunnelBuilder,
    event: dict[str, JsonValue],
    cache: EventHorizonCache,
    now: datetime,
    assessors: _Assessors,
) -> None:
    metadata = source.remember_event(event)
    series = await source.series_for_event(metadata)
    markets = event.get("markets")
    earliest: datetime | None = None
    for raw in markets if isinstance(markets, list) else []:
        if not isinstance(raw, dict):
            builder.markets[UniverseReason.INVALID_PAYLOAD.value] += 1
            continue
        enriched = enrich_market_payload(raw, metadata, series)
        try:
            market = parse_kalshi_market(cast(dict[str, Any], enriched))
        except (KalshiClientError, ValueError):
            builder.markets[UniverseReason.INVALID_PAYLOAD.value] += 1
            continue
        horizon = horizon_time(market)
        if market.status is MarketStatus.ACTIVE and horizon is not None:
            earliest = horizon if earliest is None else min(earliest, horizon)
        assessment = assess_market(
            market,
            now=now,
            rules=rules,
            entry_rules=assessors.entry_rules,
            selection=assessors.selection,
        )
        builder.markets[assessment.reason.value] += 1
        if assessment.included:
            contract = build_contract_version(market, observed_at=now)
            builder.candidates.append(RankedCandidate(market, contract, assessment))
        else:
            builder.sample_exclusion(market, assessment)
        _collect_favorite(builder, market, now=now, rules=rules, assessors=assessors)
    ticker = _text(event.get("event_ticker"))
    if ticker is not None:
        cache.record(ticker, earliest, now=now)


@dataclass(frozen=True, slots=True)
class _Assessors:
    entry_rules: StrategyRules | None
    selection: SelectionContext | None
    favorite_rules: StrategyRules | None = None


def _collect_favorite(
    builder: _FunnelBuilder,
    market: KalshiMarket,
    *,
    now: datetime,
    rules: UniverseRules,
    assessors: _Assessors,
) -> None:
    if assessors.favorite_rules is None:
        return
    assessment = favorite_assessment(
        market,
        now=now,
        rules=rules,
        entry_rules=assessors.favorite_rules,
        selection=assessors.selection,
    )
    if assessment is not None:
        contract = build_contract_version(market, observed_at=now)
        builder.favorite_candidates.append(RankedCandidate(market, contract, assessment))


def _date_hint_priority(event_ticker: str, window: tuple[datetime, datetime]) -> int:
    """Order unexpanded events by the date Kalshi embeds in most tickers (-26OCT22)."""
    match = _TICKER_DATE.search(event_ticker)
    if match is None or match.group(2) not in _MONTHS:
        return 2
    try:
        hinted = datetime(
            2000 + int(match.group(1)),
            _MONTHS.index(match.group(2)) + 1,
            int(match.group(3)),
            tzinfo=UTC,
        )
    except ValueError:
        return 2
    if window[0] - timedelta(days=1) <= hinted <= window[1] + timedelta(days=1):
        return 1
    return 3


def render_funnel_report(
    funnel: UniverseFunnel,
    *,
    rules: UniverseRules,
    now: datetime,
    top: int,
) -> str:
    """Human-readable dry-run summary: exclusion counts and the diverse top candidates."""
    lines = [
        f"universe dry run at {now.isoformat()} "
        f"(window {rules.min_close_seconds}s..{rules.max_close_seconds}s, "
        f"expansion budget {rules.max_expanded_events} events)",
        f"index pages {funnel.index_pages}, expansion requests {funnel.expansion_requests}",
        "events:",
        *_count_lines(funnel.event_counts),
        "markets:",
        *_count_lines(funnel.market_counts),
        f"eligible candidates: {len(funnel.candidates)}",
    ]
    for rank, candidate in enumerate(select_diverse_candidates(funnel.candidates, limit=top), 1):
        lines.append(f"{rank:>2}. {_candidate_line(candidate)}")
    return "\n".join(lines)


def _candidate_line(candidate: RankedCandidate) -> str:
    market = candidate.market
    horizon = horizon_time(market)
    snapshot = market.price_snapshot
    quote = (
        f"yes bid {snapshot.yes_bid} ask {snapshot.yes_ask}" if snapshot is not None else "no quote"
    )
    resolves = horizon.isoformat() if horizon is not None else "unknown"
    return (
        f"{market.ticker} [{market.category} / {market.series_ticker}] "
        f"score {candidate.assessment.score_bps} resolves {resolves} {quote} :: {market.title}"
    )


def _count_lines(counts: dict[str, int]) -> list[str]:
    return [
        f"  {reason:<28} {count}"
        for reason, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    ]


@dataclass(frozen=True, slots=True)
class UniverseScanResult:
    scan_id: str
    observed_count: int
    eligible_count: int
    scheduled_job_ids: tuple[str, ...]
    funnel: UniverseFunnel | None = None


class UniverseEngine:
    def __init__(
        self,
        *,
        session_factory: sessionmaker[Session],
        market_client: UniverseEventSource,
        per_forecast_budget: ProviderBudgetEnvelope,
        horizon_cache: EventHorizonCache | None = None,
        run_blocking: BlockingRunner[Any] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._market_client = market_client
        self._per_forecast_budget = per_forecast_budget
        self._horizon_cache = horizon_cache or EventHorizonCache()
        self._run_blocking = run_blocking or _default_runner(session_factory)

    async def scan(
        self,
        mandate: CampaignMandate,
        *,
        now: datetime,
        is_cancelled: Callable[[], bool] | None = None,
    ) -> UniverseScanResult:
        _require_aware(now)
        rules = mandate.universe_rules
        scan_id = f"scan_{sha256_json({'mandate': mandate.id, 'at': now.isoformat()})[:32]}"
        await self._run_blocking(lambda: self._start_scan(mandate, scan_id=scan_id, now=now))
        try:
            funnel = await collect_universe(
                self._market_client,
                rules,
                now=now,
                horizon_cache=self._horizon_cache,
                is_cancelled=is_cancelled,
                entry_rules=mandate.strategy_rules,
                selection=mandate_selection_context(mandate),
                favorite_rules=scan_favorite_rules(mandate),
            )
        except Exception:
            await self._run_blocking(lambda: self._fail_scan(scan_id, now=now))
            raise
        cancelled = is_cancelled is not None and is_cancelled()
        scheduled: tuple[str, ...] = await self._run_blocking(
            lambda: self._persist(
                mandate,
                scan_id=scan_id,
                now=now,
                funnel=funnel,
                cancelled=cancelled,
            )
        )
        return UniverseScanResult(
            scan_id=scan_id,
            observed_count=sum(funnel.market_counts.values()),
            eligible_count=len(funnel.candidates),
            scheduled_job_ids=scheduled,
            funnel=funnel,
        )

    def _start_scan(self, mandate: CampaignMandate, *, scan_id: str, now: datetime) -> None:
        rules = mandate.universe_rules
        with self._session_factory.begin() as session:
            UniverseRepository(session).start_scan(
                scan_id=scan_id,
                mandate_id=mandate.id,
                started_at=now,
                min_close_time=now + timedelta(seconds=rules.min_close_seconds),
                max_close_time=now + timedelta(seconds=rules.max_close_seconds),
            )

    def _fail_scan(self, scan_id: str, *, now: datetime) -> None:
        with self._session_factory.begin() as session:
            UniverseRepository(session).finish_scan(
                scan_id,
                completed_at=now,
                page_count=0,
                status="failed",
                error_code="market_listing_failed",
            )

    def _persist(
        self,
        mandate: CampaignMandate,
        *,
        scan_id: str,
        now: datetime,
        funnel: UniverseFunnel,
        cancelled: bool,
    ) -> tuple[str, ...]:
        rules = mandate.universe_rules
        with self._session_factory.begin() as session:
            repository = UniverseRepository(session)
            taken_contracts, job_tickers, job_events = repository.scheduled_keys(mandate.id)
            # A favorite scan pick already holds its market and event: a forecast there would
            # give the baseline a second, per-forecast bet on the same outcome.
            pick_tickers, pick_events = repository.favorite_pick_keys(mandate.id)
            taken_tickers = job_tickers | pick_tickers
            taken_events = job_events | pick_events
            fresh = tuple(
                candidate
                for candidate in funnel.candidates
                if candidate.contract.id not in taken_contracts
                and candidate.market.ticker not in taken_tickers
            )
            limit = (
                min(rules.max_daily_forecasts, mandate.provider_limits.max_daily_forecasts)
                if mandate.calls_providers
                else 0
            )
            slots = (
                ()
                if cancelled
                else select_with_exploration(
                    fresh,
                    limit=limit,
                    taken_events=taken_events,
                    share_bps=(
                        mandate.forecast_policy.exploration_share_bps
                        if mandate.forecast_policy is not None
                        else 0
                    ),
                    seed=exploration_seed(mandate.id, scan_id),
                )
            )
            selected = tuple(slot.candidate for slot in slots)
            scheduled = self._schedule(
                session,
                mandate,
                scan_id=scan_id,
                now=now,
                slots=slots,
                eligible_count=len(fresh),
            )
            outcome = FunnelOutcome(
                scheduled=selected[: len(scheduled)],
                already_scheduled=len(funnel.candidates) - len(fresh),
                budget_exhausted=len(scheduled) < len(selected),
            )
            repository.finish_scan(
                scan_id,
                completed_at=now,
                page_count=funnel.index_pages,
                status="cancelled" if cancelled else "completed",
                funnel=funnel.as_json(outcome),
            )
        return scheduled

    def _schedule(
        self,
        session: Session,
        mandate: CampaignMandate,
        *,
        scan_id: str,
        now: datetime,
        slots: tuple[SelectionSlot, ...],
        eligible_count: int,
    ) -> tuple[str, ...]:
        repository = UniverseRepository(session)
        budget_repository = CampaignProviderBudgetRepository(session)
        scheduled: list[str] = []
        for rank, slot in enumerate(slots, start=1):
            candidate = slot.candidate
            job_digest = sha256_json({"mandate": mandate.id, "contract": candidate.contract.id})
            job_id = f"job_{job_digest[:32]}"
            try:
                authority = budget_repository.reserve_forecast(
                    reservation_id=f"budget_{sha256_json({'job': job_id})[:32]}",
                    mandate=mandate,
                    job_id=job_id,
                    envelope=(
                        mandate_forecast_envelope(mandate)
                        if mandate.forecast_policy is not None
                        else self._per_forecast_budget
                    ),
                    now=now,
                )
            except CampaignBudgetExceededError:
                break
            contract = repository.save_contract(candidate.contract)
            repository.observe(
                scan_id=scan_id,
                ordinal=rank,
                ticker=candidate.market.ticker,
                observed_at=now,
                payload=candidate.market.raw,
                parse_error_code=None,
            )
            decision = PersistedUniverseDecision(
                id=f"decision_{sha256_json({'scan': scan_id, 'contract': contract.id})[:32]}",
                scan_id=scan_id,
                contract_version_id=contract.id,
                included=True,
                reason_code=candidate.assessment.reason.value,
                reason_detail=candidate.assessment.detail,
                score_bps=candidate.assessment.score_bps,
                decided_at=now,
            )
            repository.save_decision(decision)
            repository.schedule_job(
                job_id=job_id,
                mandate_id=mandate.id,
                scan_id=scan_id,
                decision_id=decision.id,
                contract_version_id=contract.id,
                provider_reservation_id=authority.reservation_id,
                scheduled_at=now,
                rank=rank,
                trade_cutoff_at=trade_cutoff(candidate.market),
            )
            if mandate.forecast_policy is not None:
                session.add(
                    ForecastJobSelectionRow(
                        job_id=job_id,
                        mandate_id=mandate.id,
                        selection_mode=slot.mode.value,
                        selection_seed=exploration_seed(mandate.id, scan_id),
                        eligible_count=eligible_count,
                        selected_at=now,
                    )
                )
                session.flush()
            scheduled.append(job_id)
        return tuple(scheduled)


class SelectionMode(StrEnum):
    RANKED = "ranked"
    EXPLORATION = "exploration"


@dataclass(frozen=True, slots=True)
class SelectionSlot:
    candidate: RankedCandidate
    mode: SelectionMode


def exploration_seed(mandate_id: str, scan_id: str) -> str:
    return sha256_json({"mandate": mandate_id, "scan": scan_id, "purpose": "exploration"})


def select_with_exploration(
    candidates: tuple[RankedCandidate, ...],
    *,
    limit: int,
    taken_events: frozenset[str],
    share_bps: int,
    seed: str,
) -> tuple[SelectionSlot, ...]:
    """Fill ``limit`` slots: a share drawn uniformly from eligible markets, the rest ranked.

    The uniform draw keeps the one-market-per-event rule but ignores the score, so the runs it
    produces measure what the ranked selector costs or gains. Exploration slots are spread
    evenly through the order, so a budget that runs out partway keeps the share.
    """
    explore_count = limit * share_bps // 10_000
    pool = [
        candidate
        for candidate in candidates
        if candidate.assessment.included and candidate.market.event_ticker not in taken_events
    ]
    rng = random.Random(seed)
    rng.shuffle(pool)
    explored: list[RankedCandidate] = []
    events = set(taken_events)
    for candidate in pool:
        if len(explored) == explore_count:
            break
        event = candidate.market.event_ticker
        if event is not None and event in events:
            continue
        explored.append(candidate)
        if event is not None:
            events.add(event)
    ranked = select_diverse_candidates(
        tuple(candidate for candidate in candidates if candidate not in explored),
        limit=limit - len(explored),
        taken_events=frozenset(events),
    )
    total = len(explored) + len(ranked)
    positions = {(2 * index + 1) * total // (2 * len(explored)) for index in range(len(explored))}
    explore_iter = iter(explored)
    ranked_iter = iter(ranked)
    slots = [
        SelectionSlot(next(explore_iter), SelectionMode.EXPLORATION)
        if position in positions
        else SelectionSlot(next(ranked_iter), SelectionMode.RANKED)
        for position in range(total)
    ]
    return tuple(slots)


def scan_favorite_rules(mandate: CampaignMandate) -> StrategyRules | None:
    """The rules under which the favorite baseline buys from scans; None when it does not."""
    rules = mandate.strategy_rules
    if (
        StrategyId.FAVORITE_BASELINE not in mandate.strategies
        or rules is None
        or rules.favorite_markets_per_day is None
    ):
        return None
    return rules


def mandate_selection_context(mandate: CampaignMandate) -> SelectionContext | None:
    """The expected-PnL ranking a mandate binds; legacy mandates keep the old score."""
    policy = mandate.forecast_policy
    if policy is None:
        return None
    return SelectionContext(
        selector=policy.selector,
        market_cap_microdollars=(
            mandate.bankroll_microdollars * mandate.risk_caps.max_market_exposure_bps // 10_000
        ),
        forecast_cost_microdollars=expected_cost_per_forecast_microdollars(policy.profile),
    )


def _default_runner(session_factory: sessionmaker[Session]) -> BlockingRunner[Any]:
    # An in-memory SQLite database exists per thread, so a worker thread would
    # see an empty schema; everything else keeps database work off the loop.
    bind = session_factory.kw.get("bind")
    url = getattr(bind, "url", None)
    if (
        url is not None
        and url.get_backend_name() == "sqlite"
        and url.database
        in {
            None,
            "",
            ":memory:",
        }
    ):
        return _run_inline
    return asyncio.to_thread


async def _run_inline[R](work: Callable[[], R]) -> R:
    return work()


def next_scan_time(now: datetime, *, interval_minutes: int = 15) -> datetime:
    _require_aware(now)
    if interval_minutes <= 0:
        raise ValueError("scan interval must be positive")
    return now.astimezone(UTC) + timedelta(minutes=interval_minutes)


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value.strip() else None


def _require_aware(value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("universe engine timestamps must include a UTC offset")
