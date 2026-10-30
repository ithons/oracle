from __future__ import annotations

import asyncio
import threading
import time
import webbrowser
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
from typing import Annotated

import httpx
import typer
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from oracle.config import Settings, load_runtime_layout
from oracle.core.time import utc_now
from oracle.core.units import (
    microdollars_to_decimal_string,
    parse_price_units,
    price_to_decimal_string,
    quantity_to_decimal_string,
)
from oracle.forecasting.profile import ForecastProfile, ForecastStagePreset
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
)
from oracle.reporting.stats import InsufficientSample
from oracle.runtime_assets import (
    RuntimeAssetError,
    validated_frontend_dist_dir,
)
from oracle.services.campaign_mandates import (
    PILOT_TERMS,
    CampaignTerms,
    build_campaign_proposal,
    end_campaign,
    latest_mandate_id,
    start_campaign,
)
from oracle.services.campaign_markouts import MarkoutHorizon
from oracle.services.campaign_reporting import (
    RISK_VIOLATION_LABELS,
    MandateSummary,
    StrategyPnl,
    mandate_for_reporting,
    mandate_pnl,
    strategy_uses_llm,
)
from oracle.services.campaign_supervisor import build_campaign_supervisor
from oracle.services.maker_reporting import MakerStats, maker_stats
from oracle.services.readiness import ReadinessService
from oracle.services.universe import UniverseFunnel, collect_universe, render_funnel_report
from oracle.services.validation_reporting import (
    ALL_SELECTIONS,
    MarkoutDrift,
    RecentMoveSummary,
    markout_drift,
    recent_move_summary,
)
from oracle.trading.schemas import (
    ALL_STRATEGIES,
    ForecastPolicy,
    MakerRules,
    ResearchQualityFloor,
    StrategyId,
    StrategyRules,
    UniverseRules,
)
from oracle.venue.kalshi.budget import shared_request_budget
from oracle.venue.kalshi.candles import MID_FALLBACK_SPREAD_UNITS
from oracle.venue.kalshi.rest import KalshiClient, KalshiClientError
from oracle.workspace import RuntimeLayout

app = typer.Typer(no_args_is_help=True)
campaign_app = typer.Typer(no_args_is_help=True)
app.add_typer(campaign_app, name="campaign")

WorkspaceOption = Annotated[
    Path | None,
    typer.Option(
        "--workspace",
        file_okay=False,
        help="Workspace containing Oracle configuration and local state.",
    ),
]


@app.command()
def doctor(workspace: WorkspaceOption = None) -> None:
    layout = _load_cli_layout(workspace)
    report = ReadinessService(layout.settings).inspect(deep=True)
    for check in report.checks:
        typer.echo(f"{check.status.upper():4} {check.name}: {check.detail}")
    if not report.ready:
        raise typer.Exit(1)


def _serve_workbench(*, port: int, no_open: bool, workspace: Path | None) -> None:
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    try:
        frontend_dir = validated_frontend_dist_dir()
    except (OSError, RuntimeAssetError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    url = f"http://127.0.0.1:{port}"
    if not no_open:
        threading.Thread(
            target=_open_browser_when_ready,
            args=(url,),
            daemon=True,
            name="oracle-browser-launcher",
        ).start()
    typer.echo(f"Oracle supervisor: {url}")
    import uvicorn

    from oracle.api.app import create_app

    engine = create_db_engine(layout.settings.database.url)
    session_factory = create_session_factory(engine)
    campaign_supervisor = build_campaign_supervisor(
        settings=layout.settings,
        session_factory=session_factory,
    )
    try:
        uvicorn.run(
            create_app(
                session_factory=session_factory,
                runtime_layout=layout,
                frontend_dir=frontend_dir,
                campaign_supervisor=campaign_supervisor,
            ),
            host="127.0.0.1",
            port=port,
            reload=False,
            workers=1,
        )
    finally:
        engine.dispose()


@app.command("supervisor")
def supervisor(
    port: Annotated[
        int,
        typer.Option("--port", min=1024, max=65535, help="Loopback browser port."),
    ] = 8765,
    no_open: Annotated[
        bool,
        typer.Option("--no-open", help="Start the server without opening a browser."),
    ] = False,
    workspace: WorkspaceOption = None,
) -> None:
    """Run Oracle's persistent local supervisor and browser cockpit."""
    _serve_workbench(port=port, no_open=no_open, workspace=workspace)


@app.command("gui", hidden=True)
def gui(
    port: Annotated[int, typer.Option("--port", min=1024, max=65535)] = 8765,
    no_open: Annotated[bool, typer.Option("--no-open")] = False,
    workspace: WorkspaceOption = None,
) -> None:
    """Compatibility alias for the Oracle supervisor."""
    _serve_workbench(port=port, no_open=no_open, workspace=workspace)


@app.command("init-db")
def init_db(workspace: WorkspaceOption = None) -> None:
    """Create or migrate the configured database after an explicit request."""
    layout = _load_cli_layout(
        workspace,
        create_workspace=workspace is not None,
    )
    settings = layout.settings
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    with engine.connect() as connection:
        version = current_schema_version(connection)
    database = make_url(settings.database.url).database or settings.database.url
    engine.dispose()
    typer.echo(f"database ready: {database} (schema {version})")


@campaign_app.command("scan")
def scan_command(
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="Rank live Kalshi markets without writing anything."),
    ] = False,
    min_close_hours: Annotated[float | None, typer.Option("--min-close-hours", min=0)] = None,
    max_close_hours: Annotated[float | None, typer.Option("--max-close-hours", min=0)] = None,
    include_category: Annotated[list[str] | None, typer.Option("--include-category")] = None,
    exclude_category: Annotated[list[str] | None, typer.Option("--exclude-category")] = None,
    include_series: Annotated[list[str] | None, typer.Option("--include-series")] = None,
    exclude_series: Annotated[list[str] | None, typer.Option("--exclude-series")] = None,
    max_events: Annotated[int | None, typer.Option("--max-events", min=1)] = None,
    top: Annotated[int, typer.Option("--top", min=1)] = 10,
    workspace: WorkspaceOption = None,
) -> None:
    """Run the universe filter against the live public Kalshi API (no database, no providers)."""
    if not dry_run:
        raise typer.BadParameter(
            "only --dry-run is supported; persisted scans run inside the supervisor"
        )
    layout = _load_cli_layout(workspace)
    defaults = UniverseRules()
    try:
        rules = UniverseRules(
            min_close_seconds=_seconds(min_close_hours, defaults.min_close_seconds),
            max_close_seconds=_seconds(max_close_hours, defaults.max_close_seconds),
            include_categories=tuple(include_category or ()),
            exclude_categories=tuple(exclude_category or ()),
            include_series=tuple(include_series or ()),
            exclude_series=tuple(exclude_series or ()),
            max_expanded_events=max_events or defaults.max_expanded_events,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    now = utc_now()
    try:
        funnel = asyncio.run(_dry_run_funnel(layout.settings, rules, now))
    except KalshiClientError as exc:
        typer.echo(f"Kalshi request failed: {exc}", err=True)
        raise typer.Exit(1) from exc
    typer.echo(render_funnel_report(funnel, rules=rules, now=now, top=top))


async def _dry_run_funnel(
    settings: Settings,
    rules: UniverseRules,
    now: datetime,
) -> UniverseFunnel:
    async with KalshiClient(
        settings.kalshi.base_url,
        timeout_seconds=settings.kalshi.timeout_seconds,
        request_budget=shared_request_budget(settings.kalshi.requests_per_second),
    ) as client:
        return await collect_universe(client, rules, now=now, entry_rules=StrategyRules.current())


def _seconds(hours: float | None, default: int) -> int:
    return default if hours is None else round(hours * 3_600)


ForecastsPerDayOption = Annotated[
    int,
    typer.Option("--forecasts-per-day", min=1, help="Forecast cap per UTC day."),
]
DaysOption = Annotated[int, typer.Option("--days", min=1, help="Campaign length in days.")]
BankrollOption = Annotated[
    str,
    typer.Option("--bankroll-per-strategy", help="Simulated USD bankroll per strategy."),
]
QualityOption = Annotated[
    ResearchQualityFloor,
    typer.Option(
        "--min-research-quality",
        case_sensitive=False,
        help="Lowest research quality allowed to trade.",
    ),
]
MinCloseOption = Annotated[float | None, typer.Option("--min-close-hours", min=0)]
MaxCloseOption = Annotated[float | None, typer.Option("--max-close-hours", min=0)]
IncludeCategoryOption = Annotated[list[str] | None, typer.Option("--include-category")]
ExcludeCategoryOption = Annotated[list[str] | None, typer.Option("--exclude-category")]
IncludeSeriesOption = Annotated[list[str] | None, typer.Option("--include-series")]
ExcludeSeriesOption = Annotated[list[str] | None, typer.Option("--exclude-series")]
MaxEventsOption = Annotated[int | None, typer.Option("--max-events", min=1)]
ApproveOption = Annotated[
    str,
    typer.Option("--approve", help="Approval token from `oracle campaign report`."),
]
StrategyOption = Annotated[
    list[StrategyId] | None,
    typer.Option(
        "--strategy",
        case_sensitive=False,
        help=(
            "Strategy portfolio to fund; repeat for several. Defaults to the four forecast "
            "strategies; mentions_maker is opt-in."
        ),
    ),
]
BlendWeightOption = Annotated[
    str | None,
    typer.Option("--blend-llm-weight", help="LLM share of the market blend, e.g. 1/3 or 0.25."),
]
FavoriteMinOption = Annotated[
    str | None, typer.Option("--favorite-min-price", help="Favorite baseline minimum ask, USD.")
]
FavoriteMaxOption = Annotated[
    str | None, typer.Option("--favorite-max-price", help="Favorite baseline maximum ask, USD.")
]
FavoriteMarketsOption = Annotated[
    int | None,
    typer.Option(
        "--favorite-markets-per-day",
        min=1,
        max=96,
        help="Markets the favorite baseline buys a UTC day straight from scans, no forecast.",
    ),
]
MinEntryOption = Annotated[
    str | None, typer.Option("--min-entry-price", help="Lowest price any strategy buys, USD.")
]
MaxEntryOption = Annotated[
    str | None, typer.Option("--max-entry-price", help="Highest price any strategy buys, USD.")
]
MaxSpreadOption = Annotated[
    str | None,
    typer.Option("--max-entry-spread", help="Widest YES spread any taker entry accepts, USD."),
]
MoveThresholdOption = Annotated[
    str | None,
    typer.Option(
        "--recent-move-threshold",
        help="Smallest 1-6h move, USD, an LLM buy may not fade unless forecast after it.",
    ),
]
AgentCountOption = Annotated[
    int | None,
    typer.Option("--agent-count", min=1, help="Forecasters per run; defaults to agents.toml."),
]
StagesOption = Annotated[
    ForecastStagePreset | None,
    typer.Option(
        "--forecast-stages",
        case_sensitive=False,
        help="full, or lean (skips critique, blind revision and market-aware revision).",
    ),
]
NoTriageOption = Annotated[
    bool, typer.Option("--no-triage", help="Skip the one-call triage before each forecast.")
]
ExplorationOption = Annotated[
    str | None,
    typer.Option(
        "--exploration-share",
        help="Share of daily forecast slots picked at random among eligible markets, e.g. 0.2.",
    ),
]
MaxDailyTriageOption = Annotated[
    int | None,
    typer.Option(
        "--max-daily-triage",
        min=1,
        help="Triage calls per UTC day, rejected or not; defaults to 3x forecasts per day.",
    ),
]
MakerShrinkOption = Annotated[
    str | None,
    typer.Option("--maker-fair-shrink", help="Mentions maker fair value below mid, USD."),
]
MakerEdgeOption = Annotated[
    str | None,
    typer.Option("--maker-min-edge", help="Mentions maker minimum edge over fair, USD."),
]
MakerLeadOption = Annotated[
    int | None,
    typer.Option(
        "--maker-cancel-lead-minutes", min=1, help="Minutes before an event every quote leaves."
    ),
]
MakerEventCapOption = Annotated[
    int | None,
    typer.Option(
        "--maker-event-cap-bps", min=1, max=10_000, help="Mentions maker cap per event, bps."
    ),
]
MakerKillContractsOption = Annotated[
    int | None, typer.Option("--maker-kill-min-contracts", min=1, help="Kill rule sample size.")
]
MakerKillEventsOption = Annotated[
    int | None, typer.Option("--maker-kill-min-events", min=1, help="Kill rule event count.")
]
MakerKillMarginOption = Annotated[
    str | None,
    typer.Option("--maker-kill-margin", help="Kill when YES rate >= fill price less this, USD."),
]


@campaign_app.command("report")
def report_campaign(
    forecasts_per_day: ForecastsPerDayOption = 10,
    days: DaysOption = 14,
    bankroll_per_strategy: BankrollOption = "1000",
    min_research_quality: QualityOption = ResearchQualityFloor.PASS,
    min_close_hours: MinCloseOption = None,
    max_close_hours: MaxCloseOption = None,
    include_category: IncludeCategoryOption = None,
    exclude_category: ExcludeCategoryOption = None,
    include_series: IncludeSeriesOption = None,
    exclude_series: ExcludeSeriesOption = None,
    max_events: MaxEventsOption = None,
    strategy: StrategyOption = None,
    blend_llm_weight: BlendWeightOption = None,
    favorite_min_price: FavoriteMinOption = None,
    favorite_max_price: FavoriteMaxOption = None,
    favorite_markets_per_day: FavoriteMarketsOption = None,
    min_entry_price: MinEntryOption = None,
    max_entry_price: MaxEntryOption = None,
    max_entry_spread: MaxSpreadOption = None,
    recent_move_threshold: MoveThresholdOption = None,
    agent_count: AgentCountOption = None,
    forecast_stages: StagesOption = None,
    no_triage: NoTriageOption = False,
    exploration_share: ExplorationOption = None,
    max_daily_triage: MaxDailyTriageOption = None,
    maker_fair_shrink: MakerShrinkOption = None,
    maker_min_edge: MakerEdgeOption = None,
    maker_cancel_lead_minutes: MakerLeadOption = None,
    maker_event_cap_bps: MakerEventCapOption = None,
    maker_kill_min_contracts: MakerKillContractsOption = None,
    maker_kill_min_events: MakerKillEventsOption = None,
    maker_kill_margin: MakerKillMarginOption = None,
    workspace: WorkspaceOption = None,
) -> None:
    """Print a paper campaign mandate, its expected cost and ceiling, and an approval token."""
    terms = _campaign_terms(
        forecasts_per_day,
        days,
        bankroll_per_strategy,
        min_research_quality,
        _universe_rules(
            min_close_hours,
            max_close_hours,
            include_category,
            exclude_category,
            include_series,
            exclude_series,
            max_events,
        ),
        tuple(strategy) if strategy else ALL_STRATEGIES,
        _strategy_rules(
            blend_llm_weight,
            favorite_min_price,
            favorite_max_price,
            min_entry_price,
            max_entry_price,
            max_entry_spread,
            recent_move_threshold,
            favorite_markets_per_day,
        ),
        _forecast_policy(
            agent_count, forecast_stages, no_triage, exploration_share, max_daily_triage
        ),
        _maker_rules(
            maker_fair_shrink,
            maker_min_edge,
            maker_cancel_lead_minutes,
            maker_event_cap_bps,
            maker_kill_min_contracts,
            maker_kill_min_events,
            maker_kill_margin,
        ),
    )
    _print_campaign_report(terms, workspace)


@campaign_app.command("start")
def start_campaign_command(
    approve: ApproveOption,
    forecasts_per_day: ForecastsPerDayOption = 10,
    days: DaysOption = 14,
    bankroll_per_strategy: BankrollOption = "1000",
    min_research_quality: QualityOption = ResearchQualityFloor.PASS,
    min_close_hours: MinCloseOption = None,
    max_close_hours: MaxCloseOption = None,
    include_category: IncludeCategoryOption = None,
    exclude_category: ExcludeCategoryOption = None,
    include_series: IncludeSeriesOption = None,
    exclude_series: ExcludeSeriesOption = None,
    max_events: MaxEventsOption = None,
    strategy: StrategyOption = None,
    blend_llm_weight: BlendWeightOption = None,
    favorite_min_price: FavoriteMinOption = None,
    favorite_max_price: FavoriteMaxOption = None,
    favorite_markets_per_day: FavoriteMarketsOption = None,
    min_entry_price: MinEntryOption = None,
    max_entry_price: MaxEntryOption = None,
    max_entry_spread: MaxSpreadOption = None,
    recent_move_threshold: MoveThresholdOption = None,
    agent_count: AgentCountOption = None,
    forecast_stages: StagesOption = None,
    no_triage: NoTriageOption = False,
    exploration_share: ExplorationOption = None,
    max_daily_triage: MaxDailyTriageOption = None,
    maker_fair_shrink: MakerShrinkOption = None,
    maker_min_edge: MakerEdgeOption = None,
    maker_cancel_lead_minutes: MakerLeadOption = None,
    maker_event_cap_bps: MakerEventCapOption = None,
    maker_kill_min_contracts: MakerKillContractsOption = None,
    maker_kill_min_events: MakerKillEventsOption = None,
    maker_kill_margin: MakerKillMarginOption = None,
    workspace: WorkspaceOption = None,
) -> None:
    """Start the approved paper campaign; the flags must match the report exactly."""
    terms = _campaign_terms(
        forecasts_per_day,
        days,
        bankroll_per_strategy,
        min_research_quality,
        _universe_rules(
            min_close_hours,
            max_close_hours,
            include_category,
            exclude_category,
            include_series,
            exclude_series,
            max_events,
        ),
        tuple(strategy) if strategy else ALL_STRATEGIES,
        _strategy_rules(
            blend_llm_weight,
            favorite_min_price,
            favorite_max_price,
            min_entry_price,
            max_entry_price,
            max_entry_spread,
            recent_move_threshold,
            favorite_markets_per_day,
        ),
        _forecast_policy(
            agent_count, forecast_stages, no_triage, exploration_share, max_daily_triage
        ),
        _maker_rules(
            maker_fair_shrink,
            maker_min_edge,
            maker_cancel_lead_minutes,
            maker_event_cap_bps,
            maker_kill_min_contracts,
            maker_kill_min_events,
            maker_kill_margin,
        ),
    )
    _start_campaign(terms, approve, workspace)


@campaign_app.command("end")
def end_campaign_command(workspace: WorkspaceOption = None) -> None:
    """Stop new scans, forecasts and trades; open positions keep settling."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    try:
        ending = end_campaign(session_factory=create_session_factory(engine), now=utc_now())
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    if ending.mandate_id is None:
        typer.echo("no active campaign mandate; trading is disabled")
        return
    typer.echo(
        f"campaign ended: {ending.mandate_id} at {_iso(ending.ended_at)}; no new campaign "
        "work will start. Keep `oracle supervisor` running until every position settles."
    )


@campaign_app.command("report-pnl")
def report_pnl_command(
    mandate: Annotated[
        str | None,
        typer.Option("--mandate", help="Mandate ID; defaults to the active or latest one."),
    ] = None,
    workspace: WorkspaceOption = None,
) -> None:
    """Print per-strategy paper PnL with fees and gross and net provider cost."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    now = utc_now()
    try:
        with create_session_factory(engine)() as session:
            summary = mandate_for_reporting(session, now=now, mandate_id=mandate)
            if summary is None:
                raise typer.BadParameter("no campaign mandate exists")
            report = campaign_pnl_text(session, summary, now=now)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    typer.echo(report)


def campaign_pnl_text(session: Session, summary: MandateSummary, *, now: datetime) -> str:
    """The report-pnl text; forecast validation prints only when a strategy reads forecasts."""
    maker = (
        maker_stats(session, summary.id)
        if StrategyId.MENTIONS_MAKER.value in summary.strategies
        else None
    )
    report = render_pnl_report(summary, mandate_pnl(session, summary), now=now, maker=maker)
    # Markout drift and the recent-move guard measure LLM forecasts; a rule-only campaign has none.
    if not any(strategy_uses_llm(strategy) for strategy in summary.strategies):
        return report
    validation = render_validation_report(
        markout_drift(session, summary.id), recent_move_summary(session, summary.id)
    )
    return f"{report}\n{validation}"


@campaign_app.command("report-pilot", hidden=True)
def report_pilot(workspace: WorkspaceOption = None) -> None:
    """Compatibility alias: report a 2-forecast, 1-day campaign."""
    _print_campaign_report(PILOT_TERMS, workspace)


@campaign_app.command("start-pilot", hidden=True)
def start_pilot_command(approve: ApproveOption, workspace: WorkspaceOption = None) -> None:
    """Compatibility alias: start the 2-forecast, 1-day campaign."""
    _start_campaign(PILOT_TERMS, approve, workspace)


@campaign_app.command("end-pilot", hidden=True)
def end_pilot_command(workspace: WorkspaceOption = None) -> None:
    """Compatibility alias for `oracle campaign end`."""
    end_campaign_command(workspace)


def _print_campaign_report(terms: CampaignTerms, workspace: Path | None) -> None:
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    try:
        with create_session_factory(engine)() as session:
            previous = latest_mandate_id(session)
        proposal = build_campaign_proposal(
            layout.settings, terms, now=utc_now(), previous_mandate_id=previous
        )
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    typer.echo(proposal.report)


def _start_campaign(terms: CampaignTerms, approve: str, workspace: Path | None) -> None:
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    try:
        mandate = start_campaign(
            settings=layout.settings,
            session_factory=create_session_factory(engine),
            terms=terms,
            approval_token=approve,
            now=utc_now(),
        )
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    typer.echo(
        f"campaign ready: {mandate.id} expires {mandate.expires_at.isoformat()}; "
        "run `oracle supervisor`"
    )


def _campaign_terms(
    forecasts_per_day: int,
    days: int,
    bankroll_per_strategy: str,
    min_research_quality: ResearchQualityFloor,
    rules: UniverseRules,
    strategies: tuple[StrategyId, ...] = ALL_STRATEGIES,
    strategy_rules: StrategyRules | None = None,
    forecast_policy: ForecastPolicy | None = None,
    maker_rules: MakerRules | None = None,
) -> CampaignTerms:
    try:
        return CampaignTerms(
            forecasts_per_day=forecasts_per_day,
            days=days,
            bankroll_per_strategy_microdollars=_usd_microdollars(bankroll_per_strategy),
            min_research_quality=min_research_quality,
            universe_rules=rules,
            strategies=strategies,
            strategy_rules=strategy_rules or StrategyRules.current(),
            forecast_policy=forecast_policy,
            maker_rules=maker_rules or MakerRules(),
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _strategy_rules(
    blend_llm_weight: str | None,
    favorite_min_price: str | None,
    favorite_max_price: str | None,
    min_entry_price: str | None,
    max_entry_price: str | None,
    max_entry_spread: str | None = None,
    recent_move_threshold: str | None = None,
    favorite_markets_per_day: int | None = None,
) -> StrategyRules:
    defaults = StrategyRules.current()
    weight = _blend_weight(blend_llm_weight) if blend_llm_weight is not None else None
    try:
        return StrategyRules(
            blend_llm_weight_numerator=(
                weight.numerator if weight is not None else defaults.blend_llm_weight_numerator
            ),
            blend_llm_weight_denominator=(
                weight.denominator if weight is not None else defaults.blend_llm_weight_denominator
            ),
            favorite_min_price_units=_price_units(
                favorite_min_price, defaults.favorite_min_price_units
            ),
            favorite_max_price_units=_price_units(
                favorite_max_price, defaults.favorite_max_price_units
            ),
            min_entry_price_units=_price_units(min_entry_price, defaults.min_entry_price_units),
            max_entry_price_units=_price_units(max_entry_price, defaults.max_entry_price_units),
            max_entry_spread_units=_optional_price_units(
                max_entry_spread, defaults.max_entry_spread_units
            ),
            recent_move_threshold_units=_optional_price_units(
                recent_move_threshold, defaults.recent_move_threshold_units
            ),
            favorite_markets_per_day=favorite_markets_per_day or defaults.favorite_markets_per_day,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _optional_price_units(value: str | None, default: int | None) -> int | None:
    return default if value is None else _price_units(value, 0)


def _forecast_policy(
    agent_count: int | None,
    stages: ForecastStagePreset | None,
    no_triage: bool,
    exploration_share: str | None,
    max_daily_triage: int | None = None,
) -> ForecastPolicy | None:
    """None keeps the roster file's profile; any flag binds an explicit policy."""
    if (
        agent_count is None
        and stages is None
        and not no_triage
        and exploration_share is None
        and max_daily_triage is None
    ):
        return None
    defaults = ForecastProfile()
    try:
        profile = ForecastProfile.preset(
            stages or ForecastStagePreset.FULL,
            agent_count=agent_count or defaults.agent_count,
            triage=not no_triage,
        )
        share = ForecastPolicy().exploration_share_bps
        if exploration_share is not None:
            share = _share_bps(exploration_share)
        return ForecastPolicy(
            profile=profile, exploration_share_bps=share, max_daily_triage_calls=max_daily_triage
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _maker_rules(
    fair_shrink: str | None,
    min_edge: str | None,
    cancel_lead_minutes: int | None,
    event_cap_bps: int | None,
    kill_min_contracts: int | None,
    kill_min_events: int | None,
    kill_margin: str | None,
) -> MakerRules:
    defaults = MakerRules()
    try:
        return MakerRules(
            fair_shrink_units=_price_units(fair_shrink, defaults.fair_shrink_units),
            min_edge_units=_price_units(min_edge, defaults.min_edge_units),
            cancel_lead_minutes=cancel_lead_minutes or defaults.cancel_lead_minutes,
            max_event_exposure_bps=event_cap_bps or defaults.max_event_exposure_bps,
            kill_min_contracts=kill_min_contracts or defaults.kill_min_contracts,
            kill_min_events=kill_min_events or defaults.kill_min_events,
            kill_margin_units=_price_units(kill_margin, defaults.kill_margin_units),
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _share_bps(value: str) -> int:
    try:
        share = Decimal(value.strip())
    except InvalidOperation as exc:
        raise typer.BadParameter(f"invalid share {value!r}; use 0.2") from exc
    scaled = share * 10_000
    if not 0 <= share <= 1 or scaled != scaled.to_integral_value():
        raise typer.BadParameter("share must be within [0, 1] with at most 4 decimals")
    return int(scaled)


def _blend_weight(value: str) -> Fraction:
    try:
        weight = Fraction(value.strip())
    except (ValueError, ZeroDivisionError) as exc:
        raise typer.BadParameter(f"invalid blend weight {value!r}; use 1/3 or 0.25") from exc
    if not 0 <= weight <= 1 or weight.denominator > 10_000:
        raise typer.BadParameter("blend weight must be within [0, 1] with denominator <= 10000")
    return weight


def _price_units(value: str | None, default: int) -> int:
    if value is None:
        return default
    try:
        return parse_price_units(value.strip().removeprefix("$"))
    except ValueError as exc:
        raise typer.BadParameter(f"invalid price {value!r}: {exc}") from exc


def _universe_rules(
    min_close_hours: float | None,
    max_close_hours: float | None,
    include_category: list[str] | None,
    exclude_category: list[str] | None,
    include_series: list[str] | None,
    exclude_series: list[str] | None,
    max_events: int | None,
) -> UniverseRules:
    defaults = UniverseRules()
    try:
        return UniverseRules(
            min_close_seconds=_seconds(min_close_hours, defaults.min_close_seconds),
            max_close_seconds=_seconds(max_close_hours, defaults.max_close_seconds),
            include_categories=tuple(include_category or ()),
            exclude_categories=tuple(exclude_category or ()),
            include_series=tuple(include_series or ()),
            exclude_series=tuple(exclude_series or ()),
            max_expanded_events=max_events or defaults.max_expanded_events,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc


def _usd_microdollars(value: str) -> int:
    try:
        amount = Decimal(value.strip().removeprefix("$").replace(",", ""))
    except InvalidOperation as exc:
        raise typer.BadParameter(f"invalid USD amount {value!r}") from exc
    scaled = amount * 1_000_000
    if not amount.is_finite() or scaled != scaled.to_integral_value() or scaled <= 0:
        raise typer.BadParameter("bankroll must be a positive USD amount with at most 6 decimals")
    return int(scaled)


def render_pnl_report(
    mandate: MandateSummary,
    strategies: tuple[StrategyPnl, ...],
    *,
    now: datetime,
    maker: MakerStats | None = None,
) -> str:
    state = (
        "active"
        if mandate.active_at(now)
        else (f"ended {_iso(mandate.ended_at)}" if mandate.ended_at is not None else "expired")
    )
    lines = [
        f"Campaign {mandate.id} ({state}; {_iso(mandate.starts_at)} to {_iso(mandate.expires_at)})",
        f"As of {_iso(now)}. Money in USD.",
        _provider_note(strategies),
        "",
    ]
    rows: list[tuple[str, ...]] = [("", *(item.strategy for item in strategies))]
    for label, getter in _PNL_ROWS:
        rows.append((label, *(getter(item) for item in strategies)))
    widths = [max(len(row[index]) for row in rows) for index in range(len(rows[0]))]
    for row in rows:
        lines.append(
            "  ".join(
                cell.ljust(widths[index]) if index == 0 else cell.rjust(widths[index])
                for index, cell in enumerate(row)
            ).rstrip()
        )
    for item in strategies:
        if item.risk_violations:
            lines.append("")
            lines.append(f"{item.strategy} risk cuts and rejections:")
            for code, count in item.risk_violations:
                lines.append(f"  {RISK_VIOLATION_LABELS.get(code, code)} ({code}): {count}")
        if not item.by_quality:
            continue
        lines.append("")
        lines.append(f"{item.strategy} by research quality:")
        for quality in item.by_quality:
            lines.append(
                f"  {quality.research_quality:<8} open {quality.open_positions:>3}  settled "
                f"{quality.settled_positions:>3}  realized "
                f"{_money(quality.realized_microdollars):>12}  unrealized "
                f"{_money(quality.unrealized_microdollars):>12}  fees "
                f"{_money(quality.fees_microdollars):>10}"
            )
    if maker is not None:
        lines.extend(("", *render_maker_stats(maker)))
    return "\n".join(lines)


_MARKOUT_LABELS = {
    MarkoutHorizon.POST_1H: "+1h",
    MarkoutHorizon.POST_6H: "+6h",
    MarkoutHorizon.POST_24H: "+24h",
    MarkoutHorizon.CUTOFF: "cutoff",
}


def render_validation_report(drift: tuple[MarkoutDrift, ...], moves: RecentMoveSummary) -> str:
    """Markout drift toward the blind forecast, in cents, with 95% intervals of the mean."""
    lines = [
        "",
        "Markout drift toward the blind forecast (cents, signed by its disagreement with the "
        "reveal mid; 95% t interval of the mean). Above zero is the go signal:",
    ]
    for item in drift:
        label = f"  {item.selection:<11} {_MARKOUT_LABELS[item.horizon]:<7}"
        interval = item.interval
        if interval is None:
            lines.append(f"{label} no markouts yet")
        elif isinstance(interval, InsufficientSample):
            lines.append(f"{label} insufficient data (n={interval.count})")
        else:
            lines.append(
                f"{label} n={interval.count:<4} mean {interval.mean / 100:+.2f}  "
                f"[{interval.lower / 100:+.2f}, {interval.upper / 100:+.2f}]"
            )
    excluded = next(
        (item.excluded_wide_reveal for item in drift if item.selection == ALL_SELECTIONS), 0
    )
    if excluded:
        lines.append(
            f"  {excluded} runs excluded: their reveal was one-sided or wider than the "
            f"{MID_FALLBACK_SPREAD_UNITS // 100}c mid spread cap."
        )
    horizons = ", ".join(f"{horizon} {count}" for horizon, count in moves.blocked_by_horizon)
    lines.append(
        f"Recent-move guard: {moves.checked} LLM buys checked, {moves.blocked} refused "
        f"as against_recent_move" + (f" ({horizons})" if horizons else "") + "."
    )
    return "\n".join(lines)


def render_maker_stats(stats: MakerStats) -> tuple[str, ...]:
    outcomes = stats.outcomes
    return (
        "mentions_maker fills (paper upper bound: only prints strictly through the quote fill):",
        f"  Quotes rested {stats.posted_orders} ({_units(stats.posted_units)} contracts); "
        f"refused post-only or self-trade {stats.rejected_posts}; resting now "
        f"{stats.resting_orders}; cancelled {stats.cancelled_orders}",
        f"  Fills {stats.fills} on {stats.orders_with_fills} quotes in {stats.filled_events} "
        f"events: {_units(stats.filled_units)} contracts; fill rate "
        f"{_bps(stats.order_fill_rate_bps)} of quotes, {_bps(stats.unit_fill_rate_bps)} of "
        "contracts",
        f"  Average fill YES price {_price_text(stats.average_fill_yes_price_units)}; maker fees "
        f"paid {_money(stats.maker_fees_microdollars)}",
        f"  Settled fills {_units(outcomes.settled_units)} contracts in "
        f"{outcomes.settled_events} events: fill-conditional YES rate "
        f"{_price_text(outcomes.yes_rate_units)} vs average fill YES price "
        f"{_price_text(outcomes.average_yes_price_units)} (kill criterion)",
    )


def _units(quantity_units: int) -> str:
    return quantity_to_decimal_string(quantity_units)


def _bps(value: int | None) -> str:
    return "n/a" if value is None else f"{value / 100:.2f}%"


def _price_text(value: int | None) -> str:
    return "n/a" if value is None else price_to_decimal_string(value)


def _provider_note(strategies: tuple[StrategyPnl, ...]) -> str:
    note = (
        f"Provider cost is one shared bill for the forecasts all {len(strategies)} strategies "
        "trade; the (shared) rows charge all of it to every column."
    )
    free = [item.strategy for item in strategies if not item.uses_llm]
    if free:
        note += (
            f" {', '.join(free)} has no LLM input and zero marginal provider cost; "
            "the (own cost) rows charge it nothing."
        )
    return note


def _money(value: int) -> str:
    return microdollars_to_decimal_string(value)


def _roi(value: int, bankroll: int) -> str:
    return f"{value * 100 / bankroll:.4f}%"


_PNL_ROWS: tuple[tuple[str, Callable[[StrategyPnl], str]], ...] = (
    ("Starting bankroll", lambda item: _money(item.bankroll_microdollars)),
    ("Cash", lambda item: _money(item.cash_microdollars)),
    ("Reserved cash", lambda item: _money(item.reserved_microdollars)),
    ("Open exposure", lambda item: _money(item.open_exposure_microdollars)),
    ("Marked value", lambda item: _money(item.market_value_microdollars)),
    ("Equity", lambda item: _money(item.equity_microdollars)),
    ("Realized PnL (net of fees)", lambda item: _money(item.realized_microdollars)),
    ("Unrealized PnL", lambda item: _money(item.unrealized_microdollars)),
    ("Trading fees", lambda item: _money(item.fees_microdollars)),
    ("Trading PnL", lambda item: _money(item.trading_pnl_microdollars)),
    ("Provider cost gross (shared)", lambda item: _money(item.provider.gross_microdollars)),
    ("Provider credit (shared)", lambda item: _money(item.provider.credit_microdollars)),
    ("Provider cost net (shared)", lambda item: _money(item.provider.net_microdollars)),
    (
        "Provider reserved, open (shared)",
        lambda item: _money(item.provider.outstanding_microdollars),
    ),
    (
        "Provider overrun (in gross)",
        lambda item: (
            f"{_money(item.provider.overrun_microdollars)} ({item.provider.overrun_jobs} jobs)"
        ),
    ),
    ("Uses LLM forecast", lambda item: "yes" if item.uses_llm else "no"),
    ("All-in PnL (net, shared)", lambda item: _money(item.all_in_pnl_microdollars)),
    ("All-in PnL (net, own cost)", lambda item: _money(item.own_cost_all_in_pnl_microdollars)),
    (
        "Conservative all-in PnL (shared)",
        lambda item: _money(item.conservative_all_in_pnl_microdollars),
    ),
    ("Trading ROI", lambda item: _roi(item.trading_pnl_microdollars, item.bankroll_microdollars)),
    (
        "Conservative all-in ROI (shared)",
        lambda item: _roi(item.conservative_all_in_pnl_microdollars, item.bankroll_microdollars),
    ),
    (
        "All-in ROI (net, own cost)",
        lambda item: _roi(item.own_cost_all_in_pnl_microdollars, item.bankroll_microdollars),
    ),
    ("Drawdown from peak", lambda item: f"{item.drawdown_bps / 100:.2f}%"),
    ("Peak equity", lambda item: _money(item.peak_equity_microdollars)),
    (
        "Drawdown halt",
        lambda item: (
            f"halted {_iso(item.risk_halt.halted_at)}" if item.risk_halt is not None else "no"
        ),
    ),
    # Valued at the last executable mark, else cost, exactly as the risk engine does.
    ("Fallback-marked positions", lambda item: str(item.fallback_marked_positions)),
    ("Open positions", lambda item: str(item.open_positions)),
    ("Settled positions", lambda item: str(item.settled_positions)),
    ("Marks complete", lambda item: "yes" if item.valuation_complete else "no"),
    ("Components reconcile", lambda item: "yes" if item.reconciles else "no"),
    ("Provider cost", lambda item: "provisional" if item.provider.provisional else "final"),
)


def _iso(value: datetime | None) -> str:
    return "never" if value is None else value.isoformat(timespec="seconds")


def _require_current_database(settings: Settings) -> None:
    parsed = make_url(settings.database.url)
    if parsed.drivername.startswith("sqlite"):
        database = parsed.database
        if database and database != ":memory:" and not Path(database).is_file():
            raise typer.BadParameter(f"database does not exist at {database}; run `oracle init-db`")
    engine = create_db_engine(settings.database.url)
    try:
        with engine.connect() as connection:
            actual = current_schema_version(connection)
    finally:
        engine.dispose()
    expected = max(migration.version for migration in MIGRATIONS)
    if actual != expected:
        raise typer.BadParameter(
            f"database schema is version {actual}, expected {expected}; run `oracle init-db`"
        )


def _load_cli_layout(
    workspace: Path | None,
    *,
    create_workspace: bool = False,
) -> RuntimeLayout:
    try:
        return load_runtime_layout(
            workspace=workspace,
            create_workspace=create_workspace,
        )
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc


def _open_browser_when_ready(url: str) -> None:
    health_url = f"{url}/api/v1/health"
    for _ in range(100):
        try:
            response = httpx.get(health_url, timeout=1.0)
            if response.status_code == 200:
                webbrowser.open(url)
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    typer.echo(f"Oracle started, but the browser did not open automatically. Visit {url}.")
