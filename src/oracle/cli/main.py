from __future__ import annotations

import asyncio
import threading
import time
import webbrowser
from datetime import datetime
from pathlib import Path
from typing import Annotated

import httpx
import typer
from sqlalchemy.engine import make_url

from oracle.config import Settings, load_runtime_layout
from oracle.core.time import utc_now
from oracle.market.kalshi_client import KalshiClient, KalshiClientError
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
)
from oracle.runtime_assets import (
    RuntimeAssetError,
    validated_frontend_dist_dir,
)
from oracle.services.campaign_supervisor import build_campaign_supervisor
from oracle.services.pilot_campaign import (
    build_pilot_proposal,
    end_pilot,
    start_pilot,
)
from oracle.services.readiness import ReadinessService
from oracle.services.universe import UniverseFunnel, collect_universe, render_funnel_report
from oracle.trading.schemas import UniverseRules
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
    report = ReadinessService(layout.settings).inspect()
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


@campaign_app.command("report-pilot")
def report_pilot(workspace: WorkspaceOption = None) -> None:
    """Print the exact 24-hour pilot mandate before approval."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    try:
        proposal = build_pilot_proposal(layout.settings)
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(proposal.report)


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
    ) as client:
        return await collect_universe(client, rules, now=now)


def _seconds(hours: float | None, default: int) -> int:
    return default if hours is None else round(hours * 3_600)


@campaign_app.command("start-pilot")
def start_pilot_command(
    approve: Annotated[
        str,
        typer.Option("--approve", help="Approval token from a fresh pilot report."),
    ],
    workspace: WorkspaceOption = None,
) -> None:
    """Start the approved 24-hour paper pilot."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    try:
        mandate = start_pilot(
            settings=layout.settings,
            session_factory=create_session_factory(engine),
            approval_token=approve,
            now=utc_now(),
        )
    except (OSError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    typer.echo(
        f"pilot ready: {mandate.id} expires {mandate.expires_at.isoformat()}; "
        "run `oracle supervisor`"
    )


@campaign_app.command("end-pilot")
def end_pilot_command(workspace: WorkspaceOption = None) -> None:
    """Stop new pilot scans and allocations durably."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    engine = create_db_engine(layout.settings.database.url)
    try:
        end_pilot(session_factory=create_session_factory(engine))
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    finally:
        engine.dispose()
    typer.echo("pilot stopped: no new campaign work will start")


def _require_current_database(settings: Settings) -> None:
    parsed = make_url(settings.database.url)
    if parsed.drivername.startswith("sqlite"):
        database = parsed.database
        if database and database != ":memory:" and not Path(database).is_file():
            raise typer.BadParameter(
                f"database does not exist at {database}; run `oracle init-db`"
            )
    engine = create_db_engine(settings.database.url)
    try:
        with engine.connect() as connection:
            actual = current_schema_version(connection)
    finally:
        engine.dispose()
    expected = max(migration.version for migration in MIGRATIONS)
    if actual != expected:
        raise typer.BadParameter(
            f"database schema is version {actual}, expected {expected}; "
            "run `oracle init-db`"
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
