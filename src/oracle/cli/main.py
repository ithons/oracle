from __future__ import annotations

import threading
import time
import webbrowser
from pathlib import Path
from typing import Annotated

import httpx
import typer
from sqlalchemy.engine import make_url

from oracle.config import Settings, load_runtime_layout
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
)
from oracle.runtime_assets import (
    RuntimeAssetError,
    validated_frontend_dist_dir,
)
from oracle.services.readiness import ReadinessService
from oracle.workspace import RuntimeLayout

app = typer.Typer(no_args_is_help=True)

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


@app.command("gui")
def gui(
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
    """Serve the local Oracle forecasting workbench."""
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
    typer.echo(f"Oracle workbench: {url}")
    import uvicorn

    from oracle.api.app import create_app

    uvicorn.run(
        create_app(
            runtime_layout=layout,
            frontend_dir=frontend_dir,
        ),
        host="127.0.0.1",
        port=port,
        reload=False,
        workers=1,
    )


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
