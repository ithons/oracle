from __future__ import annotations

import json
import os
import subprocess
import tempfile
import threading
import time
import webbrowser
from pathlib import Path
from typing import Annotated

import httpx
import typer
from sqlalchemy.engine import make_url

from oracle.config import Settings, load_runtime_layout
from oracle.core.hashing import sha256_bytes
from oracle.core.types import JsonValue
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
)
from oracle.runtime_assets import (
    RuntimeAssetError,
    frontend_preparation_lock,
    frontend_workspace,
)
from oracle.services.readiness import ReadinessService
from oracle.workspace import RuntimeLayout

app = typer.Typer(no_args_is_help=True)

_FRONTEND_INSTALL_MARKER_NAME = ".oracle-install-complete.json"
_FRONTEND_INSTALL_MARKER_VERSION = 1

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
    rebuild: Annotated[
        bool,
        typer.Option("--rebuild", help="Rebuild browser assets even when they are current."),
    ] = False,
    workspace: WorkspaceOption = None,
) -> None:
    """Build and serve the local Oracle forecasting workbench."""
    layout = _load_cli_layout(workspace)
    _require_current_database(layout.settings)
    try:
        web_root = frontend_workspace()
    except (OSError, RuntimeAssetError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    _prepare_frontend(web_root, rebuild=rebuild)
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
            frontend_dir=web_root / "dist",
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


def _prepare_frontend(web_root: Path, *, rebuild: bool) -> None:
    package = web_root / "package.json"
    if not package.is_file():
        raise typer.BadParameter(f"frontend manifest is missing: {package}")
    with frontend_preparation_lock(web_root):
        install_identity = _frontend_install_identity(web_root)
        if not _frontend_install_is_current(web_root, install_identity):
            _invalidate_frontend_install_marker(web_root)
            _run_npm(web_root, ("ci", "--include=dev"))
            if not (web_root / "node_modules").is_dir():
                raise typer.BadParameter(
                    "npm ci completed without creating the frontend dependency directory"
                )
            _write_frontend_install_marker(web_root, install_identity)
        if rebuild or _frontend_build_required(web_root):
            _run_npm(web_root, ("run", "build"))


def _frontend_install_identity(web_root: Path) -> dict[str, JsonValue]:
    lock_path = web_root / "package-lock.json"
    try:
        content = lock_path.read_bytes()
    except OSError as exc:
        raise typer.BadParameter(f"frontend lockfile is unavailable: {lock_path}") from exc
    try:
        payload: object = json.loads(content)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise typer.BadParameter(f"frontend lockfile is invalid: {lock_path}") from exc
    if not isinstance(payload, dict):
        raise typer.BadParameter(f"frontend lockfile is invalid: {lock_path}")
    lockfile_version = payload.get("lockfileVersion")
    if type(lockfile_version) is not int:
        raise typer.BadParameter(
            f"frontend lockfile has no integer lockfileVersion: {lock_path}"
        )
    return {
        "marker_version": _FRONTEND_INSTALL_MARKER_VERSION,
        "package_lock_sha256": sha256_bytes(content),
        "package_lock_version": lockfile_version,
    }


def _frontend_install_marker(web_root: Path) -> Path:
    return web_root / "node_modules" / _FRONTEND_INSTALL_MARKER_NAME


def _frontend_install_is_current(
    web_root: Path,
    expected: dict[str, JsonValue],
) -> bool:
    node_modules = web_root / "node_modules"
    marker = _frontend_install_marker(web_root)
    if not node_modules.is_dir() or not marker.is_file() or marker.is_symlink():
        return False
    try:
        actual: object = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return actual == expected


def _invalidate_frontend_install_marker(web_root: Path) -> None:
    marker = _frontend_install_marker(web_root)
    try:
        marker.unlink(missing_ok=True)
    except OSError as exc:
        raise typer.BadParameter(
            f"frontend dependency marker could not be reset: {marker}"
        ) from exc


def _write_frontend_install_marker(
    web_root: Path,
    identity: dict[str, JsonValue],
) -> None:
    marker = _frontend_install_marker(web_root)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{_FRONTEND_INSTALL_MARKER_NAME}.",
        dir=marker.parent,
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as file:
            json.dump(identity, file, sort_keys=True, separators=(",", ":"))
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, marker)
    except OSError as exc:
        raise typer.BadParameter(
            f"frontend dependency marker could not be written: {marker}"
        ) from exc
    finally:
        temporary.unlink(missing_ok=True)


def _frontend_build_required(web_root: Path) -> bool:
    output = web_root / "dist" / "index.html"
    if not output.is_file():
        return True
    source_paths = [
        web_root / "index.html",
        web_root / "package.json",
        web_root / "package-lock.json",
        web_root / "vite.config.ts",
        *web_root.glob("tsconfig*.json"),
        *(path for path in (web_root / "src").rglob("*") if path.is_file()),
    ]
    output_mtime = output.stat().st_mtime_ns
    return any(path.is_file() and path.stat().st_mtime_ns > output_mtime for path in source_paths)


def _run_npm(web_root: Path, arguments: tuple[str, ...]) -> None:
    command = ("npm", *arguments)
    try:
        subprocess.run(command, cwd=web_root, check=True)
    except FileNotFoundError as exc:
        raise typer.BadParameter("npm is required to build Oracle's browser interface") from exc
    except subprocess.CalledProcessError as exc:
        rendered = " ".join(command)
        raise typer.BadParameter(f"frontend command failed: {rendered}") from exc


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
