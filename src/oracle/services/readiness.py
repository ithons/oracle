from __future__ import annotations

import os
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from oracle.config import Settings
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase
from oracle.llm.gemini import vertex_project_from_settings
from oracle.persistence.campaign_repositories import CampaignMandateRepository
from oracle.persistence.custody import CustodyError, custody_health
from oracle.persistence.manifest import check_implementation_identity
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.models import CampaignSupervisorStateRow
from oracle.persistence.session import create_db_engine
from oracle.runtime_assets import resolve_runtime_path
from oracle.services.runtime import build_research_tools
from oracle.tools.registry import ToolRegistry
from oracle.trading.kalshi_auth import KalshiCredentialError, demo_credentials_from_settings

ReadinessStatus = Literal["ok", "warn", "fail"]


@dataclass(frozen=True, slots=True)
class ReadinessCheck:
    name: str
    status: ReadinessStatus
    detail: str


@dataclass(frozen=True, slots=True)
class ReadinessReport:
    checks: tuple[ReadinessCheck, ...]

    @property
    def ready(self) -> bool:
        return all(check.status != "fail" for check in self.checks)


class ForecastModeError(ValueError):
    """Raised when the paid forecast runtime is incomplete."""


class ReadinessService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def inspect(self, *, deep: bool = False) -> ReadinessReport:
        """Paid-work checks; ``deep`` adds operator checks too slow for every dispatch."""
        checks = readiness_checks(self._settings)
        if deep:
            checks = (
                *checks,
                _custody_check(self._settings),
                _campaign_mandate_check(self._settings),
            )
        return ReadinessReport(checks=checks)

    def real_forecast_blockers(self) -> tuple[str, ...]:
        return real_forecast_mode_blockers(settings=self._settings)

    def paid_forecast_blockers(self) -> tuple[str, ...]:
        mode_blockers = self.real_forecast_blockers()
        readiness_blockers = tuple(
            f"{check.name}: {check.detail}"
            for check in self.inspect().checks
            if check.status == "fail"
        )
        return tuple(dict.fromkeys((*mode_blockers, *readiness_blockers)))


def validate_real_forecast_mode(
    *,
    settings: Settings,
) -> None:
    blockers = real_forecast_mode_blockers(settings=settings)
    if not blockers:
        return
    raise ForecastModeError(
        "Refusing to run a real forecast until setup is complete: "
        f"{'; '.join(blockers)}. "
        "For Vertex, set GOOGLE_VERTEX_PROJECT or llm.vertex_project. "
        "GOOGLE_CLOUD_PROJECT is also accepted as a fallback. Set FIRECRAWL_API_KEY."
    )


def real_forecast_mode_blockers(
    *,
    settings: Settings,
) -> tuple[str, ...]:
    blockers: list[str] = []
    if not _has_live_research_tool(settings):
        blockers.append("no general research search tool is runnable")
    if settings.llm.provider == "vertex" and vertex_project_from_settings(settings.llm) is None:
        blockers.append(
            "missing Vertex project in llm.vertex_project, "
            f"{settings.llm.vertex_project_env}, or GOOGLE_CLOUD_PROJECT"
        )
    if settings.llm.provider != "vertex":
        blockers.append(f"unsupported LLM provider for this project: {settings.llm.provider}")
    return tuple(blockers)


def readiness_checks(settings: Settings) -> tuple[ReadinessCheck, ...]:
    checks = list(_llm_checks(settings))
    checks.append(_implementation_check())
    checks.append(_credentials_check())
    checks.append(_kalshi_demo_credentials_check(settings))
    checks.extend(_tool_checks(settings))
    checks.append(_database_check(settings))
    checks.append(
        _file_check(
            "prompts",
            resolve_runtime_path(settings.forecasting.prompt_dir),
            expect_directory=True,
        )
    )
    checks.append(
        _file_check(
            "agent roster",
            resolve_runtime_path(settings.forecasting.agent_registry_path),
            expect_directory=False,
        )
    )
    return tuple(checks)


def _implementation_check() -> ReadinessCheck:
    identity = check_implementation_identity()
    if not identity.matches_frozen_snapshot:
        return ReadinessCheck(
            "implementation",
            "fail",
            "Oracle source changed after process start; restart Oracle before paid work",
        )
    return ReadinessCheck(
        "implementation",
        "ok",
        f"loaded source snapshot matches {identity.frozen_python_file_count} Python files",
    )


def _llm_checks(settings: Settings) -> tuple[ReadinessCheck, ...]:
    project = vertex_project_from_settings(settings.llm)
    if settings.llm.provider != "vertex":
        return (ReadinessCheck("llm", "fail", f"unsupported provider {settings.llm.provider}"),)
    if project is None:
        return (ReadinessCheck("llm", "fail", "Vertex project is not configured"),)
    return (
        ReadinessCheck(
            "llm",
            "ok",
            f"vertex/{settings.llm.model} in project {project}",
        ),
    )


def _credentials_check() -> ReadinessCheck:
    if shutil.which("gcloud") is None:
        return ReadinessCheck("credentials", "fail", "gcloud executable was not found")
    adc_path = application_default_credentials_path(os.environ)
    if not adc_path.is_file():
        return ReadinessCheck(
            "credentials",
            "fail",
            f"Application Default Credentials are missing at {adc_path}; run "
            "`gcloud auth application-default login`",
        )
    return ReadinessCheck(
        "credentials",
        "ok",
        f"gcloud and Application Default Credentials at {adc_path}; the token is "
        "bound at campaign start and before each paid forecast",
    )


def application_default_credentials_path(environ: Mapping[str, str]) -> Path:
    """Where Google client libraries look for ADC, resolved without running gcloud."""
    configured = environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if configured:
        return Path(configured).expanduser()
    config_dir = environ.get("CLOUDSDK_CONFIG", "").strip()
    if config_dir:
        base = Path(config_dir).expanduser()
    elif os.name == "nt" and environ.get("APPDATA"):
        base = Path(environ["APPDATA"]) / "gcloud"
    else:
        base = Path.home() / ".config" / "gcloud"
    return base / "application_default_credentials.json"


def _sqlite_database_file(settings: Settings) -> Path | None:
    try:
        url = make_url(settings.database.url)
    except ValueError:
        return None
    if not url.drivername.startswith("sqlite") or url.database in {None, "", ":memory:"}:
        return None
    path = Path(str(url.database))
    return path if path.is_file() else None


def _campaign_mandate_check(settings: Settings) -> ReadinessCheck:
    """Report a mandate pin mismatch the supervisor observed at its last dispatch."""
    if _sqlite_database_file(settings) is None:
        return ReadinessCheck("campaign mandate", "ok", "no persistent campaign database")
    engine = create_db_engine(settings.database.url)
    try:
        with Session(engine) as session:
            mandate = CampaignMandateRepository(session).active(at=utc_now())
            state = session.get(CampaignSupervisorStateRow, 1)
    except (OSError, SQLAlchemyError, ValueError) as exc:
        return ReadinessCheck("campaign mandate", "warn", f"could not read campaign state: {exc}")
    finally:
        engine.dispose()
    if mandate is None:
        return ReadinessCheck("campaign mandate", "ok", "no active campaign mandate")
    if state is None or state.mandate_id != mandate.id or state.pin_status == "unchecked":
        return ReadinessCheck(
            "campaign mandate", "ok", f"{mandate.id} is active; its pin is checked at dispatch"
        )
    if state.pin_status == "match":
        return ReadinessCheck("campaign mandate", "ok", f"{mandate.id} matches its pin")
    # Manual forecasts stay available; only campaign dispatch is blocked.
    return ReadinessCheck(
        "campaign mandate",
        "warn",
        f"campaign dispatch is BLOCKED for {mandate.id}: {state.pin_detail or state.pin_status}",
    )


def _custody_check(settings: Settings) -> ReadinessCheck:
    if _sqlite_database_file(settings) is None:
        return ReadinessCheck("custody", "warn", "custody health needs a SQLite database file")
    engine = create_db_engine(settings.database.url)
    try:
        health = custody_health(engine)
    except (CustodyError, OSError, SQLAlchemyError) as exc:
        return ReadinessCheck("custody", "fail", f"custody health check failed: {exc}")
    finally:
        engine.dispose()
    if not health.quick_check_ok:
        return ReadinessCheck("custody", "fail", "SQLite quick_check reported corruption")
    if health.untraced_terminal_attempt_ids:
        count = len(health.untraced_terminal_attempt_ids)
        return ReadinessCheck(
            "custody",
            "warn",
            f"{count} billed provider attempts have no call trace; run the custody audit",
        )
    return ReadinessCheck("custody", "ok", "page structure and billed-attempt traces are intact")


def _kalshi_demo_credentials_check(settings: Settings) -> ReadinessCheck:
    try:
        credentials = demo_credentials_from_settings(settings.kalshi, os.environ)
        credentials.load_signer()
    except KalshiCredentialError as exc:
        return ReadinessCheck("kalshi demo credentials", "warn", str(exc))
    return ReadinessCheck(
        "kalshi demo credentials",
        "ok",
        "demo signing credential (RSA or Ed25519) is locally valid",
    )


def _has_live_research_tool(settings: Settings) -> bool:
    try:
        registry = ToolRegistry.from_toml(resolve_runtime_path(settings.tools.registry_path))
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tool_ids = {
            tool.spec.tool_id
            for tool in build_research_tools(
                settings,
                specs,
                provider_journal=None,
            )
        }
        return {"web_search", "web_fetch"} <= tool_ids
    except (OSError, ValueError):
        return False


def _tool_checks(settings: Settings) -> tuple[ReadinessCheck, ...]:
    try:
        registry = ToolRegistry.from_toml(resolve_runtime_path(settings.tools.registry_path))
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tools = build_research_tools(
            settings,
            specs,
            provider_journal=None,
        )
    except (OSError, ValueError) as exc:
        return (ReadinessCheck("research tools", "fail", str(exc)),)
    if not tools:
        return (ReadinessCheck("research tools", "fail", "no blind-safe tools are runnable"),)
    tool_ids = tuple(sorted(tool.spec.tool_id for tool in tools))
    checks = [ReadinessCheck("research tools", "ok", ", ".join(tool_ids))]
    missing_web_tools = sorted({"web_search", "web_fetch"} - set(tool_ids))
    if missing_web_tools:
        checks.append(
            ReadinessCheck(
                "web search",
                "fail",
                "Firecrawl search and fetch are required; unavailable: "
                f"{', '.join(missing_web_tools)}",
            )
        )
    return tuple(checks)


def _database_check(settings: Settings) -> ReadinessCheck:
    try:
        url = make_url(settings.database.url)
    except ValueError as exc:
        return ReadinessCheck("database", "fail", str(exc))
    if not url.drivername.startswith("sqlite"):
        return ReadinessCheck("database", "warn", f"connectivity not tested for {url.drivername}")
    if not url.database or url.database == ":memory:":
        return ReadinessCheck("database", "ok", "in-memory SQLite")
    database_path = Path(url.database)
    parent = database_path.parent
    if not parent.exists():
        return ReadinessCheck("database", "fail", f"parent directory does not exist: {parent}")
    if not os.access(parent, os.W_OK):
        return ReadinessCheck("database", "fail", f"parent directory is not writable: {parent}")
    if not database_path.is_file():
        return ReadinessCheck(
            "database",
            "fail",
            f"database does not exist: {database_path}; run `oracle init-db`",
        )
    try:
        engine = create_db_engine(settings.database.url)
        try:
            with engine.connect() as connection:
                actual_version = current_schema_version(connection)
        finally:
            engine.dispose()
    except (OSError, SQLAlchemyError) as exc:
        return ReadinessCheck(
            "database",
            "fail",
            f"could not inspect {database_path}: {exc}",
        )
    expected_version = max(migration.version for migration in MIGRATIONS)
    if actual_version != expected_version:
        return ReadinessCheck(
            "database",
            "fail",
            f"database schema is version {actual_version}, expected {expected_version}; "
            "run `oracle init-db`",
        )
    return ReadinessCheck(
        "database",
        "ok",
        f"{database_path} is ready (schema {actual_version})",
    )


def _file_check(name: str, path: Path, *, expect_directory: bool) -> ReadinessCheck:
    exists = path.is_dir() if expect_directory else path.is_file()
    kind = "directory" if expect_directory else "file"
    if not exists:
        return ReadinessCheck(name, "fail", f"missing {kind}: {path}")
    return ReadinessCheck(name, "ok", str(path))
