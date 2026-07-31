from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError

from oracle.config import Settings
from oracle.core.types import ForecastPhase
from oracle.llm.gemini import vertex_project_from_settings
from oracle.persistence.manifest import check_implementation_identity
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.session import create_db_engine
from oracle.runtime_assets import resolve_runtime_path
from oracle.services.runtime import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    build_research_tools,
)
from oracle.tools.registry import ToolRegistry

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
    """Raised when a request presents smoke-test components as a real forecast."""


class ReadinessService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings

    def inspect(self) -> ReadinessReport:
        return ReadinessReport(checks=readiness_checks(self._settings))

    def real_forecast_blockers(
        self,
        *,
        forecast_engine: ForecastEngineChoice,
        research_engine: ResearchEngineChoice,
    ) -> tuple[str, ...]:
        return real_forecast_mode_blockers(
            forecast_engine_choice=forecast_engine,
            research_engine_choice=research_engine,
            settings=self._settings,
        )

    def paid_forecast_blockers(
        self,
        *,
        forecast_engine: ForecastEngineChoice,
        research_engine: ResearchEngineChoice,
    ) -> tuple[str, ...]:
        mode_blockers = self.real_forecast_blockers(
            forecast_engine=forecast_engine,
            research_engine=research_engine,
        )
        readiness_blockers = tuple(
            f"{check.name}: {check.detail}"
            for check in self.inspect().checks
            if check.status == "fail"
        )
        return tuple(dict.fromkeys((*mode_blockers, *readiness_blockers)))


def validate_real_forecast_mode(
    *,
    forecast_engine_choice: ForecastEngineChoice,
    research_engine_choice: ResearchEngineChoice,
    settings: Settings,
) -> None:
    blockers = real_forecast_mode_blockers(
        forecast_engine_choice=forecast_engine_choice,
        research_engine_choice=research_engine_choice,
        settings=settings,
    )
    if not blockers:
        return
    raise ForecastModeError(
        "Refusing to run a real forecast until setup is complete: "
        f"{'; '.join(blockers)}. "
        "For Vertex, set GOOGLE_VERTEX_PROJECT or llm.vertex_project. "
        "GOOGLE_CLOUD_PROJECT is also accepted as a fallback. Disable "
        "tools.bootstrap_enabled, set FIRECRAWL_API_KEY, "
        "or pass --smoke-test for plumbing output only."
    )


def real_forecast_mode_blockers(
    *,
    forecast_engine_choice: ForecastEngineChoice,
    research_engine_choice: ResearchEngineChoice,
    settings: Settings,
) -> tuple[str, ...]:
    blockers: list[str] = []
    if forecast_engine_choice is not ForecastEngineChoice.LLM:
        blockers.append("forecasting engine is deterministic")
    if research_engine_choice is not ResearchEngineChoice.LLM:
        blockers.append("research engine is deterministic")
    if settings.tools.bootstrap_enabled:
        blockers.append("bootstrap research fallback is enabled")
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
    checks.extend(_tool_checks(settings))
    checks.append(_database_check(settings))
    checks.append(
        _file_check(
            "prompts",
            resolve_runtime_path(Path("prompts")),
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
    return ReadinessCheck(
        "credentials",
        "warn",
        "gcloud is available; ADC token retrieval is not exercised by doctor",
    )


def _has_live_research_tool(settings: Settings) -> bool:
    try:
        registry = ToolRegistry.from_toml(
            resolve_runtime_path(settings.tools.registry_path)
        )
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tool_ids = {tool.spec.tool_id for tool in build_research_tools(settings, specs)}
        return {"web_search", "web_fetch"} <= tool_ids
    except (OSError, ValueError):
        return False


def _tool_checks(settings: Settings) -> tuple[ReadinessCheck, ...]:
    try:
        registry = ToolRegistry.from_toml(
            resolve_runtime_path(settings.tools.registry_path)
        )
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tools = build_research_tools(settings, specs)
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
