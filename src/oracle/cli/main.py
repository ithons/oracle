from __future__ import annotations

import asyncio
import json
import os
import shutil
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Annotated

import typer
from sqlalchemy.engine import make_url

from oracle.config import Settings, build_settings_snapshot, load_settings
from oracle.core.time import utc_now
from oracle.core.types import ForecastPhase, JsonValue
from oracle.evaluation.backtest import (
    BacktestLeakageError,
    build_backtest_record_payload,
    load_backtest_dataset_bundle,
    run_backtest,
    validate_backtest_dataset,
)
from oracle.evaluation.policy import summarize_all_policies
from oracle.evaluation.schemas import MarketOutcome
from oracle.evaluation.watcher import KalshiOutcomeProvider, watch_resolved_outcomes
from oracle.experiments.edge_audit import (
    EdgeAuditFailure,
    build_experiment_summary,
    load_edge_audit_config,
    record_from_result,
    render_edge_audit_table,
    resolve_edge_audit_ticker,
    write_jsonl_record,
)
from oracle.forecasting.llm_engine import StructuredLLMForecastingEngine
from oracle.forecasting.roster import load_agent_roster
from oracle.llm.gemini import (
    GeminiClientError,
    VertexGeminiStructuredClient,
    vertex_project_from_settings,
)
from oracle.llm.prompts import PromptRegistry
from oracle.llm.provider import LLMTraceProvider, StructuredLLMClient
from oracle.market.compiler import MarketCompiler
from oracle.market.ingestion import MarketIngestionService
from oracle.market.kalshi_client import KalshiClient, KalshiClientError, parse_kalshi_market
from oracle.market.live_client import LiveKalshiMarketClient
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.local import (
    DeterministicForecastingEngine,
    DeterministicResearchEngine,
    StaticMarketClient,
)
from oracle.orchestration.workflow import ForecastRunResult, OracleWorkflow
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import current_schema_version
from oracle.persistence.repositories import (
    ConfigSnapshotRepository,
    EvaluationRepository,
    ForecastRunRepository,
    MarketSnapshotRepository,
    build_run_id,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.recommendation.schemas import RecommendationConfig
from oracle.reporting.markdown import render_terminal_report
from oracle.reporting.policy import render_policy_report
from oracle.research.gathering import ResearchGatheringError
from oracle.research.llm import StructuredLLMResearchEngine
from oracle.research.source_cache import SourceCache
from oracle.tools.bootstrap import BootstrapResearchTool
from oracle.tools.cache import LocalToolCache
from oracle.tools.domain import (
    ArxivSearchTool,
    ESPNScoreboardTool,
    FederalRegisterSearchTool,
    GoogleNewsRssTool,
    OpenMeteoForecastTool,
    SECCompanyFactsTool,
    WikipediaSummaryTool,
)
from oracle.tools.executor import ResearchTool, ToolExecutionError, ToolExecutor
from oracle.tools.kalshi import KalshiMarketMetadataTool
from oracle.tools.mcp_profiles import MCPProfileRegistry
from oracle.tools.registry import ToolRegistry, ToolSpec
from oracle.tools.web import JsonWebSearchTool, WebFetchTool

app = typer.Typer(no_args_is_help=True)
experiment_app = typer.Typer(no_args_is_help=True)
app.add_typer(experiment_app, name="experiment")


class ForecastEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


class ResearchEngineChoice(StrEnum):
    DETERMINISTIC = "deterministic"
    LLM = "llm"


@dataclass(frozen=True, slots=True)
class DoctorCheck:
    name: str
    status: str
    detail: str


class ConsoleTelemetrySink:
    def emit_stage(self, event: StageTelemetryEvent) -> None:
        label = event.stage_name.replace("_", " ")
        if event.status == "started":
            typer.echo(f"[stage] {label}...", err=True)
            return
        if event.status == "completed":
            duration = f" ({event.duration_ms} ms)" if event.duration_ms is not None else ""
            typer.echo(f"[done]  {label}{duration}", err=True)
            return
        typer.echo(
            f"[fail]  {label}: {event.error_type or 'error'}: {event.error_message or ''}",
            err=True,
        )


@app.command()
def doctor() -> None:
    settings = load_settings()
    checks = _doctor_checks(settings)
    for check in checks:
        typer.echo(f"{check.status.upper():4} {check.name}: {check.detail}")
    if any(check.status == "fail" for check in checks):
        raise typer.Exit(1)


@app.command("init-db")
def init_db() -> None:
    """Create or migrate the configured database after an explicit request."""
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    with engine.connect() as connection:
        version = current_schema_version(connection)
    database = make_url(settings.database.url).database or settings.database.url
    engine.dispose()
    typer.echo(f"database ready: {database} (schema {version})")


@app.command("parse")
def parse(value: str) -> None:
    try:
        identifier = parse_market_identifier(value)
    except MarketIdentifierError as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(json.dumps(identifier.__dict__, indent=2, sort_keys=True))


@app.command("compile-question")
def compile_question(market_json: Path) -> None:
    payload = json.loads(market_json.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise typer.BadParameter("market_json must contain a JSON object")
    market = parse_kalshi_market(payload)
    question = MarketCompiler().compile_question(market)
    typer.echo(question.model_dump_json(indent=2))


@app.command("ingest-market")
def ingest_market(
    value: str,
    market_json: Annotated[
        Path | None,
        typer.Option(
            "--market-json",
            help="Ingest a local Kalshi market payload instead of calling the live API.",
        ),
    ] = None,
    include_orderbook: Annotated[
        bool,
        typer.Option(
            "--include-orderbook/--no-include-orderbook",
            help="Fetch and store the live Kalshi orderbook artifact.",
        ),
    ] = False,
    persist: Annotated[
        bool,
        typer.Option(
            "--persist/--no-persist",
            help="Persist the private market snapshot to the configured database.",
        ),
    ] = False,
) -> None:
    try:
        identifier = parse_market_identifier(value)
    except MarketIdentifierError as exc:
        raise typer.BadParameter(str(exc)) from exc
    settings = load_settings()
    blob_store = BlobStore(settings.storage.blob_dir)
    service = MarketIngestionService(blob_store=blob_store)
    if market_json is not None:
        payload = json.loads(market_json.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise typer.BadParameter("market_json must contain a JSON object")
        result = service.ingest_payload(raw_market=payload)
    else:
        client = KalshiClient(
            base_url=settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
        try:
            result = asyncio.run(
                service.ingest_live(
                    ticker=identifier.ticker,
                    client=client,
                    include_orderbook=include_orderbook,
                )
            )
        except KalshiClientError as exc:
            raise typer.BadParameter(str(exc)) from exc
    if result.market.ticker != identifier.ticker:
        raise typer.BadParameter(
            f"ingested ticker {result.market.ticker} does not match requested {identifier.ticker}"
        )
    if persist:
        engine = create_db_engine(settings.database.url)
        create_schema(engine)
        factory = create_session_factory(engine)
        with session_scope(factory) as session:
            MarketSnapshotRepository(session, blob_store).save_ingestion(result)
        typer.echo(f"persisted market snapshot: {result.raw_market_hash}")
    typer.echo(result.question.model_dump_json(indent=2))


@app.command()
def forecast(
    value: str,
    market_json: Annotated[
        Path | None,
        typer.Option(
            "--market-json",
            help="Run the workflow against a local Kalshi market JSON fixture.",
        ),
    ] = None,
    persist: Annotated[
        bool,
        typer.Option(
            "--persist/--no-persist",
            help="Persist the run to the configured database.",
        ),
    ] = False,
    json_output: Annotated[
        bool,
        typer.Option(
            "--json",
            help="Emit the full structured run result as JSON.",
        ),
    ] = False,
    forecast_engine_choice: Annotated[
        ForecastEngineChoice,
        typer.Option(
            "--engine",
            help="Forecasting engine to use.",
        ),
    ] = ForecastEngineChoice.LLM,
    research_engine_choice: Annotated[
        ResearchEngineChoice,
        typer.Option(
            "--research-engine",
            help="Research planning and evidence extraction engine to use.",
        ),
    ] = ResearchEngineChoice.LLM,
    smoke_test: Annotated[
        bool,
        typer.Option(
            "--smoke-test/--no-smoke-test",
            help="Run deterministic bootstrap plumbing output. This is not a real forecast.",
        ),
    ] = False,
) -> None:
    try:
        identifier = parse_market_identifier(value)
    except MarketIdentifierError as exc:
        raise typer.BadParameter(str(exc)) from exc
    settings = load_settings()
    if smoke_test:
        forecast_engine_choice = ForecastEngineChoice.DETERMINISTIC
        research_engine_choice = ResearchEngineChoice.DETERMINISTIC
    else:
        _validate_real_forecast_mode(
            forecast_engine_choice=forecast_engine_choice,
            research_engine_choice=research_engine_choice,
            settings=settings,
        )
    blob_store = BlobStore(settings.storage.blob_dir)
    market_client = _build_market_client(
        identifier_ticker=identifier.ticker,
        market_json=market_json,
        settings=settings,
        blob_store=blob_store,
    )
    run_id = (
        _start_persisted_run(settings=settings, market_ticker=identifier.ticker)
        if persist
        else None
    )
    workflow: OracleWorkflow | None = None
    llm_client: StructuredLLMClient | None = None
    try:
        llm_client = (
            _build_llm_client(settings)
            if forecast_engine_choice is ForecastEngineChoice.LLM
            else None
        )
        workflow = OracleWorkflow(
            market_client=market_client,
            research_engine=_build_research_engine(
                research_engine_choice,
                settings,
                blob_store,
                llm_client=llm_client,
            ),
            forecasting_engine=_build_forecasting_engine(
                forecast_engine_choice,
                settings,
                llm_client=llm_client,
            ),
            recommendation_config=_build_recommendation_config(settings),
            telemetry_sink=ConsoleTelemetrySink() if not json_output else None,
            llm_trace_provider=_trace_provider(llm_client),
        )
        result = asyncio.run(workflow.run(identifier.ticker))
    except Exception as exc:
        if run_id is not None:
            _persist_forecast_failure(
                settings=settings,
                run_id=run_id,
                workflow=workflow,
                llm_client=llm_client,
                exc=exc,
            )
        if isinstance(
            exc,
            (KalshiClientError, GeminiClientError, ResearchGatheringError, ToolExecutionError),
        ):
            raise typer.BadParameter(str(exc)) from exc
        raise
    if persist:
        if run_id is None:
            raise RuntimeError("persisted forecast run was not initialized")
        _persist_forecast_result(
            settings=settings,
            blob_store=blob_store,
            market_client=market_client,
            run_id=run_id,
            result=result,
        )
        typer.echo(f"persisted run: {run_id}", err=json_output)
    if json_output:
        typer.echo(result.model_dump_json(indent=2))
    else:
        typer.echo(render_terminal_report(result))


@experiment_app.command("edge-audit")
def edge_audit_experiment(
    config_path: Annotated[
        Path,
        typer.Argument(help="Edge audit experiment TOML config."),
    ],
    persist: Annotated[
        bool,
        typer.Option(
            "--persist/--no-persist",
            help="Persist each normal forecast run before writing experiment records.",
        ),
    ] = False,
    limit: Annotated[
        int | None,
        typer.Option("--limit", min=1, help="Run only the first N configured markets."),
    ] = None,
    verbose: Annotated[
        bool,
        typer.Option(
            "--verbose/--quiet",
            help="Show per-stage forecast telemetry for each market.",
        ),
    ] = False,
    forecast_engine_choice: Annotated[
        ForecastEngineChoice,
        typer.Option(
            "--engine",
            help="Forecasting engine to use.",
        ),
    ] = ForecastEngineChoice.LLM,
    research_engine_choice: Annotated[
        ResearchEngineChoice,
        typer.Option(
            "--research-engine",
            help="Research planning and evidence extraction engine to use.",
        ),
    ] = ResearchEngineChoice.LLM,
) -> None:
    try:
        experiment_config = load_edge_audit_config(config_path)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    settings = load_settings()
    _validate_real_forecast_mode(
        forecast_engine_choice=forecast_engine_choice,
        research_engine_choice=research_engine_choice,
        settings=settings,
    )
    blob_store = BlobStore(settings.storage.blob_dir)
    records = []
    failures: list[EdgeAuditFailure] = []
    started = utc_now().strftime("%Y%m%dT%H%M%SZ")
    output_path = (
        experiment_config.output_dir
        / f"{experiment_config.experiment_id}_{started}.jsonl"
    )
    specs = experiment_config.markets[:limit] if limit is not None else experiment_config.markets
    lister = KalshiClient(
        base_url=settings.kalshi.base_url,
        timeout_seconds=settings.kalshi.timeout_seconds,
    )
    for index, spec in enumerate(specs, start=1):
        typer.echo(
            f"[{index}/{len(specs)}] {spec.ticker}"
            + (f" ({spec.label})" if spec.label else ""),
            err=True,
        )
        resolved_ticker: str | None = None
        try:
            resolved_ticker = asyncio.run(resolve_edge_audit_ticker(spec, lister))
            market_client = _build_market_client(
                identifier_ticker=resolved_ticker,
                market_json=None,
                settings=settings,
                blob_store=blob_store,
            )
            llm_client = (
                _build_llm_client(settings)
                if forecast_engine_choice is ForecastEngineChoice.LLM
                else None
            )
            result = asyncio.run(
                OracleWorkflow(
                    market_client=market_client,
                    research_engine=_build_research_engine(
                        research_engine_choice,
                        settings,
                        blob_store,
                        llm_client=llm_client,
                    ),
                    forecasting_engine=_build_forecasting_engine(
                        forecast_engine_choice,
                        settings,
                        llm_client=llm_client,
                    ),
                    recommendation_config=_build_recommendation_config(settings),
                    telemetry_sink=ConsoleTelemetrySink() if verbose else None,
                    llm_trace_provider=_trace_provider(llm_client),
                ).run(resolved_ticker)
            )
            run_id = build_run_id(resolved_ticker, result.model_dump(mode="json"))
            if persist:
                _persist_forecast_result(
                    settings=settings,
                    blob_store=blob_store,
                    market_client=market_client,
                    run_id=run_id,
                    result=result,
                )
            record = record_from_result(
                experiment_id=experiment_config.experiment_id,
                requested_ticker=spec.ticker,
                run_id=run_id,
                result=result,
                label=spec.label,
                domain=spec.domain,
            )
            write_jsonl_record(output_path, record)
            records.append(record)
        except (
            KalshiClientError,
            GeminiClientError,
            ResearchGatheringError,
            ToolExecutionError,
            ValueError,
        ) as exc:
            failures.append(
                EdgeAuditFailure(
                    requested_ticker=spec.ticker,
                    resolved_ticker=resolved_ticker,
                    error_type=type(exc).__name__,
                    message=str(exc),
                )
            )
            typer.echo(f"  failed: {type(exc).__name__}: {exc}", err=True)
    summary = build_experiment_summary(
        experiment_id=experiment_config.experiment_id,
        output_path=output_path,
        records=records,
        failures=failures,
        min_valid_markets=experiment_config.min_valid_markets,
    )
    typer.echo(render_edge_audit_table(records, summary))
    if not summary.cohort_complete:
        raise typer.Exit(1)


def _build_market_client(
    *,
    identifier_ticker: str,
    market_json: Path | None,
    settings: Settings,
    blob_store: BlobStore,
) -> StaticMarketClient | LiveKalshiMarketClient:
    if market_json is not None:
        payload = json.loads(market_json.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise typer.BadParameter("market_json must contain a JSON object")
        market = parse_kalshi_market(payload)
        if market.ticker != identifier_ticker:
            raise typer.BadParameter(
                f"market_json ticker {market.ticker} does not match requested {identifier_ticker}"
            )
        return StaticMarketClient(market)

    return LiveKalshiMarketClient(
        client=KalshiClient(
            base_url=settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        ),
        blob_store=blob_store,
    )


def _persist_forecast_result(
    *,
    settings: Settings,
    blob_store: BlobStore,
    market_client: StaticMarketClient | LiveKalshiMarketClient,
    run_id: str,
    result: ForecastRunResult,
) -> None:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    config_snapshot = build_settings_snapshot(settings)
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(config_snapshot)
        if isinstance(market_client, LiveKalshiMarketClient):
            snapshot_repository = MarketSnapshotRepository(session, blob_store)
            for ingestion in market_client.ingestions:
                snapshot_repository.save_ingestion(ingestion)
        ForecastRunRepository(session, blob_store).save_result(
            run_id=run_id,
            config_hash=config_hash,
            result=result,
        )


def _start_persisted_run(*, settings: Settings, market_ticker: str) -> str:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    config_snapshot = build_settings_snapshot(settings)
    run_id = build_run_id(market_ticker, config_snapshot)
    with session_scope(factory) as session:
        config_hash = ConfigSnapshotRepository(session).save(config_snapshot)
        ForecastRunRepository(session).start_run(
            run_id=run_id,
            requested_market=market_ticker,
            config_hash=config_hash,
            started_at=utc_now(),
        )
    return run_id


def _persist_forecast_failure(
    *,
    settings: Settings,
    run_id: str,
    workflow: OracleWorkflow | None,
    llm_client: StructuredLLMClient | None,
    exc: Exception,
) -> None:
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    trace_provider = _trace_provider(llm_client)
    with session_scope(factory) as session:
        ForecastRunRepository(session).mark_failed(
            run_id=run_id,
            failed_at=utc_now(),
            error_type=type(exc).__name__,
            error_message=str(exc)[:2000],
            stage_events=workflow.stage_events if workflow is not None else (),
            llm_calls=(trace_provider.llm_call_records if trace_provider is not None else ()),
        )


def _build_research_engine(
    choice: ResearchEngineChoice,
    settings: Settings,
    blob_store: BlobStore,
    *,
    llm_client: StructuredLLMClient | None = None,
) -> DeterministicResearchEngine | StructuredLLMResearchEngine:
    tool_executor = _build_tool_executor(settings, blob_store)
    source_cache = SourceCache(blob_store)
    if choice == ResearchEngineChoice.DETERMINISTIC:
        return DeterministicResearchEngine(
            source_cache=source_cache,
            tool_executor=tool_executor,
            allow_bootstrap_fallback=True,
        )
    if choice == ResearchEngineChoice.LLM:
        return StructuredLLMResearchEngine(
            client=llm_client or _build_llm_client(settings),
            prompts=PromptRegistry.from_dir(Path("prompts")),
            source_cache=source_cache,
            tool_executor=tool_executor,
            allow_bootstrap_fallback=settings.tools.bootstrap_enabled,
        )
    raise typer.BadParameter(f"unknown research engine: {choice}")


def _validate_real_forecast_mode(
    *,
    forecast_engine_choice: ForecastEngineChoice,
    research_engine_choice: ResearchEngineChoice,
    settings: Settings,
) -> None:
    blockers = _real_forecast_mode_blockers(
        forecast_engine_choice=forecast_engine_choice,
        research_engine_choice=research_engine_choice,
        settings=settings,
    )
    if not blockers:
        return
    raise typer.BadParameter(
        "Refusing to run a real forecast until setup is complete: "
        f"{'; '.join(blockers)}. "
        "For Vertex, set GOOGLE_VERTEX_PROJECT or llm.vertex_project. "
        "GOOGLE_CLOUD_PROJECT is also accepted as a fallback. Disable "
        "tools.bootstrap_enabled, configure web_search or an MCP search profile, "
        "or pass --smoke-test for plumbing output only."
    )


def _real_forecast_mode_blockers(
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


def _has_live_research_tool(settings: Settings) -> bool:
    try:
        registry = ToolRegistry.from_toml(settings.tools.registry_path)
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tool_ids = {tool.spec.tool_id for tool in _build_research_tools(settings, specs)}
        return bool(tool_ids & {"web_search", "mcp_web_search"})
    except (OSError, ValueError):
        return False


def _doctor_checks(settings: Settings) -> tuple[DoctorCheck, ...]:
    checks: list[DoctorCheck] = []
    project = vertex_project_from_settings(settings.llm)
    if settings.llm.provider != "vertex":
        checks.append(
            DoctorCheck("llm", "fail", f"unsupported provider {settings.llm.provider}")
        )
    elif project is None:
        checks.append(DoctorCheck("llm", "fail", "Vertex project is not configured"))
    else:
        checks.append(
            DoctorCheck(
                "llm",
                "ok",
                f"vertex/{settings.llm.model} in project {project}",
            )
        )

    if shutil.which("gcloud") is None:
        checks.append(DoctorCheck("credentials", "fail", "gcloud executable was not found"))
    else:
        checks.append(
            DoctorCheck(
                "credentials",
                "warn",
                "gcloud is available; ADC token retrieval is not exercised by doctor",
            )
        )

    checks.extend(_doctor_tool_checks(settings))
    checks.append(_doctor_database_check(settings))
    checks.append(_doctor_file_check("prompts", Path("prompts"), expect_directory=True))
    checks.append(
        _doctor_file_check(
            "agent roster",
            settings.forecasting.agent_registry_path,
            expect_directory=False,
        )
    )
    return tuple(checks)


def _doctor_tool_checks(settings: Settings) -> tuple[DoctorCheck, ...]:
    try:
        registry = ToolRegistry.from_toml(settings.tools.registry_path)
        specs = registry.allowed_for_phase(ForecastPhase.BLIND)
        tools = _build_research_tools(settings, specs)
    except (OSError, ValueError) as exc:
        return (DoctorCheck("research tools", "fail", str(exc)),)
    if not tools:
        return (DoctorCheck("research tools", "fail", "no blind-safe tools are runnable"),)
    tool_ids = tuple(sorted(tool.spec.tool_id for tool in tools))
    checks = [DoctorCheck("research tools", "ok", ", ".join(tool_ids))]
    if not {"web_search", "mcp_web_search"} & set(tool_ids):
        checks.append(
            DoctorCheck(
                "web search",
                "fail",
                "generic search is unavailable; configure web_search or an MCP search profile",
            )
        )
    return tuple(checks)


def _doctor_database_check(settings: Settings) -> DoctorCheck:
    try:
        url = make_url(settings.database.url)
    except ValueError as exc:
        return DoctorCheck("database", "fail", str(exc))
    if not url.drivername.startswith("sqlite"):
        return DoctorCheck("database", "warn", f"connectivity not tested for {url.drivername}")
    if not url.database or url.database == ":memory:":
        return DoctorCheck("database", "ok", "in-memory SQLite")
    database_path = Path(url.database)
    parent = database_path.parent
    if not parent.exists():
        return DoctorCheck("database", "fail", f"parent directory does not exist: {parent}")
    if not os.access(parent, os.W_OK):
        return DoctorCheck("database", "fail", f"parent directory is not writable: {parent}")
    state = "exists" if database_path.exists() else "will be created on first write"
    return DoctorCheck("database", "ok", f"{database_path} {state}")


def _doctor_file_check(
    name: str,
    path: Path,
    *,
    expect_directory: bool,
) -> DoctorCheck:
    exists = path.is_dir() if expect_directory else path.is_file()
    kind = "directory" if expect_directory else "file"
    if not exists:
        return DoctorCheck(name, "fail", f"missing {kind}: {path}")
    return DoctorCheck(name, "ok", str(path))


def _build_tool_executor(
    settings: Settings,
    blob_store: BlobStore,
) -> ToolExecutor:
    registry = ToolRegistry.from_toml(settings.tools.registry_path)
    tool_specs = registry.allowed_for_phase(ForecastPhase.BLIND)
    tools = _build_research_tools(settings, tool_specs)
    return ToolExecutor(
        registry=registry,
        tools=tools,
        cache=LocalToolCache(
            root=settings.tools.cache_dir,
            blob_store=blob_store,
        ),
    )


def _build_research_tools(
    settings: Settings,
    tool_specs: tuple[ToolSpec, ...],
) -> tuple[ResearchTool, ...]:
    tools: list[ResearchTool] = []
    mcp_profiles = (
        MCPProfileRegistry.from_toml(settings.tools.mcp_profiles_path)
        if settings.tools.live_mcp_enabled
        else None
    )
    for spec in tool_specs:
        live_tool = _build_live_tool(settings, spec)
        if live_tool is None and mcp_profiles is not None:
            live_tool = mcp_profiles.enabled_tool(spec)
        if live_tool is not None:
            tools.append(live_tool)
        elif settings.tools.bootstrap_enabled:
            tools.append(BootstrapResearchTool(spec))
    return tuple(tools)


def _build_live_tool(settings: Settings, spec: ToolSpec) -> ResearchTool | None:
    if settings.tools.live_api_enabled and spec.tool_id == "kalshi_market_metadata":
        return KalshiMarketMetadataTool(
            spec,
            client=KalshiClient(
                base_url=settings.kalshi.base_url,
                timeout_seconds=settings.kalshi.timeout_seconds,
            ),
        )
    if not settings.tools.live_web_enabled:
        return None
    if spec.tool_id == "web_fetch":
        return WebFetchTool(spec, timeout_seconds=settings.kalshi.timeout_seconds)
    if spec.tool_id == "web_search" and settings.tools.web_search_endpoint:
        api_key = (
            os.getenv(settings.tools.web_search_api_key_env)
            if settings.tools.web_search_api_key_env
            else None
        )
        return JsonWebSearchTool(
            spec,
            endpoint=settings.tools.web_search_endpoint,
            api_key=api_key,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "wikipedia_summary":
        return WikipediaSummaryTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "google_news_rss":
        return GoogleNewsRssTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "open_meteo_weather":
        return OpenMeteoForecastTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "federal_register_search":
        return FederalRegisterSearchTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "arxiv_search":
        return ArxivSearchTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "sec_company_facts":
        return SECCompanyFactsTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    if spec.tool_id == "espn_scoreboard":
        return ESPNScoreboardTool(
            spec,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    return None


@app.command("record-outcome")
def record_outcome(
    market_ticker: str,
    outcome: Annotated[
        str,
        typer.Argument(help="Resolved outcome: yes/true/1 or no/false/0."),
    ],
    resolved_at: Annotated[
        str | None,
        typer.Option(
            "--resolved-at",
            help="ISO timestamp. Defaults to current UTC time.",
        ),
    ] = None,
) -> None:
    parsed_outcome = _parse_outcome(outcome)
    parsed_resolved_at = (
        datetime.fromisoformat(resolved_at.replace("Z", "+00:00"))
        if resolved_at is not None
        else utc_now()
    )
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    market_outcome = MarketOutcome(
        market_ticker=market_ticker,
        resolved_at=parsed_resolved_at,
        outcome=parsed_outcome,
    )
    with session_scope(factory) as session:
        EvaluationRepository(session).save_outcome(market_outcome)
    typer.echo(f"recorded outcome: {market_ticker}={'YES' if parsed_outcome else 'NO'}")


@app.command("evaluate-run")
def evaluate_run(run_id: str) -> None:
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        evaluations = EvaluationRepository(session).evaluate_run(run_id)
    typer.echo(
        json.dumps(
            [evaluation.model_dump(mode="json") for evaluation in evaluations],
            indent=2,
        )
    )


@app.command("watch-outcomes")
def watch_outcomes(
    limit: Annotated[
        int,
        typer.Option(
            "--limit",
            min=1,
            help="Maximum completed runs to check.",
        ),
    ] = 100,
) -> None:
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    provider = KalshiOutcomeProvider(
        KalshiClient(
            base_url=settings.kalshi.base_url,
            timeout_seconds=settings.kalshi.timeout_seconds,
        )
    )
    result = asyncio.run(
        watch_resolved_outcomes(
            factory,
            provider,
            limit=limit,
        )
    )
    typer.echo(result.model_dump_json(indent=2))


@app.command("policy-report")
def policy_report(
    limit: Annotated[
        int | None,
        typer.Option(
            "--limit",
            min=1,
            help="Limit policy decisions and evaluations included in the report.",
        ),
    ] = None,
) -> None:
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    factory = create_session_factory(engine)
    with session_scope(factory) as session:
        repository = EvaluationRepository(session)
        decisions = repository.list_policy_decisions(limit=limit)
        evaluations = repository.list_policy_evaluations(limit=limit)
        summaries = summarize_all_policies(decisions, evaluations)
    typer.echo(render_policy_report(summaries, evaluations))


@app.command("replay")
def replay(
    records_path: Annotated[
        Path,
        typer.Argument(help="Replay JSONL file, manifest, or directory of JSONL shards."),
    ],
    summary_json: Annotated[
        Path | None,
        typer.Option(
            "--summary-json",
            help="Write the replay summary JSON to this path.",
        ),
    ] = None,
) -> None:
    settings = load_settings()
    blob_store = BlobStore(settings.storage.blob_dir)
    try:
        dataset = load_backtest_dataset_bundle(records_path)
        summary = asyncio.run(
            run_backtest(
                dataset.records,
                blob_store=blob_store,
                dataset=dataset.metadata,
            )
        )
    except (BacktestLeakageError, ValueError) as exc:
        raise typer.BadParameter(str(exc)) from exc
    payload = summary.model_dump_json(indent=2)
    if summary_json is not None:
        summary_json.write_text(f"{payload}\n", encoding="utf-8")
    typer.echo(payload)


@app.command("validate-replay")
def validate_replay(
    records_path: Annotated[
        Path,
        typer.Argument(help="Replay JSONL file, manifest, or directory of JSONL shards."),
    ],
) -> None:
    try:
        dataset = load_backtest_dataset_bundle(records_path)
        validation = validate_backtest_dataset(dataset)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    typer.echo(validation.model_dump_json(indent=2))
    if not validation.valid:
        raise typer.Exit(1)


@app.command("make-replay-record")
def make_replay_record(
    market_json: Annotated[
        Path,
        typer.Argument(help="Kalshi market JSON snapshot."),
    ],
    case_id: Annotated[
        str,
        typer.Option("--case-id", help="Stable replay case id."),
    ],
    as_of: Annotated[
        str,
        typer.Option("--as-of", help="Replay timestamp when this snapshot was knowable."),
    ],
    snapshot_at: Annotated[
        str,
        typer.Option("--snapshot-at", help="Timestamp when the snapshot was captured."),
    ],
    orderbook_json: Annotated[
        Path | None,
        typer.Option(
            "--orderbook-json",
            help="Optional Kalshi orderbook JSON snapshot.",
        ),
    ] = None,
    outcome: Annotated[
        str | None,
        typer.Option("--outcome", help="Resolved outcome: yes/true/1 or no/false/0."),
    ] = None,
    resolved_at: Annotated[
        str | None,
        typer.Option("--resolved-at", help="ISO timestamp for market resolution."),
    ] = None,
    output_jsonl: Annotated[
        Path | None,
        typer.Option("--output-jsonl", help="Append the record to this JSONL file."),
    ] = None,
) -> None:
    try:
        parsed_outcome = _parse_outcome(outcome) if outcome is not None else None
        payload = build_backtest_record_payload(
            raw_market=_read_json_object(market_json, label="market_json"),
            raw_orderbook=(
                _read_json_object(orderbook_json, label="orderbook_json")
                if orderbook_json is not None
                else None
            ),
            case_id=case_id,
            as_of=as_of,
            snapshot_at=snapshot_at,
            outcome=parsed_outcome,
            resolved_at=resolved_at,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    line = json.dumps(payload, sort_keys=True)
    if output_jsonl is None:
        typer.echo(line)
        return
    with output_jsonl.open("a", encoding="utf-8") as file:
        file.write(f"{line}\n")
    typer.echo(f"wrote replay record: {output_jsonl}")


def _parse_outcome(value: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"yes", "true", "1", "y"}:
        return True
    if normalized in {"no", "false", "0", "n"}:
        return False
    raise typer.BadParameter("outcome must be yes/true/1 or no/false/0")


def _read_json_object(path: Path, *, label: str) -> dict[str, JsonValue]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise typer.BadParameter(f"{label} must contain a JSON object")
    return {str(key): _json_value(value) for key, value in payload.items()}


def _json_value(value: object) -> JsonValue:
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    if isinstance(value, list):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    return str(value)


def _build_forecasting_engine(
    choice: ForecastEngineChoice,
    settings: Settings,
    *,
    llm_client: StructuredLLMClient | None = None,
) -> DeterministicForecastingEngine | StructuredLLMForecastingEngine:
    agents = load_agent_roster(settings.forecasting.agent_registry_path)
    if choice == ForecastEngineChoice.DETERMINISTIC:
        return DeterministicForecastingEngine(agents=agents)
    if choice == ForecastEngineChoice.LLM:
        return StructuredLLMForecastingEngine(
            client=llm_client or _build_llm_client(settings),
            prompts=PromptRegistry.from_dir(Path("prompts")),
            agents=agents,
        )
    raise typer.BadParameter(f"unknown forecasting engine: {choice}")


def _build_recommendation_config(settings: Settings) -> RecommendationConfig:
    """Carry configured decision and execution gates into the recommendation engine."""
    return RecommendationConfig(
        min_edge=settings.forecasting.min_recommendation_edge,
        uncertainty_buffer=settings.forecasting.uncertainty_buffer,
        order_quantity=settings.forecasting.order_quantity,
        max_quote_age_seconds=settings.forecasting.max_quote_age_seconds,
        kalshi_member_type=settings.forecasting.kalshi_member_type,
    )


def _build_llm_client(settings: Settings) -> StructuredLLMClient:
    llm_settings = settings.llm
    if llm_settings.provider == "vertex":
        return VertexGeminiStructuredClient.from_settings(llm_settings)
    raise typer.BadParameter(f"unsupported LLM provider for this project: {llm_settings.provider}")


def _trace_provider(client: StructuredLLMClient | None) -> LLMTraceProvider | None:
    return client if isinstance(client, LLMTraceProvider) else None
