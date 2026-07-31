from __future__ import annotations

import asyncio
import json
import subprocess
import threading
import time
import webbrowser
from collections.abc import Callable
from datetime import datetime
from functools import wraps
from pathlib import Path
from typing import Annotated

import httpx
import typer
from sqlalchemy.engine import make_url

from oracle.config import Settings, load_settings
from oracle.core.time import utc_now
from oracle.core.types import JsonValue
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
from oracle.llm.gemini import GeminiClientError
from oracle.market.compiler import MarketCompiler
from oracle.market.ingestion import MarketIngestionService
from oracle.market.kalshi_client import KalshiClient, KalshiClientError, parse_kalshi_market
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.observability.telemetry import StageTelemetryEvent
from oracle.orchestration.workflow import OracleWorkflow, RunExecutionMode
from oracle.persistence.blob_store import BlobStore
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.repositories import (
    EvaluationRepository,
    MarketSnapshotRepository,
    build_run_id,
)
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)
from oracle.reporting.markdown import render_terminal_report
from oracle.reporting.policy import render_policy_report
from oracle.research.gathering import ResearchGatheringError
from oracle.services.execution import (
    FileExecutionLease,
    OperationBusyError,
    execution_lease_path,
)
from oracle.services.forecasting import (
    ForecastRequest,
    ForecastRequestError,
    ForecastService,
    build_market_client,
    persist_forecast_result,
)
from oracle.services.preflight import FIRECRAWL_CREDIT_CEILING
from oracle.services.readiness import (
    ForecastModeError,
    ReadinessService,
    validate_real_forecast_mode,
)
from oracle.services.runtime import (
    ForecastEngineChoice,
    ResearchEngineChoice,
    RuntimeConfigurationError,
    build_forecasting_engine,
    build_llm_client,
    build_recommendation_config,
    build_research_engine,
    trace_provider,
)
from oracle.tools.executor import ToolExecutionError

app = typer.Typer(no_args_is_help=True)
experiment_app = typer.Typer(no_args_is_help=True)
app.add_typer(experiment_app, name="experiment")

def _exclusive_forecast_command[**P, R](command: Callable[P, R]) -> Callable[P, R]:
    @wraps(command)
    def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
        settings = load_settings()
        lease = FileExecutionLease(execution_lease_path(settings))
        try:
            lease.acquire()
        except OperationBusyError as exc:
            raise typer.BadParameter(str(exc)) from exc
        try:
            return command(*args, **kwargs)
        finally:
            lease.release()

    return wrapped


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
    report = ReadinessService(load_settings()).inspect()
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
) -> None:
    """Build and serve the local Oracle forecasting workbench."""
    _require_current_database()
    web_root = _repository_root() / "web"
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

    uvicorn.run(
        "oracle.api.app:app",
        host="127.0.0.1",
        port=port,
        reload=False,
        workers=1,
    )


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
@_exclusive_forecast_command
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
    settings = load_settings()
    try:
        response = asyncio.run(
            ForecastService(settings).run(
                ForecastRequest(
                    market=value,
                    market_json=market_json,
                    persist=persist,
                    forecast_engine=forecast_engine_choice,
                    research_engine=research_engine_choice,
                    smoke_test=smoke_test,
                    telemetry_sink=ConsoleTelemetrySink() if not json_output else None,
                )
            )
        )
    except Exception as exc:
        if isinstance(
            exc,
            (
                MarketIdentifierError,
                ForecastRequestError,
                ForecastModeError,
                RuntimeConfigurationError,
                KalshiClientError,
                GeminiClientError,
                ResearchGatheringError,
                ToolExecutionError,
            ),
        ):
            raise typer.BadParameter(str(exc)) from exc
        raise
    if response.run_id is not None:
        typer.echo(f"persisted run: {response.run_id}", err=json_output)
    if json_output:
        typer.echo(response.result.model_dump_json(indent=2))
    else:
        typer.echo(render_terminal_report(response.result))


@experiment_app.command("edge-audit")
@_exclusive_forecast_command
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
    confirm_live_cost: Annotated[
        bool,
        typer.Option(
            "--confirm-live-cost",
            help="Confirm live Gemini use and the bounded Firecrawl credit ceiling.",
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
    specs = experiment_config.markets[:limit] if limit is not None else experiment_config.markets
    _require_live_experiment_cost_confirmation(
        confirmed=confirm_live_cost,
        market_count=len(specs),
    )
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
            market_client = build_market_client(
                identifier_ticker=resolved_ticker,
                market_json=None,
                settings=settings,
                blob_store=blob_store,
            )
            llm_client = (
                build_llm_client(settings)
                if forecast_engine_choice is ForecastEngineChoice.LLM
                else None
            )
            result = asyncio.run(
                OracleWorkflow(
                    market_client=market_client,
                    research_engine=build_research_engine(
                        research_engine_choice,
                        settings,
                        blob_store,
                        llm_client=llm_client,
                    ),
                    forecasting_engine=build_forecasting_engine(
                        forecast_engine_choice,
                        settings,
                        llm_client=llm_client,
                    ),
                    recommendation_config=build_recommendation_config(settings),
                    telemetry_sink=ConsoleTelemetrySink() if verbose else None,
                    llm_trace_provider=trace_provider(llm_client),
                    execution_mode=RunExecutionMode.EXPERIMENT,
                ).run(resolved_ticker)
            )
            run_id = build_run_id(resolved_ticker, result.model_dump(mode="json"))
            if persist:
                persist_forecast_result(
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


def _require_live_experiment_cost_confirmation(
    *,
    confirmed: bool,
    market_count: int,
) -> None:
    if market_count <= 0:
        raise typer.BadParameter("the experiment contains no markets")
    if confirmed:
        return
    credit_ceiling = market_count * FIRECRAWL_CREDIT_CEILING
    raise typer.BadParameter(
        "Confirm live experiment cost with --confirm-live-cost. "
        f"This basket calls live Gemini for {market_count} markets and may use up to "
        f"{credit_ceiling} Firecrawl credits before cache hits."
    )


def _validate_real_forecast_mode(
    *,
    forecast_engine_choice: ForecastEngineChoice,
    research_engine_choice: ResearchEngineChoice,
    settings: Settings,
) -> None:
    try:
        validate_real_forecast_mode(
            forecast_engine_choice=forecast_engine_choice,
            research_engine_choice=research_engine_choice,
            settings=settings,
        )
    except ForecastModeError as exc:
        raise typer.BadParameter(str(exc)) from exc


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


def _require_current_database() -> None:
    settings = load_settings()
    parsed = make_url(settings.database.url)
    if parsed.drivername.startswith("sqlite"):
        database = parsed.database
        if database and database != ":memory:" and not Path(database).is_file():
            raise typer.BadParameter(
                f"database does not exist at {database}; run `uv run oracle init-db`"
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
            "run `uv run oracle init-db`"
        )


def _repository_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _prepare_frontend(web_root: Path, *, rebuild: bool) -> None:
    package = web_root / "package.json"
    if not package.is_file():
        raise typer.BadParameter(f"frontend manifest is missing: {package}")
    if not (web_root / "node_modules").is_dir():
        _run_npm(web_root, ("ci",))
    if rebuild or _frontend_build_required(web_root):
        _run_npm(web_root, ("run", "build"))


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
