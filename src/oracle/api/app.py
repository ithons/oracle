from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import HTMLResponse, JSONResponse
from sqlalchemy.engine import make_url
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from oracle import __version__
from oracle.api.ui import render_ledger, render_market, render_run, render_setup
from oracle.config import load_settings
from oracle.core.types import JsonValue
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.persistence.migrations import MIGRATIONS, current_schema_version
from oracle.persistence.repositories import InspectionRepository
from oracle.persistence.session import create_db_engine, create_session_factory, session_scope


class DatabaseNotReadyError(RuntimeError):
    pass


def create_app(session_factory: sessionmaker[Session] | None = None) -> FastAPI:
    app = FastAPI(title="Oracle Forecasting", version=__version__)
    factory = session_factory

    def get_session_factory() -> sessionmaker[Session]:
        nonlocal factory
        if factory is None:
            factory = _default_session_factory()
        return factory

    @app.get("/health", response_model=None)
    async def health() -> dict[str, str] | JSONResponse:
        try:
            with session_scope(get_session_factory()) as session:
                InspectionRepository(session).list_runs(limit=1)
        except (DatabaseNotReadyError, SQLAlchemyError) as exc:
            return JSONResponse(
                status_code=503,
                content={"status": "setup_required", "version": __version__, "detail": str(exc)},
            )
        return {"status": "ok", "version": __version__}

    @app.get("/markets/parse")
    async def parse_market(value: str) -> dict[str, str]:
        try:
            identifier = parse_market_identifier(value)
        except MarketIdentifierError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {
            "status": "ok",
            "ticker": identifier.ticker,
            "source": identifier.source,
        }

    @app.get("/", response_class=HTMLResponse)
    async def ui_index(
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
        view: Literal["all", "attention", "resolved"] = "all",
        q: Annotated[str, Query(max_length=160)] = "",
    ) -> HTMLResponse:
        try:
            with session_scope(get_session_factory()) as session:
                runs = InspectionRepository(session).list_runs(limit=limit)
        except (DatabaseNotReadyError, SQLAlchemyError) as exc:
            return HTMLResponse(render_setup(str(exc)), status_code=503)
        return HTMLResponse(render_ledger(runs, view=view, query=q))

    @app.get("/ui/markets/{market_ticker}", response_class=HTMLResponse)
    async def ui_market_detail(
        market_ticker: str,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> HTMLResponse:
        with session_scope(_ready_factory(get_session_factory)) as session:
            runs = InspectionRepository(session).list_market_runs(market_ticker, limit=limit)
        if not runs:
            raise HTTPException(status_code=404, detail=f"unknown market: {market_ticker}")
        return HTMLResponse(render_market(runs, market_ticker))

    @app.get("/ui/runs/{run_id}", response_class=HTMLResponse)
    async def ui_run_detail(run_id: str) -> HTMLResponse:
        with session_scope(_ready_factory(get_session_factory)) as session:
            repository = InspectionRepository(session)
            payload = repository.get_run_detail(run_id)
            evaluations = repository.get_run_evaluations(run_id)
        if payload is None or evaluations is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return HTMLResponse(render_run(payload, evaluations))

    @app.get("/runs")
    async def list_runs(
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
    ) -> dict[str, object]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            runs = InspectionRepository(session).list_runs(limit=limit)
        return {"runs": list(runs)}

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, JsonValue]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            payload = InspectionRepository(session).get_run_detail(run_id)
        if payload is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return payload

    @app.get("/runs/{run_id}/evaluations")
    async def get_run_evaluations(run_id: str) -> dict[str, object]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            evaluations = InspectionRepository(session).get_run_evaluations(run_id)
        if evaluations is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return {"run_id": run_id, "evaluations": list(evaluations)}

    @app.get("/markets/{market_ticker}/outcome")
    async def get_market_outcome(market_ticker: str) -> dict[str, JsonValue]:
        with session_scope(_ready_factory(get_session_factory)) as session:
            outcome = InspectionRepository(session).get_market_outcome(market_ticker)
        if outcome is None:
            raise HTTPException(
                status_code=404,
                detail=f"no outcome recorded for market: {market_ticker}",
            )
        return outcome

    return app


def _ready_factory(
    factory_provider: Callable[[], sessionmaker[Session]],
) -> sessionmaker[Session]:
    try:
        factory = factory_provider()
    except (DatabaseNotReadyError, SQLAlchemyError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return factory


def _default_session_factory() -> sessionmaker[Session]:
    settings = load_settings()
    database_url = settings.database.url
    parsed = make_url(database_url)
    if parsed.drivername.startswith("sqlite"):
        database = parsed.database
        database_missing = (
            database is not None
            and database not in {"", ":memory:"}
            and not Path(database).is_file()
        )
        if database_missing:
            raise DatabaseNotReadyError(
                f"database does not exist at {database}; run `uv run oracle init-db`"
            )

    engine = create_db_engine(database_url)
    expected_version = max(migration.version for migration in MIGRATIONS)
    try:
        with engine.connect() as connection:
            actual_version = current_schema_version(connection)
    except SQLAlchemyError:
        engine.dispose()
        raise
    if actual_version != expected_version:
        engine.dispose()
        raise DatabaseNotReadyError(
            f"database schema is version {actual_version}, expected {expected_version}; "
            "run `uv run oracle init-db`"
        )
    return create_session_factory(engine)


app = create_app()
