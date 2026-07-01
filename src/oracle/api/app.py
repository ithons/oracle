from __future__ import annotations

from fastapi import FastAPI, HTTPException
from sqlalchemy.orm import Session, sessionmaker

from oracle import __version__
from oracle.config import load_settings
from oracle.core.types import JsonValue
from oracle.market.urls import MarketIdentifierError, parse_market_identifier
from oracle.persistence.repositories import InspectionRepository
from oracle.persistence.session import (
    create_db_engine,
    create_schema,
    create_session_factory,
    session_scope,
)


def create_app(session_factory: sessionmaker[Session] | None = None) -> FastAPI:
    app = FastAPI(title="Oracle Forecasting", version=__version__)
    factory = session_factory

    def get_session_factory() -> sessionmaker[Session]:
        nonlocal factory
        if factory is not None:
            return factory
        factory = _default_session_factory()
        return factory

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok", "version": __version__}

    @app.get("/markets/parse")
    async def parse_market(value: str) -> dict[str, str]:
        try:
            identifier = parse_market_identifier(value)
        except MarketIdentifierError as exc:
            return {"status": "error", "message": str(exc)}
        return {
            "status": "ok",
            "ticker": identifier.ticker,
            "source": identifier.source,
        }

    @app.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, JsonValue]:
        with session_scope(get_session_factory()) as session:
            payload = InspectionRepository(session).get_run_detail(run_id)
        if payload is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return payload

    @app.get("/runs/{run_id}/evaluations")
    async def get_run_evaluations(run_id: str) -> dict[str, object]:
        with session_scope(get_session_factory()) as session:
            evaluations = InspectionRepository(session).get_run_evaluations(run_id)
        if evaluations is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return {"run_id": run_id, "evaluations": list(evaluations)}

    @app.get("/markets/{market_ticker}/outcome")
    async def get_market_outcome(market_ticker: str) -> dict[str, JsonValue]:
        with session_scope(get_session_factory()) as session:
            outcome = InspectionRepository(session).get_market_outcome(market_ticker)
        if outcome is None:
            raise HTTPException(
                status_code=404,
                detail=f"no outcome recorded for market: {market_ticker}",
            )
        return outcome

    return app


def _default_session_factory() -> sessionmaker[Session]:
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    return create_session_factory(engine)


app = create_app()
