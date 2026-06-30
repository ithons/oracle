from __future__ import annotations

from fastapi import FastAPI

from oracle import __version__
from oracle.market.urls import MarketIdentifierError, parse_market_identifier


def create_app() -> FastAPI:
    app = FastAPI(title="Oracle Forecasting", version=__version__)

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

    return app


app = create_app()
