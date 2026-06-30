from __future__ import annotations

import json
from pathlib import Path

import typer

from oracle.config import load_settings
from oracle.market.compiler import MarketCompiler
from oracle.market.kalshi_client import parse_kalshi_market
from oracle.market.urls import MarketIdentifierError, parse_market_identifier

app = typer.Typer(no_args_is_help=True)


@app.command()
def doctor() -> None:
    settings = load_settings()
    typer.echo(f"config ok: llm={settings.llm.provider}/{settings.llm.model}")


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


@app.command()
def forecast(value: str) -> None:
    identifier = parse_market_identifier(value)
    typer.echo(
        "Forecast workflow is scaffolded. Configure concrete Kalshi, research, and LLM "
        f"adapters to run market {identifier.ticker}."
    )
