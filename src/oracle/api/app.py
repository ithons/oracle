from __future__ import annotations

from html import escape

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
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

    @app.get("/", response_class=HTMLResponse)
    async def ui_index(limit: int = 50) -> HTMLResponse:
        with session_scope(get_session_factory()) as session:
            runs = InspectionRepository(session).list_runs(limit=limit)
        return HTMLResponse(_render_index(runs))

    @app.get("/ui/runs/{run_id}", response_class=HTMLResponse)
    async def ui_run_detail(run_id: str) -> HTMLResponse:
        with session_scope(get_session_factory()) as session:
            payload = InspectionRepository(session).get_run_detail(run_id)
            evaluations = InspectionRepository(session).get_run_evaluations(run_id)
        if payload is None or evaluations is None:
            raise HTTPException(status_code=404, detail=f"unknown run: {run_id}")
        return HTMLResponse(_render_run_detail(payload, evaluations))

    @app.get("/runs")
    async def list_runs(limit: int = 50) -> dict[str, object]:
        with session_scope(get_session_factory()) as session:
            runs = InspectionRepository(session).list_runs(limit=limit)
        return {"runs": list(runs)}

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


def _render_index(runs: tuple[dict[str, JsonValue], ...]) -> str:
    rows = "\n".join(_run_row(run) for run in runs) or (
        "<tr><td colspan=\"7\">No persisted forecast runs.</td></tr>"
    )
    return _page(
        "Oracle Runs",
        f"""
        <header>
          <h1>Oracle Runs</h1>
          <p>{len(runs)} persisted runs</p>
        </header>
        <main>
          <table>
            <thead>
              <tr>
                <th>Run</th>
                <th>Market</th>
                <th>Title</th>
                <th>Status</th>
                <th>Final</th>
                <th>Action</th>
                <th>Created</th>
              </tr>
            </thead>
            <tbody>{rows}</tbody>
          </table>
        </main>
        """,
    )


def _render_run_detail(
    run: dict[str, JsonValue],
    evaluations: tuple[dict[str, JsonValue], ...],
) -> str:
    aggregation_rows = "\n".join(
        _aggregation_row(aggregation)
        for aggregation in _dict_list(run.get("aggregations"))
    )
    evaluation_rows = "\n".join(_evaluation_row(evaluation) for evaluation in evaluations) or (
        "<tr><td colspan=\"4\">No evaluations recorded.</td></tr>"
    )
    counts = _dict(run.get("counts"))
    return _page(
        str(run["id"]),
        f"""
        <header>
          <a class="back" href="/">Runs</a>
          <h1>{_h(run.get("market_ticker"))}</h1>
          <p>{_h(_dict(run.get("market")).get("title", "unknown"))}</p>
        </header>
        <main class="stack">
          <section>
            <h2>Run</h2>
            <dl>
              <dt>Status</dt><dd>{_h(run.get("status"))}</dd>
              <dt>Config</dt><dd><code>{_h(run.get("config_hash"))}</code></dd>
              <dt>Created</dt><dd>{_h(run.get("created_at"))}</dd>
              <dt>Completed</dt><dd>{_h(run.get("completed_at"))}</dd>
              <dt>Forecasts</dt><dd>{_h(counts.get("forecasts"))}</dd>
              <dt>Evidence claims</dt><dd>{_h(counts.get("evidence_claims"))}</dd>
              <dt>Tool calls</dt><dd>{_h(counts.get("tool_calls"))}</dd>
            </dl>
          </section>
          <section>
            <h2>Aggregations</h2>
            <table>
              <thead>
                <tr><th>Phase</th><th>Probability</th><th>Interval</th><th>Method</th></tr>
              </thead>
              <tbody>{aggregation_rows}</tbody>
            </table>
          </section>
          <section>
            <h2>Evaluations</h2>
            <table>
              <thead>
                <tr><th>Phase</th><th>Brier</th><th>Log loss</th><th>Bucket</th></tr>
              </thead>
              <tbody>{evaluation_rows}</tbody>
            </table>
          </section>
        </main>
        """,
    )


def _run_row(run: dict[str, JsonValue]) -> str:
    run_id = str(run["id"])
    return f"""
    <tr>
      <td><a href="/ui/runs/{escape(run_id)}">{escape(run_id[:10])}</a></td>
      <td><code>{_h(run.get("market_ticker"))}</code></td>
      <td>{_h(run.get("title"))}</td>
      <td>{_h(run.get("status"))}</td>
      <td>{_format_probability(run.get("final_probability"))}</td>
      <td>{_h(run.get("recommendation"))}</td>
      <td>{_h(run.get("created_at"))}</td>
    </tr>
    """


def _aggregation_row(aggregation: dict[str, JsonValue]) -> str:
    return f"""
    <tr>
      <td>{_h(aggregation.get("phase"))}</td>
      <td>{_format_probability(aggregation.get("probability"))}</td>
      <td>
        {_format_probability(aggregation.get("interval_lower"))}
        to {_format_probability(aggregation.get("interval_upper"))}
      </td>
      <td>{_h(aggregation.get("method"))}</td>
    </tr>
    """


def _evaluation_row(evaluation: dict[str, JsonValue]) -> str:
    return f"""
    <tr>
      <td>{_h(evaluation.get("phase"))}</td>
      <td>{_format_float(evaluation.get("brier_score"))}</td>
      <td>{_format_float(evaluation.get("log_loss"))}</td>
      <td>{_h(evaluation.get("calibration_bucket"))}</td>
    </tr>
    """


def _page(title: str, body: str) -> str:
    return f"""
    <!doctype html>
    <html lang="en">
      <head>
        <meta charset="utf-8">
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <title>{escape(title)}</title>
        <style>
          :root {{
            color-scheme: light;
            --border: #d7dce2;
            --muted: #5d6875;
            --text: #18202a;
            --surface: #f6f8fa;
            --accent: #0f766e;
          }}
          body {{
            margin: 0;
            color: var(--text);
            background: #ffffff;
            font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, sans-serif;
            font-size: 14px;
            line-height: 1.45;
          }}
          header {{
            padding: 24px 32px 16px;
            border-bottom: 1px solid var(--border);
            background: var(--surface);
          }}
          main {{
            padding: 24px 32px;
          }}
          h1, h2, p {{
            margin: 0;
          }}
          h1 {{
            font-size: 24px;
            font-weight: 650;
          }}
          h2 {{
            margin-bottom: 10px;
            font-size: 15px;
            font-weight: 650;
          }}
          p {{
            margin-top: 4px;
            color: var(--muted);
          }}
          table {{
            width: 100%;
            border-collapse: collapse;
            table-layout: fixed;
          }}
          th, td {{
            padding: 9px 10px;
            border-bottom: 1px solid var(--border);
            text-align: left;
            vertical-align: top;
            overflow-wrap: anywhere;
          }}
          th {{
            color: var(--muted);
            background: var(--surface);
            font-size: 12px;
            font-weight: 650;
          }}
          a {{
            color: var(--accent);
            text-decoration: none;
          }}
          code {{
            font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
            font-size: 12px;
          }}
          dl {{
            display: grid;
            grid-template-columns: 160px 1fr;
            gap: 8px 16px;
            margin: 0;
          }}
          dt {{
            color: var(--muted);
          }}
          dd {{
            margin: 0;
          }}
          section {{
            margin-bottom: 28px;
          }}
          .back {{
            display: inline-block;
            margin-bottom: 8px;
            font-size: 13px;
          }}
          .stack {{
            max-width: 1180px;
          }}
        </style>
      </head>
      <body>{body}</body>
    </html>
    """


def _dict(value: JsonValue) -> dict[str, JsonValue]:
    return value if isinstance(value, dict) else {}


def _dict_list(value: JsonValue) -> list[dict[str, JsonValue]]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _format_probability(value: JsonValue) -> str:
    return f"{value:.1%}" if isinstance(value, (int, float)) else "n/a"


def _format_float(value: JsonValue) -> str:
    return f"{value:.4f}" if isinstance(value, (int, float)) else "n/a"


def _h(value: object) -> str:
    return escape("n/a" if value is None else str(value))


def _default_session_factory() -> sessionmaker[Session]:
    settings = load_settings()
    engine = create_db_engine(settings.database.url)
    create_schema(engine)
    return create_session_factory(engine)


app = create_app()
