# ruff: noqa: E501
from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Sequence
from html import escape
from urllib.parse import quote

from oracle.core.types import JsonValue

# Embedded CSS stays beside the server-rendered markup so the UI remains a single asset.


def render_ledger(
    runs: Sequence[dict[str, JsonValue]],
    *,
    view: str = "all",
    query: str = "",
) -> str:
    visible = [run for run in runs if _matches(run, view=view, query=query)]
    resolved = sum(bool(run.get("outcome_available")) for run in runs)
    evaluated = sum(bool(run.get("evaluation_available")) for run in runs)
    attention = sum(bool(_attention_reasons(run)) for run in runs)
    summary = f"{len(runs)} forecasts | {resolved} resolved | "
    summary += f"{evaluated} scored" if evaluated else "performance not measurable"
    content = f"""
      <header class="page-head">
        <div>
          <p class="eyebrow">Oracle / truth ledger</p>
          <h1>What deserves belief?</h1>
          <p class="lede">{_h(summary)}</p>
        </div>
        <div class="attention-count" data-state="{'warn' if attention else 'ok'}">
          <span>{attention}</span> need attention
        </div>
      </header>
      <form class="filters" method="get" aria-label="Filter forecast runs">
        <label>Find a market
          <input name="q" value="{_h(query)}" placeholder="Ticker or question">
        </label>
        <label>View
          <select name="view">
            {_option("all", "All runs", view)}
            {_option("attention", "Needs attention", view)}
            {_option("resolved", "Resolved", view)}
          </select>
        </label>
        <button type="submit">Apply</button>
      </form>
      <section aria-labelledby="ledger-heading">
        <div class="section-head">
          <h2 id="ledger-heading">Forecast ledger</h2>
          <span>{len(visible)} shown</span>
        </div>
        {_ledger_table(visible)}
      </section>
    """
    return _page("Truth ledger", content)


def render_market(runs: Sequence[dict[str, JsonValue]], market_ticker: str) -> str:
    title = str(runs[0].get("title") or market_ticker) if runs else market_ticker
    content = f"""
      <header class="page-head">
        <div>
          <a class="back" href="/">Forecast ledger</a>
          <p class="eyebrow">Market cohort / {_h(market_ticker)}</p>
          <h1>{_h(title)}</h1>
          <p class="lede">Every persisted run for this market, newest first.</p>
        </div>
        <div class="attention-count"><span>{len(runs)}</span> runs</div>
      </header>
      <section aria-labelledby="cohort-heading">
        <div class="section-head">
          <h2 id="cohort-heading">Cohort comparison</h2>
          <span>Blind belief, final belief, and gate result</span>
        </div>
        {_cohort_table(runs)}
      </section>
    """
    return _page(f"{market_ticker} cohort", content)


def render_run(
    run: dict[str, JsonValue],
    evaluations: Sequence[dict[str, JsonValue]],
) -> str:
    market = _dict(run.get("market"))
    ticker = str(run.get("market_ticker") or run.get("requested_market") or "Unknown market")
    title = str(market.get("title") or ticker)
    aggregations = _dict_list(run.get("aggregations"))
    blind = _phase(aggregations, "blind_revision")
    final = _phase(aggregations, "market_aware") or _last(aggregations)
    reveals = _dict_list(run.get("market_reveals"))
    forecast_reveal = reveals[0] if reveals else {}
    decision_reveal = reveals[-1] if reveals else {}
    recommendation = _dict(run.get("recommendation"))
    diagnostics = _dict(recommendation.get("diagnostics"))
    reasons = _attention_reasons(run)
    content = f"""
      <header class="run-head">
        <div>
          <a class="back" href="/ui/markets/{quote(ticker, safe='')}">{_h(ticker)} cohort</a>
          <p class="eyebrow">Run / {_h(str(run.get('id'))[:12])}</p>
          <h1>{_h(title)}</h1>
          <p class="lede">{_status(run.get('status'))} | {_h(run.get('created_at'))}</p>
        </div>
        {_attention_panel(reasons)}
      </header>
      {_belief_seam(blind, final, forecast_reveal, decision_reveal, recommendation)}
      <div class="run-grid">
        <div>
          {_recommendation_section(recommendation, diagnostics)}
          {_evidence_section(run)}
          {_forecast_section(run)}
        </div>
        <aside aria-label="Run integrity">
          {_research_section(run)}
          {_stage_section(run)}
          {_outcome_section(run, evaluations)}
          {_provenance_section(run)}
        </aside>
      </div>
    """
    return _page(f"Run {run.get('id')}", content)


def render_setup(message: str) -> str:
    content = f"""
      <header class="page-head">
        <div>
          <p class="eyebrow">Oracle / truth ledger</p>
          <h1>No ledger yet.</h1>
          <p class="lede">The inspection service never creates or migrates data.</p>
        </div>
      </header>
      <section class="empty-state" aria-labelledby="setup-heading">
        <p class="eyebrow">Setup required</p>
        <h2 id="setup-heading">Initialize an empty database explicitly.</h2>
        <pre><code>uv run oracle init-db</code></pre>
        <p>{_h(message)}</p>
      </section>
    """
    return _page("Setup required", content)


def _ledger_table(runs: Sequence[dict[str, JsonValue]]) -> str:
    if not runs:
        return _empty("No forecast runs match this view.")
    groups: dict[str, list[dict[str, JsonValue]]] = defaultdict(list)
    for run in runs:
        groups[str(run.get("market_ticker") or run.get("requested_market") or "Unknown")].append(
            run
        )
    bodies: list[str] = []
    for ticker, market_runs in groups.items():
        title = market_runs[0].get("title") or ticker
        bodies.append(
            f'<tbody><tr class="market-group"><th colspan="7" scope="rowgroup">'
            f'<a href="/ui/markets/{quote(ticker, safe="")}">{_h(ticker)}</a>'
            f"<span>{_h(title)}</span></th></tr>"
            + "".join(_run_row(run) for run in market_runs)
            + "</tbody>"
        )
    return f"""
      <div class="table-wrap"><table>
        <caption class="sr-only">Persisted forecast runs grouped by market</caption>
        <thead><tr>
          <th scope="col">Run</th><th scope="col">Blind</th><th scope="col">Final</th>
          <th scope="col">Shift</th><th scope="col">Gate</th>
          <th scope="col">Research</th><th scope="col">Outcome</th>
        </tr></thead>
        {''.join(bodies)}
      </table></div>
    """


def _cohort_table(runs: Sequence[dict[str, JsonValue]]) -> str:
    if not runs:
        return _empty("No runs are persisted for this market.")
    rows = "".join(_run_row(run) for run in runs)
    return f"""
      <div class="table-wrap"><table>
        <caption class="sr-only">Run comparison for one market</caption>
        <thead><tr>
          <th scope="col">Run</th><th scope="col">Blind</th><th scope="col">Final</th>
          <th scope="col">Shift</th><th scope="col">Gate</th>
          <th scope="col">Research</th><th scope="col">Outcome</th>
        </tr></thead><tbody>{rows}</tbody>
      </table></div>
    """


def _run_row(run: dict[str, JsonValue]) -> str:
    run_id = str(run.get("id") or "unknown")
    raw = _number(run.get("raw_blind_probability"))
    final = _number(run.get("final_probability"))
    shift = final - raw if raw is not None and final is not None else None
    failures = _int(run.get("tool_failure_count"))
    research_failures = _int(run.get("research_failure_count"))
    research = "complete" if not failures and not research_failures else "degraded"
    if failures or research_failures:
        research += f" / {failures + research_failures} failed"
    outcome = run.get("outcome")
    outcome_text = "YES" if outcome is True else "NO" if outcome is False else "pending"
    attention = _attention_reasons(run)
    return f"""
      <tr>
        <th scope="row"><a href="/ui/runs/{quote(run_id, safe='')}">{_h(run_id[:10])}</a>
          <small>{_h(run.get('created_at'))}</small></th>
        <td class="number belief">{_prob(raw)}</td>
        <td class="number reveal">{_prob(final)}</td>
        <td class="number">{_signed_prob(shift)}</td>
        <td>{_gate(run.get('recommendation'), run.get('recommendation_rejection_reason'))}</td>
        <td>{_h(research)}</td>
        <td>{_h(outcome_text)}{_attention_marker(attention)}</td>
      </tr>
    """


def _belief_seam(
    blind: dict[str, JsonValue],
    final: dict[str, JsonValue],
    forecast_reveal: dict[str, JsonValue],
    decision_reveal: dict[str, JsonValue],
    recommendation: dict[str, JsonValue],
) -> str:
    market_probability = _market_probability(forecast_reveal)
    decision_probability = _market_probability(decision_reveal)
    return f"""
      <section class="belief-seam" aria-labelledby="conclusion-heading">
        <h2 class="sr-only" id="conclusion-heading">Forecast conclusion</h2>
        <div class="blind-side">
          <p class="eyebrow">Blind evidence</p>
          <strong>{_prob(blind.get('probability'))}</strong>
          <span>{_interval(blind)}</span>
          <small>Agents aggregated before price exposure</small>
        </div>
        <div class="seam-label">
          <span>price revealed</span>
          <b>{_prob(market_probability)}</b>
        </div>
        <div class="reveal-side">
          <p class="eyebrow">Price-aware conclusion</p>
          <strong>{_prob(final.get('probability'))}</strong>
          <span>{_interval(final)}</span>
          <small>Decision quote {_prob(decision_probability)}</small>
        </div>
        <div class="gate-result">
          <span>Gate</span><strong>{_h(recommendation.get('action') or 'not reached')}</strong>
        </div>
      </section>
    """


def _recommendation_section(
    recommendation: dict[str, JsonValue], diagnostics: dict[str, JsonValue]
) -> str:
    audit = _dict(diagnostics.get("edge_audit"))
    reason = audit.get("primary_rejection_reason")
    action = recommendation.get("action") or "not reached"
    side = (
        "yes"
        if action == "BUY YES"
        else "no"
        if action == "BUY NO"
        else str(audit.get("primary_blocked_side") or "yes").lower()
    )
    side_audit = _dict(audit.get(side))
    rows = [
        ("Audited side", side.upper()),
        ("Executable quote", _prob(side_audit.get("executable_price"))),
        ("Model probability", _prob(side_audit.get("probability"))),
        ("Conservative probability", _prob(side_audit.get("conservative_probability"))),
        ("Model edge", _signed_prob(recommendation.get("expected_edge"))),
        ("Conservative edge", _signed_prob(recommendation.get("conservative_edge"))),
        ("Fee per contract", _money(side_audit.get("fee_per_contract"))),
        ("Break-even probability", _prob(side_audit.get("break_even_probability"))),
        ("Available quantity", _plain(side_audit.get("available_quantity"))),
        ("Order quantity", _plain(diagnostics.get("order_quantity"))),
        ("Quote age", _seconds(diagnostics.get("quote_age_seconds"))),
    ]
    return f"""
      <section class="ledger-section" aria-labelledby="gate-heading">
        <div class="section-head"><h2 id="gate-heading">Recommendation gate</h2>
          <span>{_h(reason or 'all gates cleared')}</span></div>
        <div class="decision-line"><strong>{_h(action)}</strong>
          <span>{_h(reason or 'actionable')}</span></div>
        <dl class="math-grid">{''.join(_definition(label, value) for label, value in rows)}</dl>
      </section>
    """


def _evidence_section(run: dict[str, JsonValue]) -> str:
    claims = _dict_list(run.get("evidence_claims"))
    if not claims:
        body = _empty("No evidence claims were persisted.")
    else:
        rows = "".join(
            f"<tr><td>{_h(claim.get('stance'))}</td><td>{_h(claim.get('text'))}</td>"
            f"<td>{_source_cell(claim)}</td>"
            f"<td class='number'>{_prob(claim.get('credibility'))}</td></tr>"
            for claim in claims
        )
        body = f"""
          <div class="table-wrap"><table><caption class="sr-only">Evidence claims</caption>
          <thead><tr><th scope="col">Stance</th><th scope="col">Claim</th>
          <th scope="col">Source</th><th scope="col">Credibility</th></tr></thead>
          <tbody>{rows}</tbody></table></div>
        """
    return f"""
      <section class="ledger-section" aria-labelledby="evidence-heading">
        <div class="section-head"><h2 id="evidence-heading">Evidence ledger</h2>
          <span>{len(claims)} claims</span></div>{body}
      </section>
    """


def _forecast_section(run: dict[str, JsonValue]) -> str:
    forecasts = _dict_list(run.get("forecasts"))
    rows = "".join(
        f"<tr><td>{_h(item.get('phase'))}</td><td>{_h(_forecast_agent(item))}</td>"
        f"<td class='number'>{_prob(item.get('probability'))}</td>"
        f"<td>{_prob(item.get('interval_lower'))} to "
        f"{_prob(item.get('interval_upper'))}</td></tr>"
        for item in forecasts
    )
    body = (
        f"<div class='table-wrap'><table><caption class='sr-only'>Agent forecasts</caption>"
        "<thead><tr><th scope='col'>Phase</th><th scope='col'>Agent</th>"
        "<th scope='col'>Belief</th><th scope='col'>Interval</th></tr></thead>"
        f"<tbody>{rows}</tbody></table></div>"
        if rows
        else _empty("No agent forecasts were persisted.")
    )
    return f"""
      <details class="ledger-section"><summary>Agent forecast trace <span>{len(forecasts)}</span></summary>
        {body}
      </details>
    """


def _research_section(run: dict[str, JsonValue]) -> str:
    tools = _dict_list(run.get("tool_calls"))
    failed = [item for item in tools if item.get("error")]
    counts = _dict(run.get("counts"))
    return f"""
      <section class="side-section" aria-labelledby="research-heading">
        <div class="section-head"><h2 id="research-heading">Research integrity</h2>
          <span>{len(failed)} failed</span></div>
        <dl>{_definition('Research tasks', _plain(counts.get('research_tasks')))}
          {_definition('Evidence claims', _plain(counts.get('evidence_claims')))}
          {_definition('Tool calls', str(len(tools)))}
          {_definition('Failed tasks', _plain(counts.get('research_failures')))}
          {_definition('Failed tools', str(len(failed)))}</dl>
        {''.join(f'<p class="fault">{_h(item.get("tool_id"))}: {_h(item.get("error"))}</p>' for item in failed)}
      </section>
    """


def _stage_section(run: dict[str, JsonValue]) -> str:
    stages = _dict_list(run.get("stages"))
    items = "".join(
        f"<li data-state='{_h(stage.get('status'))}'><span>{_h(stage.get('name'))}</span>"
        f"<b>{_h(stage.get('status'))}</b><small>{_duration(stage.get('duration_ms'))}</small></li>"
        for stage in stages
    )
    return f"""
      <section class="side-section" aria-labelledby="stages-heading">
        <div class="section-head"><h2 id="stages-heading">Pipeline trace</h2>
          <span>{len(stages)} stages</span></div>
        <ol class="stage-list">{items or '<li>No terminal stages persisted.</li>'}</ol>
      </section>
    """


def _outcome_section(
    run: dict[str, JsonValue], evaluations: Sequence[dict[str, JsonValue]]
) -> str:
    outcome = _dict(run.get("outcome"))
    result = outcome.get("outcome")
    label = "YES" if result is True else "NO" if result is False else "Pending"
    scores = "".join(
        _definition(
            str(item.get("phase")),
            f"Brier {_plain(item.get('brier_score'))} / log {_plain(item.get('log_loss'))}",
        )
        for item in evaluations
    )
    return f"""
      <section class="side-section" aria-labelledby="outcome-heading">
        <div class="section-head"><h2 id="outcome-heading">Outcome</h2><span>{_h(label)}</span></div>
        <dl>{_definition('Settled', _plain(outcome.get('resolved_at')))}{scores}</dl>
        {'' if evaluations else '<p class="muted">Performance is not measurable yet.</p>'}
      </section>
    """


def _provenance_section(run: dict[str, JsonValue]) -> str:
    calls = _dict_list(run.get("llm_calls"))
    config = _dict(run.get("config_snapshot"))
    provenance = {
        "config": config,
        "llm_calls": calls,
        "market_reveals": _dict_list(run.get("market_reveals")),
    }
    return f"""
      <details class="side-section provenance"><summary>Provenance and hashes
        <span>{len(calls)} LLM calls</span></summary>
        <pre><code>{_h(json.dumps(provenance, indent=2, sort_keys=True))}</code></pre>
      </details>
    """


def _page(title: str, content: str) -> str:
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light">
  <title>{_h(title)} | Oracle</title>
  <style>{_CSS}</style>
</head>
<body>
  <a class="skip" href="#main">Skip to content</a>
  <div class="app-shell">
    <nav class="rail" aria-label="Primary">
      <a class="wordmark" href="/" aria-label="Oracle truth ledger">O<span>RCL</span></a>
      <div><a aria-current="page" href="/">Ledger</a><a href="/docs">API</a></div>
      <p>Evidence before confidence.</p>
    </nav>
    <main id="main">{content}</main>
  </div>
</body>
</html>"""


def _matches(run: dict[str, JsonValue], *, view: str, query: str) -> bool:
    if view == "attention" and not _attention_reasons(run):
        return False
    if view == "resolved" and not run.get("outcome_available"):
        return False
    needle = query.strip().casefold()
    if not needle:
        return True
    haystack = " ".join(
        str(run.get(key) or "") for key in ("market_ticker", "requested_market", "title")
    ).casefold()
    return needle in haystack


def _attention_reasons(run: dict[str, JsonValue]) -> list[str]:
    reasons: list[str] = []
    status = run.get("status")
    if status in {"failed", "invalidated"}:
        reasons.append(str(run.get("error_type") or status))
    elif status != "completed":
        reasons.append(f"run {status or 'unknown'}")
    if _int(run.get("tool_failure_count")):
        reasons.append("research failures")
    if _int(run.get("research_failure_count")):
        reasons.append("research tasks failed")
    if (
        status == "completed"
        and _int(run.get("research_task_count"))
        and not _int(run.get("evidence_claim_count"))
    ):
        reasons.append("no evidence claims")
    if status == "completed" and run.get("final_probability") is None:
        reasons.append("missing conclusion")
    if run.get("recommendation") == "NO EDGE" and not run.get(
        "recommendation_rejection_reason"
    ):
        reasons.append("gate reason missing")
    return reasons


def _attention_panel(reasons: Sequence[str]) -> str:
    if not reasons:
        return '<div class="attention-count" data-state="ok"><span>0</span> integrity flags</div>'
    return (
        '<div class="attention-count" data-state="warn"><span>'
        f"{len(reasons)}</span> {'; '.join(_h(reason) for reason in reasons)}</div>"
    )


def _attention_marker(reasons: Sequence[str]) -> str:
    return f'<small class="fault"> / {_h(", ".join(reasons))}</small>' if reasons else ""


def _gate(action: JsonValue, reason: JsonValue) -> str:
    label = str(action or "not reached")
    detail = f"<small>{_h(reason)}</small>" if reason else ""
    return f'<span class="gate" data-action="{_h(label)}">{_h(label)}</span>{detail}'


def _status(value: JsonValue) -> str:
    return str(value or "unknown").upper()


def _phase(
    aggregations: Sequence[dict[str, JsonValue]], phase: str
) -> dict[str, JsonValue]:
    return next((item for item in aggregations if item.get("phase") == phase), {})


def _last(items: Sequence[dict[str, JsonValue]]) -> dict[str, JsonValue]:
    return items[-1] if items else {}


def _market_probability(reveal: dict[str, JsonValue]) -> float | None:
    yes_bid = _number(reveal.get("yes_bid"))
    yes_ask = _number(reveal.get("yes_ask"))
    if yes_bid is not None and yes_ask is not None:
        return (yes_bid + yes_ask) / 2
    return yes_ask if yes_ask is not None else yes_bid


def _forecast_agent(forecast: dict[str, JsonValue]) -> JsonValue:
    payload = _dict(forecast.get("payload"))
    return payload.get("agent_id") or forecast.get("agent_run_id")


def _source_cell(claim: dict[str, JsonValue]) -> str:
    source = _dict(claim.get("source"))
    fetch = _dict(claim.get("fetch"))
    label = source.get("publisher") or source.get("title") or claim.get("source_id")
    uri = source.get("canonical_uri")
    rendered = _h(label)
    if isinstance(uri, str) and uri.startswith(("https://", "http://")):
        rendered = f'<a href="{_h(uri)}">{rendered}</a>'
    fetched_at = fetch.get("fetched_at")
    if fetched_at is not None:
        rendered += f"<small>fetched {_h(fetched_at)}</small>"
    return rendered


def _interval(value: dict[str, JsonValue]) -> str:
    return f"{_prob(value.get('interval_lower'))} to {_prob(value.get('interval_upper'))}"


def _definition(label: str, value: str) -> str:
    return f"<dt>{_h(label)}</dt><dd>{_h(value)}</dd>"


def _option(value: str, label: str, selected: str) -> str:
    state = " selected" if value == selected else ""
    return f'<option value="{_h(value)}"{state}>{_h(label)}</option>'


def _empty(message: str) -> str:
    return f'<div class="empty-state"><p>{_h(message)}</p></div>'


def _dict(value: JsonValue) -> dict[str, JsonValue]:
    return value if isinstance(value, dict) else {}


def _dict_list(value: JsonValue) -> list[dict[str, JsonValue]]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _number(value: JsonValue) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _int(value: JsonValue) -> int:
    return int(value) if isinstance(value, int) and not isinstance(value, bool) else 0


def _prob(value: JsonValue | float | None) -> str:
    number = _number(value)
    return f"{number:.1%}" if number is not None else "n/a"


def _signed_prob(value: JsonValue | float | None) -> str:
    number = _number(value)
    return f"{number:+.1%}" if number is not None else "n/a"


def _money(value: JsonValue) -> str:
    number = _number(value)
    return f"${number:.4f}" if number is not None else "n/a"


def _plain(value: JsonValue) -> str:
    return "n/a" if value is None else str(value)


def _seconds(value: JsonValue) -> str:
    number = _number(value)
    return f"{number:.1f}s" if number is not None else "n/a"


def _duration(value: JsonValue) -> str:
    number = _number(value)
    return f"{number:.0f}ms" if number is not None else ""


def _h(value: object) -> str:
    return escape("n/a" if value is None else str(value), quote=True)


_CSS = r"""
:root{color-scheme:light;--canvas:#f4f7f9;--paper:#fff;--ink:#15232c;--muted:#62727d;
--line:#ced8de;--belief:#2456c7;--evidence:#007a70;--reveal:#b66518;--fault:#b23a45;
--display:"DIN Alternate","Arial Narrow",sans-serif;--body:"Avenir Next","Segoe UI",sans-serif;
--data:"SFMono-Regular",Consolas,monospace}*{box-sizing:border-box}html{background:var(--canvas)}
body{margin:0;color:var(--ink);font-family:var(--body);font-size:15px;line-height:1.45}
a{color:var(--belief);text-decoration-thickness:.08em;text-underline-offset:.16em}
a:hover{text-decoration-thickness:.14em}a:focus-visible,button:focus-visible,input:focus-visible,
select:focus-visible,summary:focus-visible{outline:3px solid var(--belief);outline-offset:3px}
.skip{position:fixed;left:1rem;top:-5rem;z-index:10;padding:.7rem 1rem;background:var(--ink);color:#fff}
.skip:focus{top:1rem}.app-shell{display:grid;grid-template-columns:176px minmax(0,1fr);min-height:100vh}
.rail{position:sticky;top:0;height:100vh;padding:26px 22px;border-right:1px solid var(--line);background:#eaf0f3;
display:flex;flex-direction:column}.wordmark{font:800 25px/1 var(--display);letter-spacing:.04em;color:var(--ink);
text-decoration:none}.wordmark span{font-weight:400}.rail div{display:grid;gap:7px;margin-top:70px}.rail div a{padding:11px 0;
color:var(--ink);font:700 13px/1 var(--display);letter-spacing:.08em;text-transform:uppercase}.rail p{margin-top:auto;
color:var(--muted);font-size:12px}main{min-width:0;padding:44px clamp(24px,4vw,64px) 80px}.page-head,.run-head{display:flex;
align-items:flex-start;justify-content:space-between;gap:32px;margin-bottom:34px}.eyebrow{margin:0 0 7px;color:var(--muted);
font:700 12px/1.2 var(--display);letter-spacing:.13em;text-transform:uppercase}h1,h2{font-family:var(--display)}h1{max-width:860px;
margin:0;font-size:clamp(32px,5vw,58px);font-weight:800;letter-spacing:-.025em;line-height:.98}h2{margin:0;font-size:19px;
letter-spacing:.01em}.lede{margin:12px 0 0;color:var(--muted);font-size:16px}.back{display:inline-block;margin-bottom:18px;font-size:13px}
.attention-count{min-width:150px;padding:12px 15px;border:1px solid var(--line);background:var(--paper);font-size:12px;color:var(--muted)}
.attention-count span{display:block;color:var(--ink);font:800 28px/1 var(--data)}.attention-count[data-state=warn]{border-color:#d9a06c;
color:#81440d}.attention-count[data-state=ok]{border-color:#79b6ae;color:var(--evidence)}.filters{display:grid;
grid-template-columns:minmax(220px,1fr) 190px auto;gap:12px;align-items:end;margin-bottom:34px;padding:16px;border-block:1px solid var(--line)}
label{display:grid;gap:6px;color:var(--muted);font-size:12px;font-weight:700}input,select,button{min-height:44px;border:1px solid #9eafb9;
border-radius:0;background:#fff;color:var(--ink);font:inherit;padding:9px 11px}button{padding-inline:22px;border-color:var(--ink);background:var(--ink);
color:#fff;font-weight:700;cursor:pointer}.section-head{display:flex;align-items:baseline;justify-content:space-between;gap:20px;margin-bottom:11px}
.section-head span,.muted{color:var(--muted);font-size:12px}.table-wrap{overflow-x:auto;border-top:2px solid var(--ink);background:var(--paper)}
table{width:100%;border-collapse:collapse;min-width:760px}th,td{padding:12px 13px;border-bottom:1px solid var(--line);text-align:left;
vertical-align:top}thead th{color:var(--muted);background:#eef3f5;font:700 11px/1.2 var(--display);letter-spacing:.08em;text-transform:uppercase}
tbody th{font-weight:600}th small,td small{display:block;margin-top:3px;color:var(--muted);font-weight:400}.number{font-family:var(--data);
font-variant-numeric:tabular-nums}.belief{color:var(--belief)}.reveal{color:var(--reveal)}.market-group th{padding:18px 13px 8px;
background:var(--canvas);font:700 13px/1.2 var(--display);letter-spacing:.04em}.market-group span{margin-left:12px;color:var(--muted);
font-family:var(--body);font-weight:400;letter-spacing:0}.gate{display:inline-block;border-bottom:2px solid var(--line);font:800 12px/1.4 var(--display);
letter-spacing:.04em}.gate[data-action="BUY YES"],.gate[data-action="BUY NO"]{border-color:var(--evidence)}.gate[data-action="NO EDGE"]{border-color:var(--reveal)}
.empty-state{padding:36px;border:1px dashed #9eafb9;background:var(--paper)}.empty-state h2{margin-bottom:18px}.empty-state pre{display:inline-block;
padding:12px 15px;background:#eaf0f3}.belief-seam{position:relative;display:grid;grid-template-columns:1fr 1fr auto;margin-bottom:38px;
border-block:2px solid var(--ink);background:var(--paper)}.blind-side,.reveal-side{min-height:210px;padding:28px clamp(20px,4vw,50px)}
.blind-side{border-right:1px solid var(--belief);background:#edf2ff}.reveal-side{border-left:1px solid var(--reveal);background:#fff5ea}
.belief-seam strong{display:block;font:800 clamp(46px,7vw,82px)/.95 var(--data);letter-spacing:-.06em}.blind-side strong{color:var(--belief)}
.reveal-side strong{color:var(--reveal)}.belief-seam span{font-family:var(--data)}.belief-seam small{display:block;margin-top:18px;color:var(--muted)}
.seam-label{position:absolute;z-index:2;left:50%;top:50%;transform:translate(-50%,-50%);padding:9px 12px;border:1px solid var(--line);
background:var(--paper);text-align:center}.seam-label span{display:block;color:var(--muted);font:700 9px/1.2 var(--display);text-transform:uppercase;
letter-spacing:.09em}.seam-label b{font:700 15px/1.2 var(--data)}.gate-result{display:flex;min-width:140px;padding:20px;border-left:1px solid var(--line);
flex-direction:column;justify-content:center}.gate-result span{color:var(--muted);font:700 10px/1 var(--display);text-transform:uppercase}
.gate-result strong{margin-top:8px;font:800 20px/1.1 var(--display);letter-spacing:0}.run-grid{display:grid;grid-template-columns:minmax(0,1.65fr) minmax(280px,.75fr);
gap:34px}.ledger-section,.side-section{margin:0 0 32px;padding-top:15px;border-top:1px solid var(--line)}.side-section{padding:16px;background:var(--paper);
border:1px solid var(--line)}.decision-line{display:flex;align-items:baseline;justify-content:space-between;gap:20px;padding:19px 0;border-bottom:1px solid var(--line)}
.decision-line strong{font:800 29px/1 var(--display)}.decision-line span{color:var(--muted);font-size:12px}.math-grid,.side-section dl{display:grid;
grid-template-columns:1fr auto;gap:0;margin:0}.math-grid dt,.math-grid dd,.side-section dt,.side-section dd{margin:0;padding:9px 0;border-bottom:1px solid #e6ecef}
.math-grid dt,.side-section dt{color:var(--muted)}.math-grid dd,.side-section dd{text-align:right;font-family:var(--data)}details summary{min-height:44px;
cursor:pointer;font:700 16px/44px var(--display)}details summary span{float:right;color:var(--muted);font:400 12px/44px var(--body)}.stage-list{margin:0;
padding:0;list-style:none}.stage-list li{display:grid;grid-template-columns:1fr auto auto;gap:8px;padding:8px 0;border-bottom:1px solid #e6ecef;font-size:12px}
.stage-list b{font:700 10px/1.6 var(--display);text-transform:uppercase}.stage-list small{min-width:50px;text-align:right;color:var(--muted);font-family:var(--data)}
.stage-list li[data-state=failed] b,.fault{color:var(--fault)}.fault{font-size:12px}.provenance pre{max-height:360px;overflow:auto;padding:12px;
background:#eef3f5;font:11px/1.45 var(--data)}.sr-only{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;
clip:rect(0,0,0,0);white-space:nowrap;border:0}
@media(max-width:900px){.app-shell{grid-template-columns:1fr}.rail{position:static;height:auto;flex-direction:row;align-items:center;padding:14px 20px;
border-right:0;border-bottom:1px solid var(--line)}.rail div{display:flex;margin:0 0 0 auto}.rail div a{padding:10px}.rail p{display:none}main{padding:28px 20px 60px}
.run-grid{grid-template-columns:1fr}.belief-seam{grid-template-columns:1fr 1fr}.gate-result{grid-column:1/-1;min-height:80px;border-left:0;border-top:1px solid var(--line)}
.page-head,.run-head{align-items:stretch}.attention-count{min-width:120px}}
@media(max-width:620px){.page-head,.run-head{display:grid}.filters{grid-template-columns:1fr}.belief-seam{display:block}.blind-side{border-right:0;border-bottom:1px solid var(--belief)}
.reveal-side{border-left:0;border-top:1px solid var(--reveal)}.seam-label{top:50%;left:auto;right:12px;transform:translateY(-50%)}.gate-result{border-top:1px solid var(--line)}
h1{font-size:36px}.table-wrap{margin-inline:-20px}.section-head{align-items:flex-end}}
@media(prefers-reduced-motion:reduce){*,*::before,*::after{scroll-behavior:auto!important;transition:none!important;animation:none!important}}
"""
