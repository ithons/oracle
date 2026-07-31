import { useEffect, useState } from "react";

import { getRun } from "../api/client";
import type {
  Aggregation,
  EvaluationRecordV2,
  MarketReveal,
  RunDetail,
  RunStatus,
} from "../api/contracts";
import { BeliefTrace } from "../components/BeliefTrace";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StageTape } from "../components/StageTape";
import { StatusPill } from "../components/StatusPill";
import {
  formatDate,
  formatDuration,
  formatProbability,
  formatSignedProbability,
  sentenceCase,
  shortId,
} from "../utils/format";
import { AppLink } from "../utils/router";

const ACTIVE_RUN_STATUSES = new Set<RunStatus>(["pending", "running"]);
const RUN_POLL_INTERVAL_MS = 2_000;

type RunLoadable =
  | { readonly status: "loading" }
  | { readonly status: "error"; readonly error: Error }
  | {
      readonly status: "ready";
      readonly data: RunDetail;
      readonly refreshError: string | null;
    };

interface KeyedRunLoadable {
  readonly key: string;
  readonly value: RunLoadable;
}

function aggregationFor(aggregations: readonly Aggregation[], phase: string): Aggregation | null {
  return aggregations.find((aggregation) => aggregation.phase === phase) ?? null;
}

function marketProbability(reveal: MarketReveal | undefined): number | null {
  if (reveal === undefined) return null;
  if (reveal.yes_bid !== null && reveal.yes_ask !== null) {
    return (reveal.yes_bid + reveal.yes_ask) / 2;
  }
  return reveal.yes_ask ?? reveal.yes_bid;
}

function safeExternalUrl(value: string | null): string | null {
  if (value === null) return null;
  try {
    const url = new URL(value);
    return url.protocol === "https:" || url.protocol === "http:" ? url.toString() : null;
  } catch {
    return null;
  }
}

function evaluationTargetLabel(evaluation: EvaluationRecordV2): string {
  if (evaluation.target_kind === "agent") {
    return evaluation.agent_id === null
      ? "Agent forecast"
      : `Agent: ${sentenceCase(evaluation.agent_id)}`;
  }
  const labels = {
    blind_aggregate: "Blind aggregate",
    final_price_exposed_aggregate: "Final price-exposed aggregate",
    market_baseline: "Market baseline",
  } as const;
  return labels[evaluation.target_kind];
}

function EvaluationRow({ evaluation }: { readonly evaluation: EvaluationRecordV2 }) {
  const targetLabel = evaluationTargetLabel(evaluation);
  const phaseLabel = evaluation.phase === null ? "Not applicable" : sentenceCase(evaluation.phase);
  return (
    <tr>
      <th scope="row">{targetLabel}</th>
      <td>{phaseLabel}</td>
      <td><StatusPill status={evaluation.status} /></td>
      {evaluation.status === "scored" ? (
        <>
          <td className="number">{evaluation.brier_score.toFixed(3)}</td>
          <td className="number">{evaluation.log_loss.toFixed(3)}</td>
          <td className="number">{evaluation.calibration_bucket}</td>
          <td>Scored against the accepted {evaluation.outcome ? "Yes" : "No"} outcome.</td>
        </>
      ) : (
        <>
          <td className="number">Not scored</td>
          <td className="number">Not scored</td>
          <td className="number">Not scored</td>
          <td>
            <strong>{sentenceCase(evaluation.reason)}</strong>
            <br />
            {evaluation.detail}
          </td>
        </>
      )}
    </tr>
  );
}

export function RunPage({ runId }: { readonly runId: string }) {
  const run = useRunDetail(runId);
  if (run.status === "loading") return <LoadingState label={`Loading run ${shortId(runId)}`} />;
  if (run.status === "error") {
    return <ErrorState title="This run is unavailable" error={run.error} />;
  }

  const detail = run.data;
  const ticker = detail.market_ticker ?? detail.requested_market;
  const blind = aggregationFor(detail.aggregations, "blind_revision");
  const final =
    aggregationFor(detail.aggregations, "market_aware") ??
    aggregationFor(detail.aggregations, "final");
  const forecastReveal = detail.market_reveals.find((reveal) => reveal.purpose === "forecast")
    ?? detail.market_reveals[0];
  const revealedMarket = marketProbability(forecastReveal);

  return (
    <>
      <header className="page-header record-header run-header">
        <div>
          <div className="record-context">
            <AppLink to={`/markets/${encodeURIComponent(ticker)}`} className="back-link">
              {ticker} cohort
            </AppLink>
            <span>Run {shortId(detail.id)}</span>
            <span>Started {formatDate(detail.created_at)}</span>
          </div>
          <h1 className="record-question">{detail.market?.title ?? ticker}</h1>
        </div>
        <div className="run-status">
          <StatusPill status={detail.status} />
          {detail.error_message !== null && <p>{detail.error_message}</p>}
        </div>
      </header>

      {run.refreshError !== null && (
        <p className="inline-warning run-refresh-warning" role="status">
          Live run refresh failed: {run.refreshError} Oracle will retry while this run is active.
        </p>
      )}

      <nav className="section-nav" aria-label="Run sections">
        <a href="#conclusion">Conclusion</a>
        <a href="#evidence">Evidence</a>
        <a href="#agents">Agents</a>
        <a href="#execution">Execution</a>
        <a href="#provenance">Provenance</a>
      </nav>

      <section id="conclusion" className="instrument-section conclusion-section" aria-labelledby="conclusion-heading">
        <div className="section-heading">
          <h2 id="conclusion-heading">Conclusion across the price seal</h2>
          {detail.recommendation !== null && (
            <span className="gate-result">{detail.recommendation.action}</span>
          )}
        </div>
        <BeliefTrace
          blind={blind?.probability ?? null}
          market={revealedMarket}
          final={final?.probability ?? null}
          outcome={detail.outcome?.outcome}
        />
        <div className="conclusion-ledger">
          <div>
            <span>Blind interval</span>
            <strong>
              {blind === null
                ? "Not reached"
                : `${formatProbability(blind.interval_lower)} to ${formatProbability(blind.interval_upper)}`}
            </strong>
          </div>
          <div>
            <span>Belief shift</span>
            <strong>
              {blind === null || final === null
                ? "Not reached"
                : formatSignedProbability(final.probability - blind.probability)}
            </strong>
          </div>
          <div>
            <span>Conservative edge</span>
            <strong>
              {detail.recommendation === null
                ? "Not reached"
                : formatSignedProbability(detail.recommendation.conservative_edge)}
            </strong>
          </div>
          <div>
            <span>Outcome</span>
            <strong>
              {detail.outcome === null ? "Pending" : detail.outcome.outcome ? "Yes" : "No"}
            </strong>
          </div>
        </div>
        {detail.evaluations.length > 0 && (
          <div className="evaluation-block">
            <h3>Resolved forecast scores</h3>
            <div className="table-shell">
              <table className="data-table">
                <caption className="sr-only">Resolved forecast evaluations</caption>
                <thead>
                  <tr>
                    <th scope="col">Target</th>
                    <th scope="col">Phase</th>
                    <th scope="col">Status</th>
                    <th scope="col">Brier</th>
                    <th scope="col">Log loss</th>
                    <th scope="col">Calibration bucket</th>
                    <th scope="col">Evaluation note</th>
                  </tr>
                </thead>
                <tbody>
                  {detail.evaluations.map((evaluation) => (
                    <EvaluationRow key={evaluation.evaluation_id} evaluation={evaluation} />
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </section>

      <div className="run-columns">
        <div>
          <section id="evidence" className="instrument-section" aria-labelledby="evidence-heading">
            <div className="section-heading">
              <h2 id="evidence-heading">Extracted research claims</h2>
              <span className="section-note">{detail.evidence_claims.length} claims</span>
            </div>
            {detail.research_tasks.length > 0 && (
              <div className="coverage-block">
                <h3>Research coverage</h3>
                <ul className="coverage-list">
                  {detail.research_tasks.map((task) => (
                    <li key={task.id}>
                      <StatusPill status={task.status} />
                      <div>
                        <strong>{task.question}</strong>
                        <span>
                          {task.coverage === null
                            ? "No coverage record"
                            : `${task.coverage.document_count} documents from ${task.coverage.successful_tool_ids.length} ${task.coverage.successful_tool_ids.length === 1 ? "tool" : "tools"}`}
                        </span>
                        {task.coverage !== null && task.coverage.errors.length > 0 && (
                          <small>{task.coverage.errors.join("; ")}</small>
                        )}
                      </div>
                    </li>
                  ))}
                </ul>
              </div>
            )}
            {detail.evidence_claims.length === 0 ? (
              <p className="muted">No evidence claims were persisted before this run ended.</p>
            ) : (
              <ol className="evidence-list">
                {detail.evidence_claims.map((claim) => {
                  const sourceUrl = safeExternalUrl(claim.canonical_uri);
                  return (
                    <li key={claim.id}>
                      <progress
                        className="claim-gauge"
                        max={1}
                        value={claim.importance}
                        aria-label={`Importance ${Math.round(claim.importance * 100)} percent`}
                      />
                      <p>{claim.text}</p>
                      <div className="claim-meta">
                        <span>{sentenceCase(claim.stance)}</span>
                        <span>{formatProbability(claim.confidence)} confidence</span>
                        {sourceUrl === null ? (
                          <span>{claim.publisher ?? "Source unavailable"}</span>
                        ) : (
                          <a href={sourceUrl} target="_blank" rel="noreferrer">
                            {claim.publisher ?? claim.title ?? "Open source"}
                            <span className="sr-only"> opens in a new tab</span>
                          </a>
                        )}
                      </div>
                    </li>
                  );
                })}
              </ol>
            )}
          </section>

          <section id="agents" className="instrument-section" aria-labelledby="agents-heading">
            <div className="section-heading">
              <h2 id="agents-heading">Agent forecasts</h2>
              <span className="section-note">{detail.forecasts.length} estimates</span>
            </div>
            {detail.forecasts.length === 0 ? (
              <p className="muted">No agent forecast reached persistence.</p>
            ) : (
              <div className="table-shell">
                <table className="data-table">
                  <caption className="sr-only">Agent forecasts by phase</caption>
                  <thead>
                    <tr>
                      <th scope="col">Agent run</th>
                      <th scope="col">Phase</th>
                      <th scope="col">Probability</th>
                      <th scope="col">Interval</th>
                      <th scope="col">Confidence</th>
                    </tr>
                  </thead>
                  <tbody>
                    {detail.forecasts.map((forecast) => (
                      <tr key={forecast.id}>
                        <th scope="row">{shortId(forecast.agent_run_id)}</th>
                        <td>{sentenceCase(forecast.phase)}</td>
                        <td className="number">{formatProbability(forecast.probability)}</td>
                        <td className="number">
                          {formatProbability(forecast.interval_lower)} to{" "}
                          {formatProbability(forecast.interval_upper)}
                        </td>
                        <td className="number">{formatProbability(forecast.confidence)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        </div>

        <aside>
          <section id="execution" className="instrument-section" aria-labelledby="execution-heading">
            <div className="section-heading">
              <h2 id="execution-heading">Stage tape</h2>
            </div>
            <StageTape stages={detail.stages} />
          </section>

          <section className="instrument-section" aria-labelledby="market-rules-heading">
            <div className="section-heading">
              <h2 id="market-rules-heading">Market rules</h2>
            </div>
            <p className="rules-copy">{detail.market?.rules ?? "No resolution rules were persisted."}</p>
            {detail.market !== null && detail.market.settlement_sources.length > 0 && (
              <ul className="plain-list">
                {detail.market.settlement_sources.map((source) => <li key={source}>{source}</li>)}
              </ul>
            )}
          </section>

          <section id="provenance" className="instrument-section" aria-labelledby="provenance-heading">
            <div className="section-heading">
              <h2 id="provenance-heading">Provenance</h2>
            </div>
            <dl className="provenance-list">
              <div><dt>Run ID</dt><dd>{detail.id}</dd></div>
              <div><dt>Configuration</dt><dd>{shortId(detail.config_hash)}</dd></div>
              <div><dt>Tool calls</dt><dd>{detail.counts.tool_calls}</dd></div>
              <div><dt>Tool failures</dt><dd>{detail.counts.tool_failures}</dd></div>
              <div><dt>Model calls</dt><dd>{detail.counts.llm_calls}</dd></div>
              <div><dt>Model failures</dt><dd>{detail.counts.llm_failures}</dd></div>
              <div><dt>Completed</dt><dd>{formatDate(detail.completed_at)}</dd></div>
            </dl>
            {detail.llm_calls.length > 0 && (
              <details className="call-details">
                <summary>Model call record</summary>
                <ol>
                  {detail.llm_calls.map((call) => (
                    <li key={call.sequence}>
                      <span>{call.sequence}. {call.prompt_name}</span>
                      <span>{call.model}</span>
                      <span>{formatDuration(call.latency_ms)}</span>
                      <StatusPill status={call.status} />
                    </li>
                  ))}
                </ol>
              </details>
            )}
          </section>
        </aside>
      </div>
    </>
  );
}

function useRunDetail(runId: string): RunLoadable {
  const [state, setState] = useState<KeyedRunLoadable>({
    key: runId,
    value: { status: "loading" },
  });
  const visible = state.key === runId ? state.value : { status: "loading" as const };
  const activeStatus =
    visible.status === "ready" && ACTIVE_RUN_STATUSES.has(visible.data.status)
      ? visible.data.status
      : null;

  useEffect(() => {
    const controller = new AbortController();
    setState({ key: runId, value: { status: "loading" } });
    void getRun(runId, controller.signal)
      .then((data) => {
        setState((current) =>
          current.key === runId
            ? { key: runId, value: { status: "ready", data, refreshError: null } }
            : current,
        );
      })
      .catch((error: unknown) => {
        if (!isAbortError(error)) {
          setState((current) =>
            current.key === runId
              ? {
                  key: runId,
                  value: {
                    status: "error",
                    error:
                      error instanceof Error
                        ? error
                        : new Error("Unknown local service error."),
                  },
                }
              : current,
          );
        }
      });
    return () => controller.abort();
  }, [runId]);

  useEffect(() => {
    if (activeStatus === null) return;
    const controller = new AbortController();
    let inFlight = false;

    async function refresh() {
      if (inFlight) return;
      inFlight = true;
      try {
        const data = await getRun(runId, controller.signal);
        setState((current) =>
          current.key === runId
            ? { key: runId, value: { status: "ready", data, refreshError: null } }
            : current,
        );
      } catch (error: unknown) {
        if (!isAbortError(error)) {
          const message =
            error instanceof Error ? error.message : "Unknown local service error.";
          setState((current) => {
            if (current.key !== runId || current.value.status !== "ready") return current;
            return {
              key: runId,
              value: { ...current.value, refreshError: message },
            };
          });
        }
      } finally {
        inFlight = false;
      }
    }

    const timer = window.setInterval(() => void refresh(), RUN_POLL_INTERVAL_MS);
    return () => {
      window.clearInterval(timer);
      controller.abort();
    };
  }, [activeStatus, runId]);

  return visible;
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}
