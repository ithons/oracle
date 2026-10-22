import { type FormEvent, useCallback, useEffect, useMemo, useRef, useState } from "react";

import {
  ApiError,
  getOperations,
  getReadiness,
  preflightForecast,
  startForecast,
} from "../api/client";
import type { ForecastPreflightResponse, OperationSummary } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OperationRow } from "../components/OperationRow";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase } from "../utils/format";
import { releaseIdempotencyKey, reserveIdempotencyKey } from "../utils/idempotency";
import { AppLink, useRouter } from "../utils/router";

const ACTIVE = new Set(["queued", "running", "cancel_requested"]);
const ATTENTION = new Set(["failed", "interrupted"]);

type MarketPreflight =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | { readonly status: "complete"; readonly data: ForecastPreflightResponse }
  | { readonly status: "error"; readonly message: string };

export function ControlRoomPage() {
  const { navigate } = useRouter();
  const preflightAttempt = useRef(0);
  const activePreflight = useRef<AbortController | null>(null);
  const [refresh, setRefresh] = useState(0);
  const [market, setMarket] = useState("");
  const [marketPreflight, setMarketPreflight] = useState<MarketPreflight>({
    status: "idle",
  });
  const [costConfirmed, setCostConfirmed] = useState(false);
  const [starting, setStarting] = useState(false);
  const [startError, setStartError] = useState<string | null>(null);
  const readiness = useApi(getReadiness, "readiness");
  const operations = useApi(
    (signal) => getOperations({ limit: 100, offset: 0 }, signal),
    `operations-${refresh}`,
  );
  const refreshOperations = useCallback(() => setRefresh((value) => value + 1), []);

  useEffect(() => () => activePreflight.current?.abort(), []);

  const groupedOperations = useMemo(() => {
    if (operations.status !== "ready") {
      return { active: [], attention: [] };
    }
    return {
      active: operations.data.operations.filter((operation) => ACTIVE.has(operation.status)),
      attention: operations.data.operations.filter((operation) => ATTENTION.has(operation.status)),
    };
  }, [operations]);

  function updateMarket(value: string) {
    preflightAttempt.current += 1;
    activePreflight.current?.abort();
    activePreflight.current = null;
    setMarket(value);
    setMarketPreflight({ status: "idle" });
    setCostConfirmed(false);
    setStartError(null);
  }

  async function runPreflight() {
    const requested = market.trim();
    if (requested.length === 0) {
      setMarketPreflight({
        status: "error",
        message: "Enter a Kalshi ticker or market URL.",
      });
      return;
    }
    if (browserCsrfToken === undefined) {
      setMarketPreflight({
        status: "error",
        message: "System readiness must finish before Oracle can inspect this market.",
      });
      return;
    }

    const attempt = preflightAttempt.current + 1;
    preflightAttempt.current = attempt;
    activePreflight.current?.abort();
    const controller = new AbortController();
    activePreflight.current = controller;
    setMarketPreflight({ status: "checking" });
    setCostConfirmed(false);
    setStartError(null);
    try {
      const preflight = await preflightForecast(
        { market: requested },
        browserCsrfToken,
        controller.signal,
      );
      if (preflightAttempt.current === attempt) {
        setMarketPreflight({ status: "complete", data: preflight });
      }
    } catch (error: unknown) {
      if (preflightAttempt.current === attempt && !isAbortError(error)) {
        setMarketPreflight({
          status: "error",
          message: error instanceof Error ? error.message : "Oracle could not inspect this market.",
        });
      }
    } finally {
      if (activePreflight.current === controller) {
        activePreflight.current = null;
      }
    }
  }

  async function submitForecast(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (marketPreflight.status !== "complete" || !marketPreflight.data.ready) {
      setStartError("Complete a ready market preflight before starting this forecast.");
      return;
    }
    const preflight = marketPreflight.data;
    if (
      preflight.config_fingerprint === null ||
      preflight.authorization_fingerprint === null
    ) {
      setStartError("Run preflight again because its authorization identity is incomplete.");
      return;
    }
    if (!costConfirmed) {
      setStartError("Confirm the request and credit envelope before starting this forecast.");
      return;
    }
    if (actionCsrfToken === undefined) {
      setStartError("System readiness changed. Run preflight again before starting.");
      return;
    }
    const identity = JSON.stringify({
      requested_market: preflight.requested_market,
      config_fingerprint: preflight.config_fingerprint,
      authorization_fingerprint: preflight.authorization_fingerprint,
      preflight_hash: preflight.preflight_hash,
    });
    setStarting(true);
    setStartError(null);
    let idempotencyKey: string | undefined;
    try {
      idempotencyKey = await reserveIdempotencyKey("forecast-start", identity);
      const response = await startForecast(
        {
          market: preflight.requested_market,
          config_fingerprint: preflight.config_fingerprint,
          authorization_fingerprint: preflight.authorization_fingerprint,
          preflight_hash: preflight.preflight_hash,
          idempotency_key: idempotencyKey,
          confirm_live_cost: true,
        },
        actionCsrfToken,
      );
      preflightAttempt.current += 1;
      setMarket("");
      setMarketPreflight({ status: "idle" });
      setCostConfirmed(false);
      refreshOperations();
      if (response.operation.run_id !== null) {
        navigate(`/runs/${encodeURIComponent(response.operation.run_id)}`);
      } else {
        navigate(`/operations/${encodeURIComponent(response.operation.id)}`);
      }
    } catch (error: unknown) {
      if (isStaleAuthorizationConflict(error)) {
        if (idempotencyKey !== undefined) {
          releaseIdempotencyKey("forecast-start", identity, idempotencyKey);
        }
        setMarketPreflight({
          status: "error",
          message: `${error.message} Run preflight again before starting.`,
        });
        setCostConfirmed(false);
        setStartError(null);
      } else {
        setStartError(
          error instanceof Error ? error.message : "Oracle could not start the forecast.",
        );
      }
    } finally {
      setStarting(false);
    }
  }

  const liveBlocked = readiness.status !== "ready" || readiness.data.status === "blocked";
  const browserCsrfToken = readiness.status === "ready" ? readiness.data.csrf_token : undefined;
  const actionCsrfToken =
    readiness.status === "ready" && readiness.data.status !== "blocked"
      ? readiness.data.csrf_token
      : undefined;
  const preflightReady =
    marketPreflight.status === "complete" &&
    marketPreflight.data.ready &&
    marketPreflight.data.config_fingerprint !== null &&
    marketPreflight.data.authorization_fingerprint !== null;
  const costConfirmationText =
    marketPreflight.status === "complete"
      ? marketPreflight.data.confirmation_text
      : "Run preflight to reveal the request and credit envelope.";

  return (
    <>
      <header className="route-header">
        <div>
          <h1>New forecast</h1>
          <p>Inspect the market contract, resolve readiness blockers, then authorize the run.</p>
        </div>
      </header>

      <section className="launch-bench" aria-labelledby="launch-heading">
        <div className="section-heading">
          <h2 id="launch-heading">Launch gate</h2>
        </div>
        <form className="forecast-form" onSubmit={(event) => void submitForecast(event)}>
          <div className="validation-control">
            <label className="field field-market">
              <span>Kalshi ticker or URL</span>
              <input
                value={market}
                disabled={starting}
                onChange={(event) => updateMarket(event.target.value)}
                placeholder="KX... or https://kalshi.com/markets/..."
                autoComplete="off"
                spellCheck="false"
                aria-describedby={marketPreflight.status === "idle" ? undefined : "market-validation"}
                aria-invalid={marketPreflight.status === "error"}
              />
            </label>
            <button
              type="button"
              className="button button-secondary"
              onClick={() => void runPreflight()}
              disabled={
                marketPreflight.status === "checking" || starting || browserCsrfToken === undefined
              }
            >
              {marketPreflight.status === "checking" ? "Reading market" : "Run preflight"}
            </button>
          </div>

          {marketPreflight.status === "checking" && (
            <p id="market-validation" className="validation-state" role="status">
              Reading current Kalshi metadata. No Gemini or Firecrawl calls are made.
            </p>
          )}
          {marketPreflight.status === "complete" && (
            <p
              id="market-validation"
              className={
                marketPreflight.data.ready
                  ? "validation-state validation-valid"
                  : "validation-state validation-blocked"
              }
              role="status"
            >
              {marketPreflight.data.ready ? "Preflight ready" : "Preflight blocked"} for{" "}
              <strong>{marketPreflight.data.market_ticker}</strong>
            </p>
          )}
          {marketPreflight.status === "error" && (
            <p id="market-validation" className="validation-state inline-error" role="alert">
              {marketPreflight.message}
            </p>
          )}

          {marketPreflight.status === "complete" && (
            <PreflightRecord preflight={marketPreflight.data} />
          )}

          <div className="launch-actions">
            <label className="cost-confirmation">
              <input
                type="checkbox"
                checked={costConfirmed}
                onChange={(event) => setCostConfirmed(event.target.checked)}
                disabled={!preflightReady || liveBlocked || starting}
              />
              <span aria-live="polite">{costConfirmationText}</span>
            </label>
            <button
              type="submit"
              className="button button-primary"
              disabled={starting || liveBlocked || !preflightReady || !costConfirmed}
            >
              {starting ? "Starting forecast" : "Start forecast"}
            </button>
          </div>
        </form>
        {liveBlocked && readiness.status === "ready" && (
          <p className="inline-warning">
            Live forecasts are blocked until the System page reports every required check ready.
          </p>
        )}
        {startError !== null && <p className="inline-error" role="alert">{startError}</p>}
      </section>

      <div className="control-grid">
        <section className="instrument-section" aria-labelledby="active-heading">
          <div className="section-heading">
            <h2 id="active-heading">Active operations</h2>
            <button type="button" className="text-button" onClick={refreshOperations}>
              Refresh
            </button>
          </div>
          {operations.status === "loading" && <LoadingState label="Loading active work" />}
          {operations.status === "error" && (
            <ErrorState title="Active work is unavailable" error={operations.error} />
          )}
          {operations.status === "ready" && groupedOperations.active.length === 0 && (
            <EmptyState
              title="No work is running"
              detail="Start a forecast above. Its persisted pipeline stages will appear here."
            />
          )}
          {groupedOperations.active.length > 0 && (
            <ul className="operation-list">
              {groupedOperations.active.map((operation) => (
                <OperationRow
                  key={operation.id}
                  operation={operation}
                  mode="live"
                  csrfToken={browserCsrfToken}
                  onChanged={refreshOperations}
                />
              ))}
            </ul>
          )}
        </section>

        <section className="instrument-section attention-section" aria-labelledby="attention-heading">
          <div className="section-heading">
            <h2 id="attention-heading">Failed or interrupted</h2>
            <AppLink className="text-link" to="/operations">
              All operations
            </AppLink>
          </div>
          {operations.status === "loading" && <LoadingState label="Loading failed work" />}
          {operations.status === "error" && (
            <ErrorState title="Failed work is unavailable" error={operations.error} />
          )}
          {operations.status === "ready" && groupedOperations.attention.length === 0 && (
            <EmptyState
              title="No failed operations"
              detail="Failed and interrupted work stays visible here for inspection."
            />
          )}
          {operations.status === "ready" && groupedOperations.attention.length > 0 && (
            <ul className="attention-list">
              {groupedOperations.attention.slice(0, 4).map((operation: OperationSummary) => (
                <li key={operation.id}>
                  <StatusPill status={operation.status} />
                  <div>
                    <strong>{operation.market ?? operation.kind}</strong>
                    <p>{operation.error_message ?? "The operation ended before completion."}</p>
                  </div>
                  <AppLink
                    className="text-link"
                    to={`/operations/${encodeURIComponent(operation.id)}`}
                  >
                    Inspect operation
                  </AppLink>
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>
    </>
  );
}

function PreflightRecord({ preflight }: { readonly preflight: ForecastPreflightResponse }) {
  return (
    <article
      className={preflight.ready ? "preflight-record" : "preflight-record preflight-record-blocked"}
      aria-labelledby="preflight-title"
    >
      <header className="preflight-header">
        <div className="preflight-identity">
          <span>{preflight.market_ticker}</span>
          <StatusPill status={preflight.ready ? "ready" : "blocked"} />
        </div>
        <h3 id="preflight-title">{preflight.title}</h3>
        <p className="preflight-proposition">{preflight.proposition}</p>
      </header>

      <div className="preflight-detail-grid">
        <div className="preflight-contract">
          <section aria-labelledby="resolution-heading">
            <h4 id="resolution-heading">Resolution criteria</h4>
            <p>{preflight.resolution_criteria}</p>
          </section>
          <section aria-labelledby="sources-heading">
            <h4 id="sources-heading">Settlement sources</h4>
            {preflight.settlement_sources.length > 0 ? (
              <ul className="preflight-list">
                {preflight.settlement_sources.map((source) => (
                  <li key={source}>{source}</li>
                ))}
              </ul>
            ) : (
              <p className="preflight-empty">No settlement source was supplied.</p>
            )}
          </section>
          <dl className="preflight-times">
            <div>
              <dt>Market closes</dt>
              <dd>{formatDate(preflight.close_time)}</dd>
            </div>
            <div>
              <dt>Expected resolution</dt>
              <dd>{formatDate(preflight.expected_expiration_time)}</dd>
            </div>
          </dl>
        </div>

        <aside className="execution-envelope" aria-labelledby="execution-heading">
          <h4 id="execution-heading">Execution envelope</h4>
          <dl>
            <div>
              <dt>Mode</dt>
              <dd>{sentenceCase(preflight.execution_mode)}</dd>
            </div>
            <div>
              <dt>Provider</dt>
              <dd>{sentenceCase(preflight.provider)}</dd>
            </div>
            <div>
              <dt>Model</dt>
              <dd>{modelLabel(preflight.model)}</dd>
            </div>
            <div>
              <dt>Reasoning</dt>
              <dd>{sentenceCase(preflight.thinking_level)} thinking</dd>
            </div>
            <div>
              <dt>Agents</dt>
              <dd>{preflight.agent_count}</dd>
            </div>
            <div>
              <dt>Gemini logical calls</dt>
              <dd>{preflight.gemini_call_ceiling}</dd>
            </div>
            <div>
              <dt>Provider HTTP attempts</dt>
              <dd>{preflight.gemini_provider_request_ceiling}</dd>
            </div>
            <div>
              <dt>Max retries per logical call</dt>
              <dd>{preflight.max_retries}</dd>
            </div>
            <div>
              <dt>Firecrawl search</dt>
              <dd>{preflight.firecrawl_search_request_ceiling} requests</dd>
            </div>
            <div>
              <dt>Firecrawl scrape</dt>
              <dd>{preflight.firecrawl_scrape_request_ceiling} requests</dd>
            </div>
            <div className="credit-ceiling">
              <dt>Firecrawl ceiling</dt>
              <dd>{preflight.firecrawl_credit_ceiling} credits</dd>
            </div>
          </dl>
          <dl className="experiment-retry-identity">
            <FingerprintFact label="Config fingerprint" value={preflight.config_fingerprint} />
            <FingerprintFact
              label="Agent roster fingerprint"
              value={preflight.agent_roster_fingerprint}
            />
            <FingerprintFact
              label="Authorization fingerprint"
              value={preflight.authorization_fingerprint}
            />
            <FingerprintFact label="Preflight hash" value={preflight.preflight_hash} />
          </dl>
        </aside>
      </div>

      <section className="preflight-notes" aria-labelledby="ambiguity-heading">
        <h4 id="ambiguity-heading">Ambiguity notes</h4>
        {preflight.ambiguity_notes.length > 0 ? (
          <ul className="preflight-list">
            {preflight.ambiguity_notes.map((note) => (
              <li key={note}>{note}</li>
            ))}
          </ul>
        ) : (
          <p className="preflight-empty">No ambiguity notes were returned.</p>
        )}
      </section>

      {!preflight.ready && (
        <section className="preflight-blockers" aria-labelledby="blockers-heading">
          <h4 id="blockers-heading">Start is blocked</h4>
          {preflight.blockers.length > 0 ? (
            <ul className="preflight-list">
              {preflight.blockers.map((blocker) => (
                <li key={blocker}>{blocker}</li>
              ))}
            </ul>
          ) : (
            <p className="preflight-empty">Preflight did not return a blocker reason.</p>
          )}
        </section>
      )}
    </article>
  );
}

function FingerprintFact({
  label,
  value,
}: {
  readonly label: string;
  readonly value: string | null;
}) {
  return (
    <div>
      <dt>{label}</dt>
      <dd><code>{value ?? "Unavailable"}</code></dd>
    </div>
  );
}

function modelLabel(model: ForecastPreflightResponse["model"]): string {
  return model === "gemini-3.8-flash" ? "Gemini 3.8 Flash" : model;
}

function isAbortError(error: unknown): boolean {
  return error instanceof DOMException && error.name === "AbortError";
}

function isStaleAuthorizationConflict(error: unknown): error is ApiError {
  return (
    error instanceof ApiError &&
    (error.status === 404 ||
      (error.status === 409 &&
        /changed|preflight|authorization|configuration|blocked|disagrees/i.test(error.message)))
  );
}
