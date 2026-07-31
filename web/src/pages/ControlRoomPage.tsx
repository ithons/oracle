import { type FormEvent, useCallback, useMemo, useState } from "react";

import { getOperations, getReadiness, getRuns, startForecast } from "../api/client";
import type { OperationSummary } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OperationRow } from "../components/OperationRow";
import { RunTable } from "../components/RunTable";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { useRouter } from "../utils/router";

const ACTIVE = new Set(["queued", "running", "cancel_requested"]);
const ATTENTION = new Set(["failed", "interrupted"]);

export function ControlRoomPage() {
  const { navigate } = useRouter();
  const [refresh, setRefresh] = useState(0);
  const [market, setMarket] = useState("");
  const [costConfirmed, setCostConfirmed] = useState(false);
  const [starting, setStarting] = useState(false);
  const [startError, setStartError] = useState<string | null>(null);
  const readiness = useApi(getReadiness, "readiness");
  const operations = useApi(getOperations, `operations-${refresh}`);
  const recentRuns = useApi(
    (signal) => getRuns({ query: "", view: "all", limit: 5, offset: 0 }, signal),
    `recent-runs-${refresh}`,
  );
  const refreshOperations = useCallback(() => setRefresh((value) => value + 1), []);

  const groupedOperations = useMemo(() => {
    if (operations.status !== "ready") {
      return { active: [], attention: [] };
    }
    return {
      active: operations.data.operations.filter((operation) => ACTIVE.has(operation.status)),
      attention: operations.data.operations.filter((operation) => ATTENTION.has(operation.status)),
    };
  }, [operations]);

  async function submitForecast(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const requestedMarket = market.trim();
    if (requestedMarket.length === 0) {
      setStartError("Enter a Kalshi ticker or market URL.");
      return;
    }
    if (!costConfirmed) {
      setStartError("Confirm the live provider cost before starting this forecast.");
      return;
    }
    setStarting(true);
    setStartError(null);
    try {
      const response = await startForecast(
        {
          market: requestedMarket,
          idempotency_key: crypto.randomUUID(),
          confirm_live_cost: true,
        },
        csrfToken,
      );
      setMarket("");
      setCostConfirmed(false);
      refreshOperations();
      if (response.operation.run_id !== null) {
        navigate(`/runs/${encodeURIComponent(response.operation.run_id)}`);
      }
    } catch (error: unknown) {
      setStartError(error instanceof Error ? error.message : "Oracle could not start the forecast.");
    } finally {
      setStarting(false);
    }
  }

  const liveBlocked = readiness.status !== "ready" || readiness.data.status === "blocked";
  const csrfToken =
    readiness.status === "ready" && readiness.data.status !== "blocked"
      ? readiness.data.csrf_token
      : undefined;

  return (
    <>
      <header className="page-header control-header">
        <div>
          <p className="eyebrow">Oracle / control room</p>
          <h1>Move a question across the price seal.</h1>
          <p className="lede">
            Launch an auditable forecast, watch its real stages, and keep failures visible.
          </p>
        </div>
        {readiness.status === "ready" && (
          <div className="readiness-badge">
            <StatusPill status={readiness.data.status} />
            <span>
              {readiness.data.checks.filter((check) => check.status === "ready").length} of{" "}
              {readiness.data.checks.length} checks ready
            </span>
          </div>
        )}
      </header>

      <section className="launch-bench" aria-labelledby="launch-heading">
        <div className="section-label">
          <span>Input 01</span>
          <h2 id="launch-heading">Start a forecast</h2>
        </div>
        <form onSubmit={(event) => void submitForecast(event)}>
          <label className="field field-market">
            <span>Kalshi ticker or URL</span>
            <input
              value={market}
              onChange={(event) => setMarket(event.target.value)}
              placeholder="KX... or https://kalshi.com/markets/..."
              autoComplete="off"
              spellCheck="false"
            />
          </label>
          <label className="cost-confirmation">
            <input
              type="checkbox"
              checked={costConfirmed}
              onChange={(event) => setCostConfirmed(event.target.checked)}
            />
            <span>This run calls live Gemini and may incur provider cost.</span>
          </label>
          <button
            type="submit"
            className="button button-primary"
            disabled={starting || liveBlocked || !costConfirmed}
          >
            {starting ? "Starting forecast" : "Start forecast"}
          </button>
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
            <div>
              <p className="eyebrow">Live work</p>
              <h2 id="active-heading">Active operations</h2>
            </div>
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
              detail="Start a forecast above. Its actual pipeline stages will appear here."
            />
          )}
          {groupedOperations.active.length > 0 && (
            <ul className="operation-list">
              {groupedOperations.active.map((operation) => (
                <OperationRow
                  key={operation.id}
                  operation={operation}
                  csrfToken={csrfToken}
                  onChanged={refreshOperations}
                />
              ))}
            </ul>
          )}
        </section>

        <section className="instrument-section attention-section" aria-labelledby="attention-heading">
          <div className="section-heading">
            <div>
              <p className="eyebrow">Needs attention</p>
              <h2 id="attention-heading">Unresolved failures</h2>
            </div>
            <span className="section-count">{groupedOperations.attention.length}</span>
          </div>
          {groupedOperations.attention.length === 0 ? (
            <EmptyState
              title="No interrupted work"
              detail="Failed or interrupted operations remain here until a later run supersedes them."
            />
          ) : (
            <ul className="attention-list">
              {groupedOperations.attention.slice(0, 4).map((operation: OperationSummary) => (
                <li key={operation.id}>
                  <StatusPill status={operation.status} />
                  <div>
                    <strong>{operation.market ?? operation.kind}</strong>
                    <p>{operation.error_message ?? "The operation ended before completion."}</p>
                  </div>
                  {operation.run_id !== null && (
                    <button
                      className="text-button"
                      type="button"
                      onClick={() => navigate(`/runs/${encodeURIComponent(operation.run_id ?? "")}`)}
                    >
                      Inspect
                    </button>
                  )}
                </li>
              ))}
            </ul>
          )}
        </section>
      </div>

      <section className="instrument-section recent-section" aria-labelledby="recent-heading">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Truth ledger</p>
            <h2 id="recent-heading">Recent conclusions</h2>
          </div>
        </div>
        {recentRuns.status === "loading" && <LoadingState label="Loading recent conclusions" />}
        {recentRuns.status === "error" && (
          <ErrorState title="Recent conclusions are unavailable" error={recentRuns.error} />
        )}
        {recentRuns.status === "ready" && recentRuns.data.runs.length === 0 && (
          <EmptyState
            title="The ledger is empty"
            detail="A completed or failed forecast will leave an auditable record here."
          />
        )}
        {recentRuns.status === "ready" && recentRuns.data.runs.length > 0 && (
          <RunTable runs={recentRuns.data.runs} caption="Five most recent forecast runs" />
        )}
      </section>
    </>
  );
}
