import { type FormEvent, useCallback, useMemo, useRef, useState } from "react";

import { getOperations, getReadiness, parseMarket, startForecast } from "../api/client";
import type { OperationSummary } from "../api/contracts";
import { EmptyState, ErrorState, LoadingState } from "../components/AsyncState";
import { OperationRow } from "../components/OperationRow";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { useRouter } from "../utils/router";

const ACTIVE = new Set(["queued", "running", "cancel_requested"]);
const ATTENTION = new Set(["failed", "interrupted"]);

type MarketValidation =
  | { readonly status: "idle" }
  | { readonly status: "checking" }
  | {
      readonly status: "valid";
      readonly requested: string;
      readonly ticker: string;
    }
  | { readonly status: "error"; readonly message: string };

export function ControlRoomPage() {
  const { navigate } = useRouter();
  const validationAttempt = useRef(0);
  const [refresh, setRefresh] = useState(0);
  const [market, setMarket] = useState("");
  const [marketValidation, setMarketValidation] = useState<MarketValidation>({
    status: "idle",
  });
  const [costConfirmed, setCostConfirmed] = useState(false);
  const [starting, setStarting] = useState(false);
  const [startError, setStartError] = useState<string | null>(null);
  const readiness = useApi(getReadiness, "readiness");
  const operations = useApi(getOperations, `operations-${refresh}`);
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

  function updateMarket(value: string) {
    validationAttempt.current += 1;
    setMarket(value);
    setMarketValidation({ status: "idle" });
    setCostConfirmed(false);
    setStartError(null);
  }

  async function validateMarket() {
    const requested = market.trim();
    if (requested.length === 0) {
      setMarketValidation({
        status: "error",
        message: "Enter a Kalshi ticker or market URL.",
      });
      return;
    }

    const attempt = validationAttempt.current + 1;
    validationAttempt.current = attempt;
    setMarketValidation({ status: "checking" });
    setStartError(null);
    try {
      const parsed = await parseMarket(requested);
      if (validationAttempt.current === attempt) {
        setMarketValidation({
          status: "valid",
          requested,
          ticker: parsed.ticker,
        });
      }
    } catch (error: unknown) {
      if (validationAttempt.current === attempt) {
        setMarketValidation({
          status: "error",
          message: error instanceof Error ? error.message : "Oracle could not validate this market.",
        });
      }
    }
  }

  async function submitForecast(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (marketValidation.status !== "valid") {
      setStartError("Validate the market before starting this forecast.");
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
          market: marketValidation.ticker,
          idempotency_key: crypto.randomUUID(),
          confirm_live_cost: true,
        },
        csrfToken,
      );
      validationAttempt.current += 1;
      setMarket("");
      setMarketValidation({ status: "idle" });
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
  const marketIsValid = marketValidation.status === "valid";

  return (
    <>
      <header className="route-header">
        <div>
          <h1>New forecast</h1>
          <p>Validate the market, confirm live provider cost, then start the run.</p>
        </div>
      </header>

      <section className="launch-bench" aria-labelledby="launch-heading">
        <div className="section-heading">
          <h2 id="launch-heading">Market and cost</h2>
        </div>
        <form className="forecast-form" onSubmit={(event) => void submitForecast(event)}>
          <div className="validation-control">
            <label className="field field-market">
              <span>Kalshi ticker or URL</span>
              <input
                value={market}
                onChange={(event) => updateMarket(event.target.value)}
                placeholder="KX... or https://kalshi.com/markets/..."
                autoComplete="off"
                spellCheck="false"
                aria-describedby={marketValidation.status === "idle" ? undefined : "market-validation"}
                aria-invalid={marketValidation.status === "error"}
              />
            </label>
            <button
              type="button"
              className="button button-secondary"
              onClick={() => void validateMarket()}
              disabled={marketValidation.status === "checking" || starting}
            >
              {marketValidation.status === "checking" ? "Validating market" : "Validate market"}
            </button>
          </div>

          {marketValidation.status === "checking" && (
            <p id="market-validation" className="validation-state" role="status">
              Checking the market identifier locally.
            </p>
          )}
          {marketValidation.status === "valid" && (
            <p id="market-validation" className="validation-state validation-valid" role="status">
              <span aria-hidden="true">✓</span>
              Validated as <strong>{marketValidation.ticker}</strong>
            </p>
          )}
          {marketValidation.status === "error" && (
            <p id="market-validation" className="validation-state inline-error" role="alert">
              {marketValidation.message}
            </p>
          )}

          <div className="launch-actions">
            <label className="cost-confirmation">
              <input
                type="checkbox"
                checked={costConfirmed}
                onChange={(event) => setCostConfirmed(event.target.checked)}
                disabled={!marketIsValid || starting}
              />
              <span>This run calls live Gemini and may incur provider cost.</span>
            </label>
            <button
              type="submit"
              className="button button-primary"
              disabled={starting || liveBlocked || !marketIsValid || !costConfirmed}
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
                  csrfToken={csrfToken}
                  onChanged={refreshOperations}
                />
              ))}
            </ul>
          )}
        </section>

        <section className="instrument-section attention-section" aria-labelledby="attention-heading">
          <div className="section-heading">
            <h2 id="attention-heading">Failed or interrupted</h2>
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
    </>
  );
}
