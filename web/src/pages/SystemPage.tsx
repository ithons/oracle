import { getReadiness } from "../api/client";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi, useRevalidationKey } from "../hooks/useApi";
import { formatDate } from "../utils/format";

export function SystemPage() {
  const readinessRefresh = useRevalidationKey("system-readiness");
  const readiness = useApi(getReadiness, readinessRefresh.key);

  return (
    <>
      <header className="route-header">
        <div>
          <h1>System readiness</h1>
          <p>Resolve every blocked check before starting live provider work.</p>
        </div>
        {readiness.status === "ready" && (
          <div className="route-status">
            <span>Current state</span>
            <StatusPill status={readiness.data.status} />
          </div>
        )}
      </header>

      <section className="instrument-section readiness-section" aria-labelledby="readiness-heading">
        <div className="section-heading">
          <h2 id="readiness-heading">Preflight checks</h2>
          <div className="readiness-actions">
            {readiness.status === "ready" && (
              <span className="check-meta">
                Oracle {readiness.data.version} · checked {formatDate(readiness.data.checked_at)}
              </span>
            )}
            <button
              type="button"
              className="text-button"
              disabled={readiness.status === "loading"}
              onClick={readinessRefresh.revalidate}
            >
              Refresh readiness
            </button>
          </div>
        </div>
        {readiness.status === "loading" && <LoadingState label="Checking local capabilities" />}
        {readiness.status === "error" && (
          <ErrorState title="Readiness could not be checked" error={readiness.error} />
        )}
        {readiness.status === "ready" && (
          <ul className="check-list">
            {readiness.data.checks.map((check) => (
              <li key={check.id}>
                <StatusPill status={check.status} />
                <div>
                  <strong>{check.label}</strong>
                  <p>{check.detail}</p>
                  {check.action !== null && <small>{check.action}</small>}
                </div>
              </li>
            ))}
          </ul>
        )}
      </section>
    </>
  );
}
