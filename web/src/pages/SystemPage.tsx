import { getReadiness } from "../api/client";
import type { SystemPath } from "../api/contracts";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { SystemNavigation } from "../components/SystemNavigation";
import { useApi, useRevalidationKey } from "../hooks/useApi";
import { formatDate } from "../utils/format";

export function SystemPage() {
  const readinessRefresh = useRevalidationKey("system-readiness");
  const readiness = useApi(getReadiness, readinessRefresh.key);

  return (
    <>
      <SystemNavigation />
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

      {readiness.status === "ready" && readiness.data.runtime !== null && (
        <section className="instrument-section" aria-labelledby="workspace-heading">
          <div className="section-heading">
            <div>
              <h2 id="workspace-heading">Effective workspace</h2>
              <p>Canonical paths used by this process. Credentials are never shown.</p>
            </div>
          </div>
          <dl className="system-path-list">
            <div>
              <dt>Workspace root</dt>
              <dd><code>{readiness.data.runtime.workspace}</code></dd>
            </div>
          </dl>
          <h3>Local state</h3>
          <PathList paths={readiness.data.runtime.state_paths} />
          <h3>Configuration sources</h3>
          <PathList paths={readiness.data.runtime.config_sources} />
        </section>
      )}
    </>
  );
}

function PathList({ paths }: { readonly paths: readonly SystemPath[] }) {
  return (
    <dl className="system-path-list">
      {paths.map((path) => (
        <div key={path.id}>
          <dt>{path.label}</dt>
          <dd><code>{path.path}</code></dd>
          <dd className="system-path-origin">{path.origin}</dd>
        </div>
      ))}
    </dl>
  );
}
