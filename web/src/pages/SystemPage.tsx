import { getOperations, getReadiness } from "../api/client";
import { ErrorState, LoadingState } from "../components/AsyncState";
import { StatusPill } from "../components/StatusPill";
import { useApi } from "../hooks/useApi";
import { formatDate, sentenceCase, shortId } from "../utils/format";
import { AppLink } from "../utils/router";

export function SystemPage() {
  const readiness = useApi(getReadiness, "system-readiness");
  const operations = useApi(getOperations, "system-operations");

  return (
    <>
      <header className="page-header">
        <div>
          <p className="eyebrow">Oracle / system</p>
          <h1>Know what is ready before trusting a run.</h1>
          <p className="lede">Local capabilities, explicit blockers, and durable operation history.</p>
        </div>
        {readiness.status === "ready" && <StatusPill status={readiness.data.status} />}
      </header>

      <section className="instrument-section" aria-labelledby="readiness-heading">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Preflight</p>
            <h2 id="readiness-heading">Readiness checks</h2>
          </div>
          {readiness.status === "ready" && <span>Oracle {readiness.data.version}</span>}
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

      <section className="instrument-section" aria-labelledby="history-heading">
        <div className="section-heading">
          <div>
            <p className="eyebrow">Durable control record</p>
            <h2 id="history-heading">Operation history</h2>
          </div>
          {operations.status === "ready" && (
            <span className="section-count">{operations.data.operations.length}</span>
          )}
        </div>
        {operations.status === "loading" && <LoadingState label="Loading operation history" />}
        {operations.status === "error" && (
          <ErrorState title="Operation history is unavailable" error={operations.error} />
        )}
        {operations.status === "ready" && operations.data.operations.length === 0 && (
          <p className="muted">No operation has been accepted by this database.</p>
        )}
        {operations.status === "ready" && operations.data.operations.length > 0 && (
          <div className="table-shell">
            <table className="data-table">
              <caption className="sr-only">Durable operation history</caption>
              <thead>
                <tr>
                  <th scope="col">Operation</th>
                  <th scope="col">Kind</th>
                  <th scope="col">Target</th>
                  <th scope="col">Stage</th>
                  <th scope="col">Status</th>
                  <th scope="col">Started</th>
                </tr>
              </thead>
              <tbody>
                {operations.data.operations.map((operation) => (
                  <tr key={operation.id}>
                    <th scope="row">{shortId(operation.id)}</th>
                    <td>{sentenceCase(operation.kind)}</td>
                    <td>
                      {operation.run_id === null ? (
                        operation.market ?? "No target"
                      ) : (
                        <AppLink to={`/runs/${encodeURIComponent(operation.run_id)}`}>
                          {operation.market ?? shortId(operation.run_id)}
                        </AppLink>
                      )}
                    </td>
                    <td>{operation.current_stage === null ? "Not started" : sentenceCase(operation.current_stage)}</td>
                    <td><StatusPill status={operation.status} /></td>
                    <td>{formatDate(operation.started_at ?? operation.created_at)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </>
  );
}
